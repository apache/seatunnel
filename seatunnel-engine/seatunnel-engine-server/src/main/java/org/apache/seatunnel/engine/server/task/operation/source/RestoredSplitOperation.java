/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.seatunnel.engine.server.task.operation.source;

import org.apache.seatunnel.api.source.SourceSplit;
import org.apache.seatunnel.common.utils.RetryUtils;
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.server.TaskExecutionService;
import org.apache.seatunnel.engine.server.exception.TaskGroupContextNotFoundException;
import org.apache.seatunnel.engine.server.execution.TaskGroupContext;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.execution.TaskServices;
import org.apache.seatunnel.engine.server.serializable.TaskDataSerializerHook;
import org.apache.seatunnel.engine.server.task.SourceSplitEnumeratorTask;
import org.apache.seatunnel.engine.server.task.operation.TaskOperation;

import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

public class RestoredSplitOperation extends TaskOperation {

    // A legacy reader writes List.size(), including zero for an empty restore. Only process
    // readers use these negative tags, first to wait without the payload, then to pin its target.
    private static final int AWAIT_ENUMERATOR = -1;
    private static final int SPLITS_FOR_EXECUTION = -2;

    private List<byte[]> splits;
    private Integer subtaskIndex;
    private boolean readinessCheck;
    private Long expectedExecutionId;
    private transient Long readyExecutionId;
    private transient TaskGroupContext receiver;

    /**
     * Pin the child JVM's validated receiver across deserialization and connector callbacks. This
     * local reference never crosses the cluster wire.
     */
    public void bindReceiver(TaskGroupContext receiver) {
        if (expectedExecutionId != null && expectedExecutionId != receiver.getExecutionId()) {
            throw new IllegalStateException("Replaced enumerator for " + taskLocation);
        }
        this.receiver = receiver;
    }

    /** Make a side-effect-free request that follows the same route as the restored splits. */
    public RestoredSplitOperation readinessCheck() {
        RestoredSplitOperation check = new RestoredSplitOperation();
        check.taskLocation = taskLocation;
        check.readinessCheck = true;
        return check;
    }

    /** Keep the caller's operation unchanged and reuse its original split bytes. */
    public RestoredSplitOperation forExecution(long executionId) {
        RestoredSplitOperation bound =
                new RestoredSplitOperation(taskLocation, splits, subtaskIndex);
        bound.expectedExecutionId = executionId;
        return bound;
    }

    public boolean isReadinessCheck() {
        return readinessCheck;
    }

    public Long getExpectedExecutionId() {
        return expectedExecutionId;
    }

    /** Hazelcast reads this response from the original operation after local forwarding. */
    public void confirmReady(long executionId) {
        readyExecutionId = executionId;
    }

    @Override
    public Object getResponse() {
        return readyExecutionId;
    }

    public RestoredSplitOperation() {}

    public RestoredSplitOperation(
            TaskLocation enumeratorLocation, List<byte[]> splits, int subtaskIndex) {
        super(enumeratorLocation);
        this.splits = splits;
        this.subtaskIndex = subtaskIndex;
    }

    @Override
    protected void writeInternal(ObjectDataOutput out) throws IOException {
        super.writeInternal(out);
        if (readinessCheck) {
            out.writeInt(AWAIT_ENUMERATOR);
            return;
        }
        if (expectedExecutionId != null) {
            out.writeInt(SPLITS_FOR_EXECUTION);
            out.writeLong(expectedExecutionId);
        }
        out.writeInt(splits.size());
        for (byte[] split : splits) {
            out.writeByteArray(split);
        }
        out.writeInt(subtaskIndex);
    }

    @Override
    protected void readInternal(ObjectDataInput in) throws IOException {
        super.readInternal(in);
        int splitCount = in.readInt();
        if (splitCount == AWAIT_ENUMERATOR) {
            readinessCheck = true;
            return;
        }
        if (splitCount == SPLITS_FOR_EXECUTION) {
            expectedExecutionId = in.readLong();
            splitCount = in.readInt();
        }
        if (splitCount < 0) {
            throw new IOException("Invalid restored split count " + splitCount);
        }
        splits = new ArrayList<>(splitCount);
        for (int i = 0; i < splitCount; i++) {
            splits.add(in.readByteArray());
        }
        subtaskIndex = in.readInt();
    }

    @Override
    public int getFactoryId() {
        return TaskDataSerializerHook.FACTORY_ID;
    }

    @Override
    public int getClassId() {
        return TaskDataSerializerHook.RESTORED_SPLIT_OPERATOR;
    }

    @Override
    public void runInternal() throws Exception {
        TaskServices services = getService();
        TaskExecutionService taskExecutionService = services.getTaskExecutionService();
        // A process reader may target an enumerator on a thread-mode Worker. Normal thread
        // readers still use the original operation and task lookup below.
        if (receiver == null && (readinessCheck || expectedExecutionId != null)) {
            bindReceiver(
                    taskExecutionService.getActiveExecutionContext(
                            taskLocation.getTaskGroupLocation()));
        }
        if (readinessCheck) {
            SourceSplitEnumeratorTask<?> task =
                    receiver.getTaskGroup().getTask(taskLocation.getTaskID());
            task.getSplitSerializer();
            if (!taskExecutionService.isActiveExecution(receiver)) {
                throw new IllegalStateException(
                        "Detached enumerator execution " + receiver.getExecutionId());
            }
            confirmReady(receiver.getExecutionId());
            return;
        }
        RetryUtils.retryWithException(
                () -> {
                    SourceSplitEnumeratorTask<SourceSplit> task;
                    ClassLoader taskClassLoader;
                    if (receiver == null) {
                        task = taskExecutionService.getTask(taskLocation);
                        taskClassLoader =
                                taskExecutionService
                                        .getExecutionContext(taskLocation.getTaskGroupLocation())
                                        .getClassLoader(task.getTaskID());
                    } else {
                        if (!taskExecutionService.isActiveExecution(receiver)) {
                            throw new IllegalStateException(
                                    "Detached enumerator execution " + receiver.getExecutionId());
                        }
                        task = receiver.getTaskGroup().getTask(taskLocation.getTaskID());
                        taskClassLoader = receiver.getClassLoader(task.getTaskID());
                    }
                    ClassLoader mainClassLoader = Thread.currentThread().getContextClassLoader();

                    List<SourceSplit> deserializeSplits = new ArrayList<>();
                    try {
                        Thread.currentThread().setContextClassLoader(taskClassLoader);
                        for (byte[] split : splits) {
                            deserializeSplits.add(task.getSplitSerializer().deserialize(split));
                        }
                        task.addSplitsBack(deserializeSplits, subtaskIndex);
                    } finally {
                        Thread.currentThread().setContextClassLoader(mainClassLoader);
                    }
                    return null;
                },
                new RetryUtils.RetryMaterial(
                        Constant.OPERATION_RETRY_TIME,
                        true,
                        exception ->
                                exception instanceof TaskGroupContextNotFoundException
                                        && !services.taskIsEnded(
                                                taskLocation.getTaskGroupLocation()),
                        Constant.OPERATION_RETRY_SLEEP));
    }
}
