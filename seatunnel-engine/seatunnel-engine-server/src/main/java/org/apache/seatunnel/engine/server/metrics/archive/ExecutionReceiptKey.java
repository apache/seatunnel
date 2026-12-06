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

package org.apache.seatunnel.engine.server.metrics.archive;

import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.serializable.TaskDataSerializerHook;

import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.IdentifiedDataSerializable;

import java.io.IOException;
import java.io.Serializable;
import java.util.Objects;

/**
 * Physical key for {@code Receipt(jobRunId, TaskGroupLocation, attemptSeq)} in the shared group
 * state namespace.
 *
 * <p>Per baseline B-1, the random {@code executionId} is deliberately excluded from the key and
 * bound immutably inside {@link ExecutionReceiptRecord} so coordinator cleanup can
 * deterministically enumerate {@code 1..N} without leaking retired attempts and can atomically
 * detect same-attemptSeq/different-executionId conflicts on a single key.
 */
public class ExecutionReceiptKey implements IdentifiedDataSerializable, Serializable {

    private static final long serialVersionUID = 1L;

    private String jobRunId;
    private TaskGroupLocation taskGroupLocation;
    private int attemptSeq;

    /** Default constructor required by Hazelcast serialization. */
    public ExecutionReceiptKey() {}

    /**
     * Creates a deterministic receipt key for a specific execution attempt.
     *
     * @param jobRunId unique job run identifier
     * @param taskGroupLocation logical task group location
     * @param attemptSeq monotonic 1-based deployment attempt sequence for this group
     */
    public ExecutionReceiptKey(
            String jobRunId, TaskGroupLocation taskGroupLocation, int attemptSeq) {
        this.jobRunId = Objects.requireNonNull(jobRunId, "jobRunId");
        this.taskGroupLocation = Objects.requireNonNull(taskGroupLocation, "taskGroupLocation");
        this.attemptSeq = attemptSeq;
    }

    public String getJobRunId() {
        return jobRunId;
    }

    public TaskGroupLocation getTaskGroupLocation() {
        return taskGroupLocation;
    }

    public int getAttemptSeq() {
        return attemptSeq;
    }

    @Override
    public int getFactoryId() {
        return TaskDataSerializerHook.FACTORY_ID;
    }

    @Override
    public int getClassId() {
        return TaskDataSerializerHook.EXECUTION_RECEIPT_KEY;
    }

    @Override
    public void writeData(ObjectDataOutput out) throws IOException {
        out.writeString(jobRunId);
        out.writeObject(taskGroupLocation);
        out.writeInt(attemptSeq);
    }

    @Override
    public void readData(ObjectDataInput in) throws IOException {
        this.jobRunId = in.readString();
        this.taskGroupLocation = in.readObject();
        this.attemptSeq = in.readInt();
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        ExecutionReceiptKey that = (ExecutionReceiptKey) o;
        return attemptSeq == that.attemptSeq
                && Objects.equals(jobRunId, that.jobRunId)
                && Objects.equals(taskGroupLocation, that.taskGroupLocation);
    }

    @Override
    public int hashCode() {
        return Objects.hash(jobRunId, taskGroupLocation, attemptSeq);
    }

    @Override
    public String toString() {
        return "ExecutionReceiptKey{"
                + "jobRunId='"
                + jobRunId
                + '\''
                + ", taskGroupLocation="
                + taskGroupLocation
                + ", attemptSeq="
                + attemptSeq
                + '}';
    }
}
