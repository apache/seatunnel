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

package org.apache.seatunnel.engine.server.task.operation;

import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.master.JobMaster;
import org.apache.seatunnel.engine.server.serializable.TaskDataSerializerHook;

import com.hazelcast.cluster.Address;
import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.IdentifiedDataSerializable;
import com.hazelcast.spi.impl.operationservice.Operation;
import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Verifies ownership of many task groups in a single master RPC. Groups are looked up per pipeline
 * so one IMap read covers every parallel group of that pipeline, and missing jobs or revoked slots
 * return false immediately without retrying.
 */
@Slf4j
public class CheckTaskGroupOwnershipOperation extends Operation
        implements IdentifiedDataSerializable {

    static final int MAX_GROUPS = 100_000;

    private List<TaskGroupLocation> taskGroups;
    private boolean[] response;

    public CheckTaskGroupOwnershipOperation() {}

    public CheckTaskGroupOwnershipOperation(List<TaskGroupLocation> taskGroups) {
        this.taskGroups = taskGroups;
    }

    @Override
    public void run() {
        int size = taskGroups == null ? 0 : taskGroups.size();
        boolean[] owned = new boolean[size];
        if (size > 0) {
            SeaTunnelServer server = getService();
            Address caller = getCallerAddress();
            if (caller != null) {
                Map<PipelineLocation, List<Integer>> byPipeline = new HashMap<>();
                for (int i = 0; i < size; i++) {
                    byPipeline
                            .computeIfAbsent(
                                    taskGroups.get(i).getPipelineLocation(),
                                    ignored -> new ArrayList<>())
                            .add(i);
                }
                Map<Long, JobMaster> masters = new HashMap<>();
                Set<Long> failedJobs = new HashSet<>();
                for (Map.Entry<PipelineLocation, List<Integer>> entry : byPipeline.entrySet()) {
                    PipelineLocation pipeline = entry.getKey();
                    long jobId = pipeline.getJobId();
                    if (failedJobs.contains(jobId)) {
                        continue;
                    }
                    try {
                        JobMaster master =
                                masters.computeIfAbsent(
                                        jobId,
                                        id -> server.getCoordinatorService().getJobMaster(id));
                        if (master == null) {
                            continue;
                        }
                        List<Integer> indices = entry.getValue();
                        List<TaskGroupLocation> pipelineGroups = new ArrayList<>(indices.size());
                        for (int idx : indices) {
                            pipelineGroups.add(taskGroups.get(idx));
                        }
                        Set<TaskGroupLocation> pipelineOwned =
                                master.filterOwnedTaskGroups(
                                        pipeline.getPipelineId(), pipelineGroups, caller);
                        for (int idx : indices) {
                            if (pipelineOwned.contains(taskGroups.get(idx))) {
                                owned[idx] = true;
                            }
                        }
                    } catch (RuntimeException e) {
                        // Fail closed for this job only so one broken job cannot expire healthy
                        // jobs sharing the same worker batch.
                        failedJobs.add(jobId);
                        log.warn(
                                "Ownership check failed for job {} pipeline {}; marking unowned",
                                jobId,
                                pipeline.getPipelineId(),
                                e);
                    }
                }
            }
        }
        response = owned;
    }

    @Override
    public Object getResponse() {
        return response;
    }

    @Override
    public String getServiceName() {
        return SeaTunnelServer.SERVICE_NAME;
    }

    @Override
    protected void writeInternal(ObjectDataOutput out) throws IOException {
        super.writeInternal(out);
        int size = taskGroups == null ? 0 : taskGroups.size();
        out.writeInt(size);
        for (int i = 0; i < size; i++) {
            TaskGroupLocation group = taskGroups.get(i);
            out.writeLong(group.getJobId());
            out.writeInt(group.getPipelineId());
            out.writeLong(group.getTaskGroupId());
        }
    }

    @Override
    protected void readInternal(ObjectDataInput in) throws IOException {
        super.readInternal(in);
        int size = in.readInt();
        if (size < 0 || size > MAX_GROUPS) {
            throw new IOException("Invalid ownership check batch size: " + size);
        }
        List<TaskGroupLocation> groups = new ArrayList<>(size);
        for (int i = 0; i < size; i++) {
            groups.add(new TaskGroupLocation(in.readLong(), in.readInt(), in.readLong()));
        }
        this.taskGroups = groups;
    }

    @Override
    public int getFactoryId() {
        return TaskDataSerializerHook.FACTORY_ID;
    }

    @Override
    public int getClassId() {
        return TaskDataSerializerHook.CHECK_TASKGROUP_OWNERSHIP_OPERATION;
    }
}
