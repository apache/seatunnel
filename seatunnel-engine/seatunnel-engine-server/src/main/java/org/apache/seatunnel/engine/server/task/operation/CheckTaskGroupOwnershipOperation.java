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

import org.apache.seatunnel.engine.core.job.JobRunIdentity;
import org.apache.seatunnel.engine.server.CoordinatorService;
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
import lombok.Value;
import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

/**
 * Verifies ownership of many task groups in a single master RPC. Groups are looked up per pipeline
 * so one IMap read covers every parallel group of that pipeline.
 *
 * <p>Each position in the returned {@code byte[]} is one of:
 *
 * <ul>
 *   <li>{@link #REVOKED} (0): definitively not owned by the caller (reassigned or job gone after
 *       recovery); the child must halt immediately.
 *   <li>{@link #OWNED} (1): currently assigned to the caller.
 *   <li>{@link #RETRYABLE} (2): temporarily unresolved for that job only (master switch restoration
 *       in progress or transient lookup exception); the child must not renew its lease on this
 *       outcome and may only retry within its existing hard deadline.
 * </ul>
 */
@Slf4j
public class CheckTaskGroupOwnershipOperation extends Operation
        implements IdentifiedDataSerializable {

    public static final byte REVOKED = 0;
    public static final byte OWNED = 1;
    public static final byte RETRYABLE = 2;

    static final int MAX_GROUPS = 100_000;

    /** A location may be reassigned to the same worker while its previous grant is still live. */
    @Value
    public static class OwnershipClaim {
        TaskGroupLocation location;
        String sequence;
        long executionId;
        JobRunIdentity run;
        UUID member;
        boolean retained;

        public OwnershipClaim forCallback() {
            return new OwnershipClaim(location, sequence, executionId, run, member, true);
        }
    }

    private List<OwnershipClaim> taskGroups;
    private byte[] response;

    public CheckTaskGroupOwnershipOperation() {}

    public CheckTaskGroupOwnershipOperation(List<OwnershipClaim> taskGroups) {
        this.taskGroups = taskGroups;
    }

    @Override
    public void run() {
        int size = taskGroups == null ? 0 : taskGroups.size();
        byte[] statuses = new byte[size];
        if (size > 0) {
            SeaTunnelServer server = getService();
            Address caller = getCallerAddress();
            if (caller != null) {
                CoordinatorService coordinator = server.getCoordinatorService();
                UUID owner = coordinator == null ? null : coordinator.currentMasterActivation();
                if (owner == null) {
                    Arrays.fill(statuses, RETRYABLE);
                    response = statuses;
                    return;
                }
                Map<PipelineLocation, List<Integer>> byPipeline = new HashMap<>();
                for (int i = 0; i < size; i++) {
                    byPipeline
                            .computeIfAbsent(
                                    taskGroups.get(i).getLocation().getPipelineLocation(),
                                    ignored -> new ArrayList<>())
                            .add(i);
                }
                Map<Long, JobMaster> masters = new HashMap<>();
                Set<Long> failedJobs = new HashSet<>();
                for (Map.Entry<PipelineLocation, List<Integer>> entry : byPipeline.entrySet()) {
                    PipelineLocation pipeline = entry.getKey();
                    long jobId = pipeline.getJobId();
                    List<Integer> indices = entry.getValue();
                    if (failedJobs.contains(jobId)) {
                        markAll(statuses, indices, RETRYABLE);
                        continue;
                    }
                    try {
                        // A lookup can miss just before recovery publishes the job and
                        // completes. Never interpret that stale miss as a definitive revocation.
                        boolean restoring = coordinator.isJobRestoreInProgress();
                        JobMaster master =
                                masters.computeIfAbsent(jobId, coordinator::getJobMaster);
                        if (master == null) {
                            if (restoring
                                    || coordinator.isJobRestoreInProgress()
                                    || coordinator.isRecoveryUnresolved(jobId)) {
                                markAll(statuses, indices, RETRYABLE);
                            }
                            continue;
                        }
                        List<OwnershipClaim> pipelineGroups = new ArrayList<>(indices.size());
                        for (int idx : indices) {
                            pipelineGroups.add(taskGroups.get(idx));
                        }
                        Map<OwnershipClaim, Byte> decisions =
                                master.checkTaskGroupOwnership(
                                        pipeline.getPipelineId(), pipelineGroups, caller);
                        for (int idx : indices) {
                            statuses[idx] = decisions.getOrDefault(taskGroups.get(idx), REVOKED);
                        }
                    } catch (RuntimeException e) {
                        // Isolate transient lookup errors to this job only as RETRYABLE so healthy
                        // jobs in the same batch remain OWNED while this job never renews on
                        // unknown and still halts if its lease expires.
                        failedJobs.add(jobId);
                        markAll(statuses, indices, RETRYABLE);
                        log.warn(
                                "Ownership check failed for job {} pipeline {}; marking retryable",
                                jobId,
                                pipeline.getPipelineId(),
                                e);
                    }
                }
                // A miss on the retiring master cannot distinguish a deleted job from a
                // coordinator whose maps have already been cleared. Discard positive replies too.
                if (!owner.equals(coordinator.currentMasterActivation())) {
                    Arrays.fill(statuses, RETRYABLE);
                }
            }
        }
        response = statuses;
    }

    private static void markAll(byte[] statuses, List<Integer> indices, byte state) {
        for (int idx : indices) {
            statuses[idx] = state;
        }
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
            OwnershipClaim claim = taskGroups.get(i);
            TaskGroupLocation group = claim.getLocation();
            out.writeLong(group.getJobId());
            out.writeInt(group.getPipelineId());
            out.writeLong(group.getTaskGroupId());
            out.writeString(claim.getSequence());
            out.writeLong(claim.getExecutionId());
            claim.getRun().write(out);
            out.writeObject(claim.getMember());
            out.writeBoolean(claim.isRetained());
        }
    }

    @Override
    protected void readInternal(ObjectDataInput in) throws IOException {
        super.readInternal(in);
        int size = in.readInt();
        if (size < 0 || size > MAX_GROUPS) {
            throw new IOException("Invalid ownership check batch size: " + size);
        }
        List<OwnershipClaim> groups = new ArrayList<>(size);
        for (int i = 0; i < size; i++) {
            groups.add(
                    new OwnershipClaim(
                            new TaskGroupLocation(in.readLong(), in.readInt(), in.readLong()),
                            in.readString(),
                            in.readLong(),
                            JobRunIdentity.read(in),
                            in.readObject(),
                            in.readBoolean()));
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
