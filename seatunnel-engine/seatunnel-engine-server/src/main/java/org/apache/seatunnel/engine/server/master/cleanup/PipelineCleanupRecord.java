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

package org.apache.seatunnel.engine.server.master.cleanup;

import org.apache.seatunnel.engine.core.job.PipelineStatus;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.serializable.ResourceDataSerializerHook;

import com.hazelcast.cluster.Address;
import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.IdentifiedDataSerializable;
import lombok.AccessLevel;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Value;

import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;

/**
 * Persisted pipeline cleanup progress. Legacy locations retain their original wire layout, while
 * scoped requests and acknowledgements follow the deployment across retries and master switches.
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class PipelineCleanupRecord implements IdentifiedDataSerializable {

    // The old format starts with a task-group count, where only -1 (null) was negative.
    private static final int EXECUTION_TARGETS = -2;

    /** A worker destination captured before cleanup. Only legacy records lack an execution ID. */
    @Value
    public static class Target {
        TaskGroupLocation location;
        Long executionId;
        Address worker;
    }

    private PipelineLocation pipelineLocation;
    private PipelineStatus finalStatus;
    private boolean savepointEnd;

    // Keep legacy acknowledgements separate. A location may be reused on the very same worker.
    private Map<TaskGroupLocation, Address> taskGroups = new LinkedHashMap<>();
    private Set<TaskGroupLocation> cleanedTaskGroups = new LinkedHashSet<>();

    @Getter(AccessLevel.NONE)
    private final Map<Target, Boolean> executionAcknowledgements = new LinkedHashMap<>();

    private boolean metricsImapCleaned;

    private long createTimeMillis;
    private long lastAttemptTimeMillis;
    private int attemptCount;

    /**
     * Records failed context releases before a pipeline resets its vertices. There is no terminal
     * decision for this pipeline, and its next attempt owns the metrics at the same location.
     *
     * @param pipeline pipeline about to restart
     * @param failed original deployments that did not acknowledge cleanup
     * @return a retry that can only release the captured deployments
     * @throws IllegalArgumentException if a target has no execution ID
     */
    public static PipelineCleanupRecord forRestore(PipelineLocation pipeline, Set<Target> failed) {
        PipelineCleanupRecord retry = new PipelineCleanupRecord();
        retry.pipelineLocation = pipeline;
        retry.metricsImapCleaned = true;
        retry.createTimeMillis = System.currentTimeMillis();
        failed.forEach(retry::addExecution);
        return retry;
    }

    /** @return whether this record can safely run while a replacement pipeline is active */
    public boolean isContextCleanupOnly() {
        return finalStatus == null
                && metricsImapCleaned
                && !executionAcknowledgements.isEmpty()
                && taskGroups != null
                && taskGroups.isEmpty();
    }

    /**
     * Registers a deployment once. Repeated terminal notifications preserve its acknowledgement.
     *
     * @param target original worker and execution to clean
     * @throws IllegalArgumentException if the target has no execution ID
     */
    public void addExecution(Target target) {
        if (target.getExecutionId() == null) {
            throw new IllegalArgumentException("Missing cleanup execution ID");
        }
        executionAcknowledgements.putIfAbsent(target, false);
    }

    /**
     * Returns a snapshot for one retry, without resolving any current slot assignments.
     *
     * @return unacknowledged executions and any outstanding legacy destinations
     */
    public Set<Target> pendingTargets() {
        Set<Target> pending = new LinkedHashSet<>();
        executionAcknowledgements.forEach(
                (target, acknowledged) -> {
                    if (!acknowledged) {
                        pending.add(target);
                    }
                });
        if (taskGroups != null) {
            taskGroups.forEach(
                    (location, worker) -> {
                        if (cleanedTaskGroups == null || !cleanedTaskGroups.contains(location)) {
                            pending.add(new Target(location, null, worker));
                        }
                    });
        }
        return pending;
    }

    /**
     * Marks only the original destination complete. Repeated acknowledgements are harmless.
     *
     * @param target destination that acknowledged the cleanup operation
     */
    public void acknowledge(Target target) {
        if (target.getExecutionId() == null) {
            cleanedTaskGroups.add(target.getLocation());
        } else {
            executionAcknowledgements.replace(target, true);
        }
    }

    @Override
    public int getFactoryId() {
        return ResourceDataSerializerHook.FACTORY_ID;
    }

    @Override
    public int getClassId() {
        return ResourceDataSerializerHook.PIPELINE_CLEANUP_RECORD_TYPE;
    }

    @Override
    public void writeData(ObjectDataOutput out) throws IOException {
        out.writeObject(pipelineLocation);
        out.writeString(finalStatus == null ? null : finalStatus.name());
        out.writeBoolean(savepointEnd);

        // IMap compares serialized bytes for conditional updates. Legacy records must round-trip
        // without an extension marker, and both formats must keep the original iteration order.
        if (!executionAcknowledgements.isEmpty()) {
            out.writeInt(EXECUTION_TARGETS);
            out.writeInt(executionAcknowledgements.size());
            for (Map.Entry<Target, Boolean> entry : executionAcknowledgements.entrySet()) {
                Target target = entry.getKey();
                out.writeObject(target.getLocation());
                out.writeLong(target.getExecutionId());
                out.writeObject(target.getWorker());
                out.writeBoolean(entry.getValue());
            }
        }
        if (taskGroups == null) {
            out.writeInt(-1);
        } else {
            out.writeInt(taskGroups.size());
            for (Map.Entry<TaskGroupLocation, Address> entry : taskGroups.entrySet()) {
                out.writeObject(entry.getKey());
                out.writeObject(entry.getValue());
            }
        }

        if (cleanedTaskGroups == null) {
            out.writeInt(-1);
        } else {
            out.writeInt(cleanedTaskGroups.size());
            for (TaskGroupLocation taskGroupLocation : cleanedTaskGroups) {
                out.writeObject(taskGroupLocation);
            }
        }

        out.writeBoolean(metricsImapCleaned);
        out.writeLong(createTimeMillis);
        out.writeLong(lastAttemptTimeMillis);
        out.writeInt(attemptCount);
    }

    @Override
    public void readData(ObjectDataInput in) throws IOException {
        pipelineLocation = in.readObject();
        String statusName = in.readString();
        finalStatus = statusName == null ? null : PipelineStatus.valueOf(statusName);
        savepointEnd = in.readBoolean();

        int taskGroupsSize = in.readInt();
        executionAcknowledgements.clear();
        if (taskGroupsSize == EXECUTION_TARGETS) {
            int count = in.readInt();
            if (count <= 0) {
                throw new IOException("Invalid execution cleanup target count " + count);
            }
            for (int i = 0; i < count; i++) {
                Target target = new Target(in.readObject(), in.readLong(), in.readObject());
                executionAcknowledgements.put(target, in.readBoolean());
            }
            taskGroupsSize = in.readInt();
        }
        if (taskGroupsSize >= 0) {
            taskGroups = new LinkedHashMap<>(taskGroupsSize);
            for (int i = 0; i < taskGroupsSize; i++) {
                TaskGroupLocation taskGroupLocation = in.readObject();
                Address address = in.readObject();
                taskGroups.put(taskGroupLocation, address);
            }
        } else {
            taskGroups = null;
        }

        int cleanedTaskGroupsSize = in.readInt();
        if (cleanedTaskGroupsSize >= 0) {
            cleanedTaskGroups = new LinkedHashSet<>(cleanedTaskGroupsSize);
            for (int i = 0; i < cleanedTaskGroupsSize; i++) {
                cleanedTaskGroups.add(in.readObject());
            }
        } else {
            cleanedTaskGroups = null;
        }

        metricsImapCleaned = in.readBoolean();
        createTimeMillis = in.readLong();
        lastAttemptTimeMillis = in.readLong();
        attemptCount = in.readInt();
    }

    /** @return whether metrics and every recorded deployment have been cleaned */
    public boolean isCleaned() {
        return metricsImapCleaned
                && !executionAcknowledgements.containsValue(false)
                && taskGroups != null
                && cleanedTaskGroups != null
                && cleanedTaskGroups.containsAll(taskGroups.keySet());
    }

    /**
     * Copies retry progress before mutating it so the original remains usable for IMap comparison.
     *
     * @return an independent record with the same cleanup targets and acknowledgements
     */
    public PipelineCleanupRecord copy() {
        PipelineCleanupRecord copy =
                new PipelineCleanupRecord(
                        pipelineLocation,
                        finalStatus,
                        savepointEnd,
                        new LinkedHashMap<>(),
                        new LinkedHashSet<>(),
                        metricsImapCleaned,
                        createTimeMillis,
                        lastAttemptTimeMillis,
                        attemptCount);
        copy.mergeTargets(this);
        return copy;
    }

    private void mergeTargets(PipelineCleanupRecord other) {
        if (other.taskGroups != null) {
            taskGroups.putAll(other.taskGroups);
        }
        if (other.cleanedTaskGroups != null) {
            cleanedTaskGroups.addAll(other.cleanedTaskGroups);
        }
        mergeExecutions(other);
    }

    private void mergeExecutions(PipelineCleanupRecord other) {
        other.executionAcknowledgements.forEach(
                (target, acknowledged) ->
                        executionAcknowledgements.merge(target, acknowledged, Boolean::logicalOr));
    }

    /**
     * Merges a newer cleanup intent into this record while preserving completed cleanup progress.
     *
     * <p>The caller passes the newer terminal-state record as {@code other}. Its final status must
     * win so an older FAILED or CANCELED intent cannot keep driving cleanup after a later terminal
     * state is reported for the same pipeline location.
     *
     * @param other newer cleanup record for the same pipeline location
     * @return merged cleanup record
     */
    public PipelineCleanupRecord mergeFrom(PipelineCleanupRecord other) {
        if (other == null) {
            return this;
        }
        if (isContextCleanupOnly() || other.isContextCleanupOnly()) {
            // A restore drops old location-only work. A later terminal decision must still clear
            // its own metrics. Only execution-specific acknowledgements survive both transitions.
            PipelineCleanupRecord merged = other.copy();
            merged.mergeExecutions(this);
            return merged;
        }
        PipelineCleanupRecord merged = copy();
        merged.mergeTargets(other);
        if (merged.pipelineLocation == null) {
            merged.pipelineLocation = other.pipelineLocation;
        }
        if (other.finalStatus != null) {
            merged.finalStatus = other.finalStatus;
        }
        if (merged.createTimeMillis == 0) {
            merged.createTimeMillis = other.createTimeMillis;
        }
        merged.savepointEnd = savepointEnd || other.savepointEnd;
        // An earlier attempt's metric removal cannot cover a newly registered deployment.
        merged.metricsImapCleaned =
                other.metricsImapCleaned
                        || (metricsImapCleaned
                                && executionAcknowledgements
                                        .keySet()
                                        .containsAll(other.executionAcknowledgements.keySet()));
        merged.lastAttemptTimeMillis = Math.max(lastAttemptTimeMillis, other.lastAttemptTimeMillis);
        merged.attemptCount = Math.max(attemptCount, other.attemptCount);
        return merged;
    }
}
