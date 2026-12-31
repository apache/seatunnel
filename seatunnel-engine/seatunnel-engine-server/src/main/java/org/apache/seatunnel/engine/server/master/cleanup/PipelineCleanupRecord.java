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
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import lombok.Value;

import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class PipelineCleanupRecord implements IdentifiedDataSerializable {

    // Negative counts were never valid except -1 (null). Keep the legacy byte order untouched
    // until a scoped target is actually added, including after deserialization for IMap CAS.
    private static final int EXECUTION_TARGETS = -2;

    @Value
    public static class Target {
        TaskGroupLocation location;
        long executionId;
        Address worker;
        String sequence;
    }

    private PipelineLocation pipelineLocation;
    private PipelineStatus finalStatus;
    private boolean savepointEnd;

    private Map<TaskGroupLocation, Address> taskGroups = new LinkedHashMap<>();
    private Set<TaskGroupLocation> cleanedTaskGroups = new LinkedHashSet<>();
    private boolean metricsImapCleaned;

    private long createTimeMillis;
    private long lastAttemptTimeMillis;
    private int attemptCount;
    private Set<Target> pendingExecutions = new LinkedHashSet<>();
    private Set<Target> awaitingArchive = new LinkedHashSet<>();

    public PipelineCleanupRecord(
            PipelineLocation location,
            PipelineStatus status,
            boolean savepoint,
            Map<TaskGroupLocation, Address> destinations,
            Set<TaskGroupLocation> cleaned,
            boolean metricsCleaned,
            long created,
            long attempted,
            int attempts) {
        this(
                location,
                status,
                savepoint,
                destinations,
                cleaned,
                metricsCleaned,
                created,
                attempted,
                attempts,
                new LinkedHashSet<>(),
                new LinkedHashSet<>());
    }

    /** Preserve attempts at the same location independently until each one is acknowledged. */
    public PipelineCleanupRecord withPendingExecutions(Set<Target> pending) {
        Set<Target> blocked = new LinkedHashSet<>(awaitingArchive);
        blocked.retainAll(pending);
        return new PipelineCleanupRecord(
                pipelineLocation,
                finalStatus,
                savepointEnd,
                taskGroups,
                cleanedTaskGroups,
                metricsImapCleaned,
                createTimeMillis,
                lastAttemptTimeMillis,
                attemptCount,
                new LinkedHashSet<>(pending),
                blocked);
    }

    /** Release only this attempt's samples after the history write has succeeded. */
    public PipelineCleanupRecord afterArchive(Set<Target> archived) {
        PipelineCleanupRecord result = withPendingExecutions(pendingExecutions);
        result.awaitingArchive.removeAll(archived);
        return result;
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

        if (!pendingExecutions.isEmpty()) {
            out.writeInt(EXECUTION_TARGETS);
            out.writeInt(pendingExecutions.size());
            for (Target target : pendingExecutions) {
                out.writeObject(target.location);
                out.writeLong(target.executionId);
                out.writeObject(target.worker);
                out.writeString(target.sequence);
                out.writeBoolean(awaitingArchive.contains(target));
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

        // Hazelcast compares serialized values for conditional replace and remove. Preserve
        // both wire orders so a record read from the map still matches its stored bytes.
        int taskGroupsSize = in.readInt();
        pendingExecutions = new LinkedHashSet<>();
        awaitingArchive = new LinkedHashSet<>();
        if (taskGroupsSize == EXECUTION_TARGETS) {
            int count = in.readInt();
            if (count <= 0) {
                throw new IOException("Invalid execution cleanup target count " + count);
            }
            for (int i = 0; i < count; i++) {
                Target target =
                        new Target(
                                in.readObject(), in.readLong(), in.readObject(), in.readString());
                if (target.location == null
                        || !pipelineLocation.equals(target.location.getPipelineLocation())
                        || target.worker == null
                        || !pendingExecutions.add(target)) {
                    throw new IOException("Invalid cleanup target for " + pipelineLocation);
                }
                if (in.readBoolean()) {
                    awaitingArchive.add(target);
                }
            }
            taskGroupsSize = in.readInt();
        }
        if (taskGroupsSize < -1) {
            throw new IOException("Unknown pipeline cleanup format " + taskGroupsSize);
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

    public boolean isCleaned() {
        return pendingExecutions.isEmpty()
                && metricsImapCleaned
                && taskGroups != null
                && cleanedTaskGroups != null
                && cleanedTaskGroups.containsAll(taskGroups.keySet());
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
        Map<TaskGroupLocation, Address> mergedTaskGroups = new LinkedHashMap<>();
        if (this.taskGroups != null) {
            mergedTaskGroups.putAll(this.taskGroups);
        }
        if (other.taskGroups != null) {
            mergedTaskGroups.putAll(other.taskGroups);
        }

        Set<TaskGroupLocation> mergedCleaned = new LinkedHashSet<>();
        if (this.cleanedTaskGroups != null) {
            mergedCleaned.addAll(this.cleanedTaskGroups);
        }
        if (other.cleanedTaskGroups != null) {
            mergedCleaned.addAll(other.cleanedTaskGroups);
        }

        PipelineCleanupRecord merged =
                new PipelineCleanupRecord(
                        this.pipelineLocation != null
                                ? this.pipelineLocation
                                : other.pipelineLocation,
                        other.finalStatus != null ? other.finalStatus : this.finalStatus,
                        other.savepointEnd,
                        mergedTaskGroups,
                        mergedCleaned,
                        this.metricsImapCleaned || other.metricsImapCleaned,
                        this.createTimeMillis != 0 ? this.createTimeMillis : other.createTimeMillis,
                        Math.max(this.lastAttemptTimeMillis, other.lastAttemptTimeMillis),
                        Math.max(this.attemptCount, other.attemptCount));
        merged.pendingExecutions.addAll(pendingExecutions);
        merged.pendingExecutions.addAll(other.pendingExecutions);
        merged.awaitingArchive.addAll(awaitingArchive);
        for (Target target : other.awaitingArchive) {
            // Redelivery must not re-close the gate for an already archived target.
            if (!pendingExecutions.contains(target)) {
                merged.awaitingArchive.add(target);
            }
        }
        if (!pendingExecutions.containsAll(other.pendingExecutions)) {
            merged.metricsImapCleaned = other.metricsImapCleaned;
        }
        return merged;
    }
}
