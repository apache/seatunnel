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

package org.apache.seatunnel.engine.cluster.metadata;

import org.apache.seatunnel.api.annotation.Experimental;

import java.util.Map;
import java.util.TreeMap;

/**
 * Renders a metadata snapshot as stable text for operators.
 *
 * <p>This backs the {@code snapshot inspect} tool: an operator points it at a snapshot file taken
 * from a controller without starting a cluster. Output is sorted and contains no timestamps of its
 * own, so two dumps of the same snapshot are identical and a diff between two snapshots shows only
 * metadata changes.
 */
@Experimental
public final class MetadataSnapshotDump {

    private MetadataSnapshotDump() {}

    /**
     * Decodes a snapshot and renders it.
     *
     * @param snapshotPayload bytes produced by {@link MetadataCodec#encodeSnapshot}
     * @return the text dump
     * @throws RuntimeException when the payload is not a valid snapshot
     */
    public static String describe(byte[] snapshotPayload) {
        return describe(MetadataCodec.decodeSnapshot(snapshotPayload));
    }

    /**
     * Renders a snapshot.
     *
     * @param snapshot snapshot to render
     * @return the text dump, one fact per line
     */
    public static String describe(MetadataSnapshot snapshot) {
        StringBuilder out = new StringBuilder(512);
        out.append("metadata snapshot: feature level ")
                .append(snapshot.getFeatureLevel())
                .append(", next id block ")
                .append(snapshot.getNextIdBlockStart())
                .append('\n');
        out.append("controllers: ")
                .append(String.join(", ", snapshot.getControllerIds()))
                .append('\n');
        appendJobs(out, snapshot);
        appendFinishedJobs(out, snapshot);
        appendSlots(out, snapshot);
        appendWorkers(out, snapshot);
        out.append("cleanups: ").append(snapshot.getCleanups().size()).append('\n');
        appendCounters(out, "error handler counters", snapshot.getErrorHandlerCounters());
        appendCounters(out, "connector jar references", snapshot.getConnectorJarReferences());
        return out.toString();
    }

    private static void appendJobs(StringBuilder out, MetadataSnapshot snapshot) {
        out.append("jobs: ").append(snapshot.getJobs().size()).append('\n');
        Map<Long, MetadataSnapshot.JobEntry> jobs = new TreeMap<>(snapshot.getJobs());
        for (MetadataSnapshot.JobEntry job : jobs.values()) {
            out.append("  job ")
                    .append(job.getJobId())
                    .append(" name=")
                    .append(job.getJobName())
                    .append(" state=")
                    .append(job.getState())
                    .append(" submitted=")
                    .append(job.getSubmitTime())
                    .append(" pipelines=")
                    .append(job.getPipelineStates().size())
                    .append('\n');
        }
    }

    private static void appendFinishedJobs(StringBuilder out, MetadataSnapshot snapshot) {
        out.append("finished jobs: ").append(snapshot.getFinishedJobs().size()).append('\n');
        Map<Long, MetadataSnapshot.FinishedJobEntry> jobs =
                new TreeMap<>(snapshot.getFinishedJobs());
        for (MetadataSnapshot.FinishedJobEntry job : jobs.values()) {
            out.append("  job ")
                    .append(job.getJobId())
                    .append(" finalState=")
                    .append(job.getFinalState())
                    .append(" finished=")
                    .append(job.getFinishTime())
                    .append('\n');
        }
    }

    private static void appendSlots(StringBuilder out, MetadataSnapshot snapshot) {
        out.append("slots: ").append(snapshot.getSlots().size()).append('\n');
        Map<String, MetadataSnapshot.SlotAssignment> slots = new TreeMap<>(snapshot.getSlots());
        for (Map.Entry<String, MetadataSnapshot.SlotAssignment> entry : slots.entrySet()) {
            MetadataSnapshot.SlotAssignment slot = entry.getValue();
            out.append("  ")
                    .append(entry.getKey())
                    .append(" -> job ")
                    .append(slot.getJobId())
                    .append(" pipeline ")
                    .append(slot.getPipelineId())
                    .append('\n');
        }
    }

    private static void appendWorkers(StringBuilder out, MetadataSnapshot snapshot) {
        out.append("workers: ").append(snapshot.getWorkers().size()).append('\n');
        Map<String, MetadataSnapshot.WorkerEntry> workers = new TreeMap<>(snapshot.getWorkers());
        for (Map.Entry<String, MetadataSnapshot.WorkerEntry> entry : workers.entrySet()) {
            MetadataSnapshot.WorkerEntry worker = entry.getValue();
            out.append("  ")
                    .append(entry.getKey())
                    .append(" epoch=")
                    .append(worker.getWorkerEpoch())
                    .append(" address=")
                    .append(worker.getAddress());
            if (worker.getFenceReason() != null) {
                out.append(" fenced=").append(worker.getFenceReason());
            }
            out.append('\n');
        }
    }

    private static void appendCounters(StringBuilder out, String title, Map<String, ?> counters) {
        out.append(title).append(": ").append(counters.size()).append('\n');
        for (Map.Entry<String, ?> entry : new TreeMap<>(counters).entrySet()) {
            out.append("  ")
                    .append(entry.getKey())
                    .append('=')
                    .append(entry.getValue())
                    .append('\n');
        }
    }
}
