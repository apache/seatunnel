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

import org.apache.seatunnel.engine.server.serializable.TaskDataSerializerHook;

import com.hazelcast.map.EntryProcessor;
import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.IdentifiedDataSerializable;

import java.io.IOException;
import java.util.Arrays;
import java.util.Map;
import java.util.Objects;

/**
 * Partition-side {@link EntryProcessor} governing storage, one-time inheritance claiming, and
 * explicit disposal of {@link SavepointBaselineRecord}.
 */
public class SavepointBaselineEntryProcessor
        implements EntryProcessor<
                        String, SavepointBaselineRecord, SavepointBaselineEntryProcessor.Outcome>,
                IdentifiedDataSerializable {

    /** Supported operations on savepoint baselines. */
    public enum Action {
        STORE_BASELINE,
        CLAIM_INHERITANCE,
        DISPOSE,
        REQUEST_DISPOSAL,
        RELEASE_UNDISPATCHED_CLAIM
    }

    /** Result codes returned by savepoint baseline transitions. */
    public enum Outcome {
        APPLIED,
        ALREADY_APPLIED,
        ABSENT,
        EXPIRED,
        ALREADY_CLAIMED_BY_OTHER,
        CONFLICT
    }

    private Action action;
    private long jobId;
    private String sourceJobRunId;
    private String savepointId;
    private byte[] baselineMetricsBlob;
    private MetricsQuality quality;
    private String degradationReason;
    private long nowMs;
    private long expireAtMs;
    private String targetJobRunId;

    /** Default constructor required by Hazelcast serialization. */
    public SavepointBaselineEntryProcessor() {}

    /**
     * Creates a processor that idempotently persists a savepoint metrics baseline.
     *
     * @param jobId SeaTunnel job ID
     * @param sourceJobRunId originating job run ID
     * @param savepointId concrete savepoint identifier
     * @param baselineMetricsBlob compressed confirmed baseline counters
     * @param quality baseline quality
     * @param degradationReason optional degradation reason
     * @param nowMs creation timestamp
     * @param expireAtMs independent retention deadline (0 = policy managed)
     * @return configured processor
     */
    public static SavepointBaselineEntryProcessor storeBaseline(
            long jobId,
            String sourceJobRunId,
            String savepointId,
            byte[] baselineMetricsBlob,
            MetricsQuality quality,
            String degradationReason,
            long nowMs,
            long expireAtMs) {
        SavepointBaselineEntryProcessor p = new SavepointBaselineEntryProcessor();
        p.action = Action.STORE_BASELINE;
        p.jobId = jobId;
        p.sourceJobRunId = sourceJobRunId;
        p.savepointId = savepointId;
        p.baselineMetricsBlob = baselineMetricsBlob;
        p.quality = quality;
        p.degradationReason = degradationReason;
        p.nowMs = nowMs;
        p.expireAtMs = expireAtMs;
        return p;
    }

    /**
     * Creates a processor that claims one-time inheritance for a resuming {@code targetJobRunId}.
     *
     * @param targetJobRunId resuming job run ID
     * @param nowMs deterministic current time checked against independent retention deadline
     * @return configured processor
     */
    public static SavepointBaselineEntryProcessor claimInheritance(
            String targetJobRunId, long nowMs) {
        SavepointBaselineEntryProcessor p = new SavepointBaselineEntryProcessor();
        p.action = Action.CLAIM_INHERITANCE;
        p.targetJobRunId = targetJobRunId;
        p.nowMs = nowMs;
        return p;
    }

    /**
     * Creates a processor that explicitly disposes a savepoint baseline when the savepoint itself
     * is retired.
     *
     * @return configured processor
     */
    public static SavepointBaselineEntryProcessor dispose() {
        SavepointBaselineEntryProcessor p = new SavepointBaselineEntryProcessor();
        p.action = Action.DISPOSE;
        return p;
    }

    /**
     * Records disposal before touching checkpoint storage so an uncertain result can be retried.
     */
    public static SavepointBaselineEntryProcessor requestDisposal(
            String authority, long jobId, String sourceRunId, String savepointId) {
        SavepointBaselineEntryProcessor processor = new SavepointBaselineEntryProcessor();
        processor.action = Action.REQUEST_DISPOSAL;
        processor.targetJobRunId = authority;
        processor.jobId = jobId;
        processor.sourceJobRunId = sourceRunId;
        processor.savepointId = savepointId;
        return processor;
    }

    /**
     * Releases only the claim of a canceled or failed run which never obtained dispatch authority.
     */
    public static SavepointBaselineEntryProcessor releaseUndispatchedClaim(String canceledRunId) {
        SavepointBaselineEntryProcessor processor = new SavepointBaselineEntryProcessor();
        processor.action = Action.RELEASE_UNDISPATCHED_CLAIM;
        processor.targetJobRunId = canceledRunId;
        return processor;
    }

    @Override
    public Outcome process(Map.Entry<String, SavepointBaselineRecord> entry) {
        SavepointBaselineRecord existing = entry.getValue();
        switch (action) {
            case STORE_BASELINE:
                if (existing != null && !existing.isDisposalOnly()) {
                    if (Objects.equals(existing.getSourceJobRunId(), sourceJobRunId)
                            && Objects.equals(existing.getSavepointId(), savepointId)
                            && Arrays.equals(
                                    existing.getBaselineMetricsBlob(),
                                    baselineMetricsBlob == null ? new byte[0] : baselineMetricsBlob)
                            && existing.getQuality() == quality) {
                        return Outcome.ALREADY_APPLIED;
                    }
                    return Outcome.CONFLICT;
                }
                if (existing != null
                        && !Objects.equals(existing.getSourceJobRunId(), sourceJobRunId)) {
                    return Outcome.CONFLICT;
                }
                SavepointBaselineRecord stored =
                        new SavepointBaselineRecord(
                                entry.getKey(),
                                jobId,
                                sourceJobRunId,
                                savepointId,
                                baselineMetricsBlob,
                                quality,
                                degradationReason,
                                nowMs,
                                expireAtMs);
                if (existing != null) {
                    stored.requestDisposal(existing.getDisposalAuthority());
                }
                entry.setValue(stored);
                return Outcome.APPLIED;

            case CLAIM_INHERITANCE:
                if (existing == null || existing.isDisposalOnly()) {
                    return Outcome.ABSENT;
                }
                if (existing.getExpireAtMs() > 0L && nowMs >= existing.getExpireAtMs()) {
                    return Outcome.EXPIRED;
                }
                if (existing.getInheritedByJobRunId() != null) {
                    if (Objects.equals(existing.getInheritedByJobRunId(), targetJobRunId)) {
                        return Outcome.ALREADY_APPLIED;
                    }
                    return Outcome.ALREADY_CLAIMED_BY_OTHER;
                }
                SavepointBaselineRecord claimed = existing.copy();
                claimed.markInheritedBy(targetJobRunId);
                entry.setValue(claimed);
                return Outcome.APPLIED;

            case RELEASE_UNDISPATCHED_CLAIM:
                if (existing == null
                        || !Objects.equals(existing.getInheritedByJobRunId(), targetJobRunId)) {
                    return Outcome.ALREADY_APPLIED;
                }
                SavepointBaselineRecord released = existing.copy();
                released.clearInheritance();
                entry.setValue(released);
                return Outcome.APPLIED;

            case REQUEST_DISPOSAL:
                if (existing == null) {
                    if (sourceJobRunId == null || savepointId == null) {
                        return Outcome.ABSENT;
                    }
                    entry.setValue(
                            SavepointBaselineRecord.pendingDisposal(
                                    entry.getKey(),
                                    jobId,
                                    sourceJobRunId,
                                    savepointId,
                                    targetJobRunId));
                    return Outcome.APPLIED;
                }
                // A new master cannot prove that a savepoint on the old local disk was deleted.
                if (existing.getDisposalAuthority() != null) {
                    return Outcome.ALREADY_APPLIED;
                }
                SavepointBaselineRecord requested = existing.copy();
                requested.requestDisposal(targetJobRunId);
                entry.setValue(requested);
                return Outcome.APPLIED;

            case DISPOSE:
                if (existing == null) {
                    return Outcome.ABSENT;
                }
                entry.setValue(null);
                return Outcome.APPLIED;

            default:
                return Outcome.CONFLICT;
        }
    }

    @Override
    public int getFactoryId() {
        return TaskDataSerializerHook.FACTORY_ID;
    }

    @Override
    public int getClassId() {
        return TaskDataSerializerHook.SAVEPOINT_BASELINE_PROCESSOR;
    }

    @Override
    public void writeData(ObjectDataOutput out) throws IOException {
        out.writeString(action == null ? null : action.name());
        out.writeLong(jobId);
        out.writeString(sourceJobRunId);
        out.writeString(savepointId);
        out.writeByteArray(baselineMetricsBlob);
        out.writeString(quality == null ? null : quality.name());
        out.writeString(degradationReason);
        out.writeLong(nowMs);
        out.writeLong(expireAtMs);
        out.writeString(targetJobRunId);
    }

    @Override
    public void readData(ObjectDataInput in) throws IOException {
        String actionName = in.readString();
        this.action = actionName == null ? null : Action.valueOf(actionName);
        this.jobId = in.readLong();
        this.sourceJobRunId = in.readString();
        this.savepointId = in.readString();
        this.baselineMetricsBlob = in.readByteArray();
        String qName = in.readString();
        this.quality = qName == null ? null : MetricsQuality.valueOf(qName);
        this.degradationReason = in.readString();
        this.nowMs = in.readLong();
        this.expireAtMs = in.readLong();
        this.targetJobRunId = in.readString();
    }
}
