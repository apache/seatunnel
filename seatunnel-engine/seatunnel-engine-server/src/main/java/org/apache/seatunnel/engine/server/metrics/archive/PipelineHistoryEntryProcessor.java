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
import java.util.Map;
import java.util.Objects;

/**
 * Partition-side {@link EntryProcessor} governing atomic slot creation, single-flip publication,
 * and expiration of {@link PipelineHistoryRecord}.
 *
 * <p>Publication refuses to create a missing key (preventing late replays from reviving deleted
 * history), enforces idempotency by {@code (pipelineCommitId, contentFingerprint)}, and returns
 * {@link Outcome#CONFLICT} if the same slot is published with differing content.
 */
public class PipelineHistoryEntryProcessor
        implements EntryProcessor<Object, Object, PipelineHistoryEntryProcessor.Outcome>,
                IdentifiedDataSerializable {

    /** Supported atomic operations on a pipeline history entry. */
    public enum Action {
        PRECREATE_PENDING,
        PUBLISH_READY,
        MARK_EXPIRED,
        DELETE_IF_EXPIRED
    }

    /** Result codes returned by history transitions. */
    public enum Outcome {
        APPLIED,
        ALREADY_APPLIED,
        ABSENT,
        EXPIRED,
        CONFLICT
    }

    private Action action;
    private String jobRunId;
    private long jobId;
    private int pipelineId;
    private long manifestVersion;
    private String pipelineCommitId;
    private MetricsQuality quality;
    private String degradationReason;
    private boolean truncated;
    private int omittedMeasurementCount;
    private byte[] compressedMetricsBlob;
    private String contentFingerprint;
    private long sampledAtMs;
    private long publishedAtMs;
    private long expireAtMs;

    /** Default constructor required by Hazelcast serialization. */
    public PipelineHistoryEntryProcessor() {}

    /**
     * Creates a processor that pre-creates a {@link PipelineHistoryRecord.Status#PENDING} history
     * slot when a run is registered.
     *
     * @param jobRunId owning job run ID
     * @param jobId SeaTunnel job ID
     * @param pipelineId pipeline ID
     * @param manifestVersion parent manifest version
     * @return configured processor
     */
    public static PipelineHistoryEntryProcessor precreatePending(
            String jobRunId, long jobId, int pipelineId, long manifestVersion) {
        PipelineHistoryEntryProcessor p = new PipelineHistoryEntryProcessor();
        p.action = Action.PRECREATE_PENDING;
        p.jobRunId = jobRunId;
        p.jobId = jobId;
        p.pipelineId = pipelineId;
        p.manifestVersion = manifestVersion;
        return p;
    }

    /**
     * Creates a processor that flips an existing {@code PENDING} slot to {@code READY}.
     *
     * @param manifestVersion expected manifest version
     * @param pipelineCommitId deterministic pipeline commit ID
     * @param quality aggregated pipeline metrics quality
     * @param degradationReason optional degradation reason
     * @param truncated whether detail measurements were truncated
     * @param omittedMeasurementCount count of omitted measurements
     * @param compressedMetricsBlob bounded compressed payload
     * @param contentFingerprint SHA-256 fingerprint of payload and metadata
     * @param sampledAtMs representative sample timestamp
     * @param publishedAtMs deterministic publication timestamp
     * @param expireAtMs unified job-level expiration deadline H (0 if job not yet terminal)
     * @return configured processor
     */
    public static PipelineHistoryEntryProcessor publishReady(
            long manifestVersion,
            String pipelineCommitId,
            MetricsQuality quality,
            String degradationReason,
            boolean truncated,
            int omittedMeasurementCount,
            byte[] compressedMetricsBlob,
            String contentFingerprint,
            long sampledAtMs,
            long publishedAtMs,
            long expireAtMs) {
        PipelineHistoryEntryProcessor p = new PipelineHistoryEntryProcessor();
        p.action = Action.PUBLISH_READY;
        p.manifestVersion = manifestVersion;
        p.pipelineCommitId = pipelineCommitId;
        p.quality = quality;
        p.degradationReason = degradationReason;
        p.truncated = truncated;
        p.omittedMeasurementCount = omittedMeasurementCount;
        p.compressedMetricsBlob = compressedMetricsBlob;
        p.contentFingerprint = contentFingerprint;
        p.sampledAtMs = sampledAtMs;
        p.publishedAtMs = publishedAtMs;
        p.expireAtMs = expireAtMs;
        return p;
    }

    /**
     * Creates a processor that marks an existing history entry {@code EXPIRED} and drops its
     * payload bytes once the parent run reaches H.
     *
     * @return configured processor
     */
    public static PipelineHistoryEntryProcessor markExpired() {
        PipelineHistoryEntryProcessor p = new PipelineHistoryEntryProcessor();
        p.action = Action.MARK_EXPIRED;
        return p;
    }

    public static PipelineHistoryEntryProcessor deleteIfExpired() {
        PipelineHistoryEntryProcessor p = new PipelineHistoryEntryProcessor();
        p.action = Action.DELETE_IF_EXPIRED;
        return p;
    }

    @Override
    public Outcome process(Map.Entry<Object, Object> entry) {
        Object raw = entry.getValue();
        PipelineHistoryRecord existing =
                raw instanceof PipelineHistoryRecord ? (PipelineHistoryRecord) raw : null;
        if (raw != null && existing == null) {
            return Outcome.CONFLICT;
        }
        switch (action) {
            case PRECREATE_PENDING:
                if (existing != null) {
                    if (existing.getManifestVersion() != manifestVersion) {
                        return Outcome.CONFLICT;
                    }
                    return Outcome.ALREADY_APPLIED;
                }
                entry.setValue(
                        new PipelineHistoryRecord(jobRunId, jobId, pipelineId, manifestVersion));
                return Outcome.APPLIED;

            case PUBLISH_READY:
                // Never create a missing key on publish replay.
                if (existing == null) {
                    return Outcome.ABSENT;
                }
                if (existing.getStatus() == PipelineHistoryRecord.Status.EXPIRED) {
                    return Outcome.EXPIRED;
                }
                if (existing.getManifestVersion() != manifestVersion) {
                    return Outcome.CONFLICT;
                }
                if (existing.getStatus() == PipelineHistoryRecord.Status.READY) {
                    if (Objects.equals(existing.getPipelineCommitId(), pipelineCommitId)
                            && Objects.equals(
                                    existing.getContentFingerprint(), contentFingerprint)) {
                        return Outcome.ALREADY_APPLIED;
                    }
                    return Outcome.CONFLICT;
                }
                if (expireAtMs > 0L && publishedAtMs >= expireAtMs) {
                    return Outcome.EXPIRED;
                }
                PipelineHistoryRecord ready = existing.copy();
                ready.publishReady(
                        pipelineCommitId,
                        quality,
                        degradationReason,
                        truncated,
                        omittedMeasurementCount,
                        compressedMetricsBlob,
                        contentFingerprint,
                        sampledAtMs,
                        publishedAtMs,
                        expireAtMs);
                entry.setValue(ready);
                return Outcome.APPLIED;

            case MARK_EXPIRED:
                if (existing == null) {
                    return Outcome.ABSENT;
                }
                if (existing.getStatus() == PipelineHistoryRecord.Status.EXPIRED) {
                    return Outcome.ALREADY_APPLIED;
                }
                PipelineHistoryRecord expired = existing.copy();
                expired.markExpired();
                entry.setValue(expired);
                return Outcome.APPLIED;

            case DELETE_IF_EXPIRED:
                if (existing == null) {
                    return Outcome.ABSENT;
                }
                if (existing.getStatus() != PipelineHistoryRecord.Status.EXPIRED) {
                    return Outcome.CONFLICT;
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
        return TaskDataSerializerHook.PIPELINE_HISTORY_PROCESSOR;
    }

    @Override
    public void writeData(ObjectDataOutput out) throws IOException {
        out.writeString(action == null ? null : action.name());
        out.writeString(jobRunId);
        out.writeLong(jobId);
        out.writeInt(pipelineId);
        out.writeLong(manifestVersion);
        out.writeString(pipelineCommitId);
        out.writeString(quality == null ? null : quality.name());
        out.writeString(degradationReason);
        out.writeBoolean(truncated);
        out.writeInt(omittedMeasurementCount);
        out.writeByteArray(compressedMetricsBlob);
        out.writeString(contentFingerprint);
        out.writeLong(sampledAtMs);
        out.writeLong(publishedAtMs);
        out.writeLong(expireAtMs);
    }

    @Override
    public void readData(ObjectDataInput in) throws IOException {
        String actionName = in.readString();
        this.action = actionName == null ? null : Action.valueOf(actionName);
        this.jobRunId = in.readString();
        this.jobId = in.readLong();
        this.pipelineId = in.readInt();
        this.manifestVersion = in.readLong();
        this.pipelineCommitId = in.readString();
        String qName = in.readString();
        this.quality = qName == null ? null : MetricsQuality.valueOf(qName);
        this.degradationReason = in.readString();
        this.truncated = in.readBoolean();
        this.omittedMeasurementCount = in.readInt();
        this.compressedMetricsBlob = in.readByteArray();
        this.contentFingerprint = in.readString();
        this.sampledAtMs = in.readLong();
        this.publishedAtMs = in.readLong();
        this.expireAtMs = in.readLong();
    }
}
