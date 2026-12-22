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

import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.IdentifiedDataSerializable;

import java.io.IOException;
import java.io.Serializable;
import java.util.Arrays;

/**
 * Independent savepoint metrics baseline stored in {@code Constant.IMAP_METRICS_SAVEPOINT_BASELINE}
 * keyed by the concrete savepoint identifier.
 *
 * <p>Survives expiration ({@code H}) of the originating run's regular archive history and supports
 * at-most-once inheritance by a resuming {@code targetJobRunId} so the same logical dimensions are
 * never double-counted across retries or re-deployments.
 */
public class SavepointBaselineRecord implements IdentifiedDataSerializable, Serializable {

    private static final long serialVersionUID = 1L;

    private String savepointKey;
    private long jobId;
    private String sourceJobRunId;
    private String savepointId;
    private byte[] baselineMetricsBlob;
    private MetricsQuality quality;
    private String degradationReason;
    private long createdAtMs;
    private long expireAtMs;
    private String inheritedByJobRunId;
    private long version;

    /** Identifies the shared storage or local member that can verify a requested disposal. */
    private String disposalAuthority;

    /** A disposal can be recorded before the source run has published its baseline. */
    private boolean disposalOnly;

    /** Default constructor required by Hazelcast serialization. */
    public SavepointBaselineRecord() {}

    /**
     * Creates a new savepoint metrics baseline bound to a specific savepoint.
     *
     * @param savepointKey canonical map key (for example {@code jobId:savepointId})
     * @param jobId SeaTunnel job identifier
     * @param sourceJobRunId originating job run identifier
     * @param savepointId concrete savepoint identifier
     * @param baselineMetricsBlob compressed confirmed baseline counters
     * @param quality provenance quality of the captured baseline
     * @param degradationReason optional degradation reason when dimensions are missing
     * @param createdAtMs creation timestamp
     * @param expireAtMs independent savepoint baseline retention deadline (0 = policy managed)
     */
    public SavepointBaselineRecord(
            String savepointKey,
            long jobId,
            String sourceJobRunId,
            String savepointId,
            byte[] baselineMetricsBlob,
            MetricsQuality quality,
            String degradationReason,
            long createdAtMs,
            long expireAtMs) {
        this.savepointKey = savepointKey;
        this.jobId = jobId;
        this.sourceJobRunId = sourceJobRunId;
        this.savepointId = savepointId;
        this.baselineMetricsBlob =
                baselineMetricsBlob == null
                        ? new byte[0]
                        : Arrays.copyOf(baselineMetricsBlob, baselineMetricsBlob.length);
        this.quality = quality;
        this.degradationReason = degradationReason;
        this.createdAtMs = createdAtMs;
        this.expireAtMs = expireAtMs;
        this.version = 1L;
    }

    /**
     * Returns a shallow copy for atomic updates inside entry processors.
     *
     * @return copy of this baseline record
     */
    public SavepointBaselineRecord copy() {
        SavepointBaselineRecord copy = new SavepointBaselineRecord();
        copy.savepointKey = this.savepointKey;
        copy.jobId = this.jobId;
        copy.sourceJobRunId = this.sourceJobRunId;
        copy.savepointId = this.savepointId;
        copy.baselineMetricsBlob =
                this.baselineMetricsBlob == null
                        ? new byte[0]
                        : Arrays.copyOf(this.baselineMetricsBlob, this.baselineMetricsBlob.length);
        copy.quality = this.quality;
        copy.degradationReason = this.degradationReason;
        copy.createdAtMs = this.createdAtMs;
        copy.expireAtMs = this.expireAtMs;
        copy.inheritedByJobRunId = this.inheritedByJobRunId;
        copy.version = this.version;
        copy.disposalAuthority = this.disposalAuthority;
        copy.disposalOnly = this.disposalOnly;
        return copy;
    }

    /**
     * Builds the canonical storage key for a job's savepoint baseline.
     *
     * @param jobId SeaTunnel job ID
     * @param savepointId concrete savepoint identifier
     * @return canonical key
     */
    public static String buildKey(long jobId, String savepointId) {
        return jobId + ":" + savepointId;
    }

    /**
     * Builds the canonical per-pipeline storage key for a job's savepoint baseline so
     * multi-pipeline jobs never collide on a single slot.
     *
     * @param jobId SeaTunnel job ID
     * @param savepointId concrete savepoint identifier
     * @param pipelineId pipeline identifier
     * @return canonical per-pipeline key
     */
    public static String buildKey(long jobId, String savepointId, int pipelineId) {
        return jobId + ":" + savepointId + ":p" + pipelineId;
    }

    public String getSavepointKey() {
        return savepointKey;
    }

    public long getJobId() {
        return jobId;
    }

    public String getSourceJobRunId() {
        return sourceJobRunId;
    }

    public String getSavepointId() {
        return savepointId;
    }

    public byte[] getBaselineMetricsBlob() {
        return baselineMetricsBlob == null
                ? new byte[0]
                : Arrays.copyOf(baselineMetricsBlob, baselineMetricsBlob.length);
    }

    public MetricsQuality getQuality() {
        return quality;
    }

    public String getDegradationReason() {
        return degradationReason;
    }

    public long getCreatedAtMs() {
        return createdAtMs;
    }

    public long getExpireAtMs() {
        return expireAtMs;
    }

    public String getInheritedByJobRunId() {
        return inheritedByJobRunId;
    }

    public String getDisposalAuthority() {
        return disposalAuthority;
    }

    public boolean isDisposalOnly() {
        return disposalOnly;
    }

    /** Creates a retryable disposal record for an as-yet unpublished source baseline. */
    static SavepointBaselineRecord pendingDisposal(
            String key, long jobId, String sourceRunId, String savepointId, String authority) {
        SavepointBaselineRecord record =
                new SavepointBaselineRecord(
                        key, jobId, sourceRunId, savepointId, null, null, null, 0L, 0L);
        record.disposalOnly = true;
        record.requestDisposal(authority);
        return record;
    }

    void requestDisposal(String authority) {
        this.disposalAuthority = authority;
        this.version++;
    }

    void clearInheritance() {
        inheritedByJobRunId = null;
        version++;
    }

    public long getVersion() {
        return version;
    }

    void markInheritedBy(String targetJobRunId) {
        this.inheritedByJobRunId = targetJobRunId;
        this.version++;
    }

    @Override
    public int getFactoryId() {
        return TaskDataSerializerHook.FACTORY_ID;
    }

    @Override
    public int getClassId() {
        return TaskDataSerializerHook.SAVEPOINT_BASELINE_RECORD;
    }

    @Override
    public void writeData(ObjectDataOutput out) throws IOException {
        out.writeString(savepointKey);
        out.writeLong(jobId);
        out.writeString(sourceJobRunId);
        out.writeString(savepointId);
        out.writeByteArray(baselineMetricsBlob);
        out.writeString(quality == null ? null : quality.name());
        out.writeString(degradationReason);
        out.writeLong(createdAtMs);
        out.writeLong(expireAtMs);
        out.writeString(inheritedByJobRunId);
        out.writeLong(version);
        out.writeString(disposalAuthority);
        out.writeBoolean(disposalOnly);
    }

    @Override
    public void readData(ObjectDataInput in) throws IOException {
        this.savepointKey = in.readString();
        this.jobId = in.readLong();
        this.sourceJobRunId = in.readString();
        this.savepointId = in.readString();
        this.baselineMetricsBlob = in.readByteArray();
        String qName = in.readString();
        this.quality = qName == null ? null : MetricsQuality.valueOf(qName);
        this.degradationReason = in.readString();
        this.createdAtMs = in.readLong();
        this.expireAtMs = in.readLong();
        this.inheritedByJobRunId = in.readString();
        this.version = in.readLong();
        this.disposalAuthority = in.readString();
        this.disposalOnly = in.readBoolean();
    }
}
