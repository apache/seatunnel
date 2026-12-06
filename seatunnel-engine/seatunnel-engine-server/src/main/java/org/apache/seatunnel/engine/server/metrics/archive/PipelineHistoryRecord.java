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
import java.util.Objects;

/**
 * Bounded per-pipeline archived history {@code History(jobRunId, pipelineId)} stored in {@code
 * Constant.IMAP_METRICS_PIPELINE_ARCHIVE}.
 */
public class PipelineHistoryRecord implements IdentifiedDataSerializable, Serializable {

    private static final long serialVersionUID = 1L;

    /** Typed Hazelcast key {@code History(jobRunId, pipelineId)}. */
    public static final class Key implements IdentifiedDataSerializable, Serializable {

        private static final long serialVersionUID = 1L;

        private String jobRunId;
        private int pipelineId;

        public Key() {}

        public Key(String jobRunId, int pipelineId) {
            this.jobRunId = jobRunId;
            this.pipelineId = pipelineId;
        }

        public String getJobRunId() {
            return jobRunId;
        }

        public int getPipelineId() {
            return pipelineId;
        }

        @Override
        public int getFactoryId() {
            return TaskDataSerializerHook.FACTORY_ID;
        }

        @Override
        public int getClassId() {
            return TaskDataSerializerHook.PIPELINE_HISTORY_KEY;
        }

        @Override
        public void writeData(ObjectDataOutput out) throws IOException {
            out.writeString(jobRunId);
            out.writeInt(pipelineId);
        }

        @Override
        public void readData(ObjectDataInput in) throws IOException {
            this.jobRunId = in.readString();
            this.pipelineId = in.readInt();
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            Key that = (Key) o;
            return pipelineId == that.pipelineId && Objects.equals(jobRunId, that.jobRunId);
        }

        @Override
        public int hashCode() {
            return Objects.hash(jobRunId, pipelineId);
        }
    }

    /**
     * Default per-pipeline history payload ceiling (512 KiB, tunable across 256 KiB / 512 KiB / 1
     * MiB).
     */
    public static final int DEFAULT_MAX_HISTORY_BYTES = 512 * 1024;

    /** Current archive schema version. */
    public static final int CURRENT_SCHEMA_VERSION = 1;

    /** Lifecycle state of a pipeline history slot. */
    public enum Status {
        PENDING,
        READY,
        EXPIRED
    }

    private int schemaVersion = CURRENT_SCHEMA_VERSION;
    private String jobRunId;
    private long jobId;
    private int pipelineId;
    private long manifestVersion;
    private Status status = Status.PENDING;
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
    private long version;

    /** Default constructor required by Hazelcast serialization. */
    public PipelineHistoryRecord() {}

    /**
     * Creates a pre-authorized {@link Status#PENDING} pipeline history slot.
     *
     * @param jobRunId owning job run identifier
     * @param jobId SeaTunnel job identifier
     * @param pipelineId pipeline identifier
     * @param manifestVersion parent manifest version
     */
    public PipelineHistoryRecord(
            String jobRunId, long jobId, int pipelineId, long manifestVersion) {
        this.schemaVersion = CURRENT_SCHEMA_VERSION;
        this.jobRunId = jobRunId;
        this.jobId = jobId;
        this.pipelineId = pipelineId;
        this.manifestVersion = manifestVersion;
        this.status = Status.PENDING;
        this.version = 1L;
    }

    /**
     * Returns a copy for atomic mutations inside entry processors.
     *
     * @return copy of this record
     */
    public PipelineHistoryRecord copy() {
        PipelineHistoryRecord copy = new PipelineHistoryRecord();
        copy.schemaVersion = this.schemaVersion;
        copy.jobRunId = this.jobRunId;
        copy.jobId = this.jobId;
        copy.pipelineId = this.pipelineId;
        copy.manifestVersion = this.manifestVersion;
        copy.status = this.status;
        copy.pipelineCommitId = this.pipelineCommitId;
        copy.quality = this.quality;
        copy.degradationReason = this.degradationReason;
        copy.truncated = this.truncated;
        copy.omittedMeasurementCount = this.omittedMeasurementCount;
        copy.compressedMetricsBlob =
                this.compressedMetricsBlob == null
                        ? null
                        : Arrays.copyOf(
                                this.compressedMetricsBlob, this.compressedMetricsBlob.length);
        copy.contentFingerprint = this.contentFingerprint;
        copy.sampledAtMs = this.sampledAtMs;
        copy.publishedAtMs = this.publishedAtMs;
        copy.expireAtMs = this.expireAtMs;
        copy.version = this.version;
        return copy;
    }

    public int getSchemaVersion() {
        return schemaVersion;
    }

    public String getJobRunId() {
        return jobRunId;
    }

    public long getJobId() {
        return jobId;
    }

    public int getPipelineId() {
        return pipelineId;
    }

    public long getManifestVersion() {
        return manifestVersion;
    }

    public Status getStatus() {
        return status;
    }

    public String getPipelineCommitId() {
        return pipelineCommitId;
    }

    public MetricsQuality getQuality() {
        return quality;
    }

    public String getDegradationReason() {
        return degradationReason;
    }

    public boolean isTruncated() {
        return truncated;
    }

    public int getOmittedMeasurementCount() {
        return omittedMeasurementCount;
    }

    public byte[] getCompressedMetricsBlob() {
        return compressedMetricsBlob == null
                ? new byte[0]
                : Arrays.copyOf(compressedMetricsBlob, compressedMetricsBlob.length);
    }

    public int getPayloadBytes() {
        return compressedMetricsBlob == null ? 0 : compressedMetricsBlob.length;
    }

    public String getContentFingerprint() {
        return contentFingerprint;
    }

    public long getSampledAtMs() {
        return sampledAtMs;
    }

    public long getPublishedAtMs() {
        return publishedAtMs;
    }

    public long getExpireAtMs() {
        return expireAtMs;
    }

    public long getVersion() {
        return version;
    }

    void publishReady(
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
        this.status = Status.READY;
        this.pipelineCommitId = pipelineCommitId;
        this.quality = quality;
        this.degradationReason = degradationReason;
        this.truncated = truncated;
        this.omittedMeasurementCount = omittedMeasurementCount;
        this.compressedMetricsBlob =
                compressedMetricsBlob == null
                        ? new byte[0]
                        : Arrays.copyOf(compressedMetricsBlob, compressedMetricsBlob.length);
        this.contentFingerprint = contentFingerprint;
        this.sampledAtMs = sampledAtMs;
        this.publishedAtMs = publishedAtMs;
        this.expireAtMs = expireAtMs;
        this.version++;
    }

    void markExpired() {
        this.status = Status.EXPIRED;
        this.compressedMetricsBlob = null;
        this.version++;
    }

    @Override
    public int getFactoryId() {
        return TaskDataSerializerHook.FACTORY_ID;
    }

    @Override
    public int getClassId() {
        return TaskDataSerializerHook.PIPELINE_HISTORY_RECORD;
    }

    @Override
    public void writeData(ObjectDataOutput out) throws IOException {
        out.writeInt(schemaVersion);
        out.writeString(jobRunId);
        out.writeLong(jobId);
        out.writeInt(pipelineId);
        out.writeLong(manifestVersion);
        out.writeString(status == null ? null : status.name());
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
        out.writeLong(version);
    }

    @Override
    public void readData(ObjectDataInput in) throws IOException {
        this.schemaVersion = in.readInt();
        this.jobRunId = in.readString();
        this.jobId = in.readLong();
        this.pipelineId = in.readInt();
        this.manifestVersion = in.readLong();
        String statusName = in.readString();
        this.status = statusName == null ? Status.PENDING : Status.valueOf(statusName);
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
        this.version = in.readLong();
    }
}
