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
 * Bounded immutable terminal metrics payload frozen on the worker once the last metric-writing task
 * in a task group exits.
 *
 * <p>Retransmissions of the same terminal notification reuse the same {@code sampleId} and {@code
 * contentFingerprint} so the coordinator receipt can verify idempotency and detect conflicting
 * payloads.
 */
public class TerminalMetricsSummary implements IdentifiedDataSerializable, Serializable {

    private static final long serialVersionUID = 1L;

    /** Current schema version for wire and archive payload compatibility. */
    public static final int CURRENT_SCHEMA_VERSION = 1;

    /** Default per-group serialized summary ceiling (64 KiB) from the Lite baseline. */
    public static final int DEFAULT_MAX_SUMMARY_BYTES = 64 * 1024;

    private int schemaVersion;
    private String sampleId;
    private String contentFingerprint;
    private long sampledAtMs;
    private long publishSeq;
    private MetricsQuality quality;
    private String degradationReason;
    private boolean truncated;
    private int omittedMeasurementCount;
    private byte[] compressedMetricsBlob;

    /** Default constructor required by Hazelcast serialization. */
    public TerminalMetricsSummary() {}

    /**
     * Creates an immutable terminal metrics summary for a single task-group execution.
     *
     * @param schemaVersion format version of this summary
     * @param sampleId deterministic identifier for idempotent retries
     * @param contentFingerprint SHA-256 hex digest of the canonical payload
     * @param sampledAtMs wall-clock timestamp when the snapshot was frozen on the worker
     * @param publishSeq monotonic publication sequence of the execution
     * @param quality provenance and completeness classification
     * @param degradationReason optional reason when quality is not COMPLETE
     * @param truncated whether optional detail measurements were dropped due to byte budget
     * @param omittedMeasurementCount count of measurements omitted due to truncation
     * @param compressedMetricsBlob compressed Hazelcast metrics blob, or empty/null when none
     */
    public TerminalMetricsSummary(
            int schemaVersion,
            String sampleId,
            String contentFingerprint,
            long sampledAtMs,
            long publishSeq,
            MetricsQuality quality,
            String degradationReason,
            boolean truncated,
            int omittedMeasurementCount,
            byte[] compressedMetricsBlob) {
        this.schemaVersion = schemaVersion;
        this.sampleId = sampleId;
        this.contentFingerprint = contentFingerprint;
        this.sampledAtMs = sampledAtMs;
        this.publishSeq = publishSeq;
        this.quality = quality;
        this.degradationReason = degradationReason;
        this.truncated = truncated;
        this.omittedMeasurementCount = omittedMeasurementCount;
        this.compressedMetricsBlob =
                compressedMetricsBlob == null
                        ? null
                        : Arrays.copyOf(compressedMetricsBlob, compressedMetricsBlob.length);
    }

    public int getSchemaVersion() {
        return schemaVersion;
    }

    public String getSampleId() {
        return sampleId;
    }

    public String getContentFingerprint() {
        return contentFingerprint;
    }

    public long getSampledAtMs() {
        return sampledAtMs;
    }

    public long getPublishSeq() {
        return publishSeq;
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
                ? null
                : Arrays.copyOf(compressedMetricsBlob, compressedMetricsBlob.length);
    }

    /**
     * Estimates the in-memory and wire byte footprint of this summary for worker-side bounded queue
     * accounting.
     *
     * @return approximate byte size of the payload
     */
    public int estimateBytes() {
        int size = 64;
        if (sampleId != null) {
            size += sampleId.length() * 2;
        }
        if (contentFingerprint != null) {
            size += contentFingerprint.length() * 2;
        }
        if (degradationReason != null) {
            size += degradationReason.length() * 2;
        }
        if (compressedMetricsBlob != null) {
            size += compressedMetricsBlob.length;
        }
        return size;
    }

    @Override
    public int getFactoryId() {
        return TaskDataSerializerHook.FACTORY_ID;
    }

    @Override
    public int getClassId() {
        return TaskDataSerializerHook.TERMINAL_METRICS_SUMMARY;
    }

    @Override
    public void writeData(ObjectDataOutput out) throws IOException {
        out.writeInt(schemaVersion);
        out.writeString(sampleId);
        out.writeString(contentFingerprint);
        out.writeLong(sampledAtMs);
        out.writeLong(publishSeq);
        out.writeString(quality == null ? null : quality.name());
        out.writeString(degradationReason);
        out.writeBoolean(truncated);
        out.writeInt(omittedMeasurementCount);
        out.writeByteArray(compressedMetricsBlob);
    }

    @Override
    public void readData(ObjectDataInput in) throws IOException {
        this.schemaVersion = in.readInt();
        this.sampleId = in.readString();
        this.contentFingerprint = in.readString();
        this.sampledAtMs = in.readLong();
        this.publishSeq = in.readLong();
        String qualityName = in.readString();
        this.quality = qualityName == null ? null : MetricsQuality.valueOf(qualityName);
        this.degradationReason = in.readString();
        this.truncated = in.readBoolean();
        this.omittedMeasurementCount = in.readInt();
        this.compressedMetricsBlob = in.readByteArray();
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        TerminalMetricsSummary that = (TerminalMetricsSummary) o;
        return schemaVersion == that.schemaVersion
                && sampledAtMs == that.sampledAtMs
                && publishSeq == that.publishSeq
                && truncated == that.truncated
                && omittedMeasurementCount == that.omittedMeasurementCount
                && Objects.equals(sampleId, that.sampleId)
                && Objects.equals(contentFingerprint, that.contentFingerprint)
                && quality == that.quality
                && Objects.equals(degradationReason, that.degradationReason)
                && Arrays.equals(compressedMetricsBlob, that.compressedMetricsBlob);
    }

    @Override
    public int hashCode() {
        int result =
                Objects.hash(
                        schemaVersion,
                        sampleId,
                        contentFingerprint,
                        sampledAtMs,
                        publishSeq,
                        quality,
                        degradationReason,
                        truncated,
                        omittedMeasurementCount);
        result = 31 * result + Arrays.hashCode(compressedMetricsBlob);
        return result;
    }
}
