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

import org.apache.seatunnel.api.common.metrics.MetricNames;
import org.apache.seatunnel.api.common.metrics.MetricTags;
import org.apache.seatunnel.engine.server.TaskExecutionService;
import org.apache.seatunnel.engine.server.execution.Task;
import org.apache.seatunnel.engine.server.execution.TaskExecutionContext;
import org.apache.seatunnel.engine.server.execution.TaskGroup;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.metrics.JobMetricsUtil;

import com.hazelcast.cluster.Member;
import com.hazelcast.internal.metrics.MetricDescriptor;
import com.hazelcast.internal.metrics.MetricsCollectionContext;
import com.hazelcast.internal.metrics.ProbeLevel;
import com.hazelcast.internal.metrics.ProbeUnit;
import com.hazelcast.internal.metrics.impl.DefaultMetricDescriptorSupplier;
import com.hazelcast.internal.metrics.impl.MetricsCompressor;
import lombok.extern.slf4j.Slf4j;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.UnaryOperator;

import static org.apache.seatunnel.api.common.metrics.MetricTags.JOB_ID;
import static org.apache.seatunnel.api.common.metrics.MetricTags.PIPELINE_ID;
import static org.apache.seatunnel.api.common.metrics.MetricTags.TASK_GROUP_ID;
import static org.apache.seatunnel.api.common.metrics.MetricTags.TASK_GROUP_LOCATION;
import static org.apache.seatunnel.api.common.metrics.MetricTags.TASK_ID;

/**
 * Freezes a bounded, immutable {@link TerminalMetricsSummary} for a completing {@link TaskGroup}.
 *
 * <p>Collects measurements from both {@code SeaTunnelTask} and {@code CoordinatorTask} instances
 * using the same tag layout as dynamic metrics export, enforces the configured byte budget before
 * returning, and computes a deterministic SHA-256 fingerprint for idempotent receipt verification.
 */
@Slf4j
public final class TerminalMetricsSnapshotBuilder {

    private static final int MAX_CAPTURED_ENTRIES_BEFORE_TRUNCATION = 4096;

    private static final Set<String> CORE_METRIC_NAMES =
            new HashSet<>(
                    Arrays.asList(
                            MetricNames.SOURCE_RECEIVED_COUNT,
                            MetricNames.SOURCE_RECEIVED_BYTES,
                            MetricNames.SINK_WRITE_COUNT,
                            MetricNames.SINK_WRITE_BYTES,
                            MetricNames.INTERMEDIATE_QUEUE_SIZE));

    private TerminalMetricsSnapshotBuilder() {}

    /**
     * Captures and freezes a bounded terminal metrics summary for a task group.
     *
     * @param jobRunId owning job run identifier
     * @param attemptSeq monotonic deployment attempt sequence
     * @param executionId deployment execution identifier
     * @param taskGroup completed task group whose tasks have finished writing metrics
     * @param localMember local Hazelcast member providing member UUID and address tags
     * @param publishSeq monotonic publication sequence of this execution
     * @param sampledAtMs wall-clock freeze timestamp
     * @param closeFailed whether any task in this group failed or timed out during {@code close()}
     * @param closeFailureDetail diagnostic description of close failure, if any
     * @param maxSummaryBytes serialized byte ceiling for the compressed blob
     * @return immutable terminal metrics summary
     */
    public static TerminalMetricsSummary build(
            String jobRunId,
            int attemptSeq,
            long executionId,
            TaskGroup taskGroup,
            Member localMember,
            long publishSeq,
            long sampledAtMs,
            boolean closeFailed,
            String closeFailureDetail,
            int maxSummaryBytes) {
        int budget =
                maxSummaryBytes > 0
                        ? maxSummaryBytes
                        : TerminalMetricsSummary.DEFAULT_MAX_SUMMARY_BYTES;
        TaskGroupLocation location = taskGroup.getTaskGroupLocation();
        String sampleId = buildSampleId(jobRunId, location, attemptSeq, executionId);

        UnaryOperator<MetricDescriptor> memberPrefixFn =
                localMember == null
                        ? UnaryOperator.identity()
                        : JobMetricsUtil.addMemberPrefixFn(localMember);
        MetricDescriptor baseDescriptor =
                DefaultMetricDescriptorSupplier.DEFAULT_DESCRIPTOR_SUPPLIER
                        .get()
                        .withTag(MetricTags.SERVICE, TaskExecutionService.class.getSimpleName())
                        .withTag(TASK_GROUP_LOCATION, location.toString())
                        .withTag(JOB_ID, String.valueOf(location.getJobId()))
                        .withTag(PIPELINE_ID, String.valueOf(location.getPipelineId()))
                        .withTag(TASK_GROUP_ID, String.valueOf(location.getTaskGroupId()));

        List<CapturedMeasurement> coreEntries = new ArrayList<>();
        List<CapturedMeasurement> detailEntries = new ArrayList<>();
        int[] droppedBeforeEncode = new int[] {0};

        BoundedCollectionContext collector =
                new BoundedCollectionContext(
                        memberPrefixFn, coreEntries, detailEntries, droppedBeforeEncode);

        boolean hadMetricTask = false;
        for (Task task : taskGroup.getTasks()) {
            if (task.getMetricsContext() != null) {
                hadMetricTask = true;
            }
            MetricDescriptor taskDescriptor =
                    baseDescriptor.copy().withTag(TASK_ID, String.valueOf(task.getTaskID()));
            try {
                collector.execution =
                        jobRunId == null
                                        || (attemptSeq == 1
                                                && jobRunId.startsWith(
                                                        TaskExecutionContext
                                                                .LEGACY_RECOVERY_PREFIX))
                                ? null
                                : task.getExecutionContext();
                task.provideDynamicMetrics(taskDescriptor, collector);
            } catch (Throwable t) {
                log.warn(
                        "Failed to collect dynamic metrics for task {} in {}",
                        task.getTaskID(),
                        location,
                        t);
                closeFailed = true;
                closeFailureDetail =
                        appendReason(
                                closeFailureDetail,
                                "collect_error:" + t.getClass().getSimpleName());
            }
        }

        if (collector.counterReset) {
            closeFailed = true;
            closeFailureDetail = appendReason(closeFailureDetail, "counter_reset");
        }
        if (coreEntries.isEmpty() && detailEntries.isEmpty()) {
            MetricsQuality quality;
            String reason = closeFailureDetail;
            if (closeFailed) {
                quality = MetricsQuality.MISSING;
                reason = appendReason(reason, "no_measurements_after_close_failure");
            } else if (!hadMetricTask) {
                quality = MetricsQuality.NOT_APPLICABLE;
                reason = "no_applicable_metrics";
            } else {
                quality = MetricsQuality.COMPLETE;
            }
            byte[] emptyBlob = new byte[0];
            String fingerprint = computeFingerprint(sampleId, quality, reason, false, 0, emptyBlob);
            return new TerminalMetricsSummary(
                    TerminalMetricsSummary.CURRENT_SCHEMA_VERSION,
                    sampleId,
                    fingerprint,
                    sampledAtMs,
                    publishSeq,
                    quality,
                    reason,
                    false,
                    0,
                    emptyBlob);
        }

        boolean truncated = droppedBeforeEncode[0] > 0;
        int omittedCount = droppedBeforeEncode[0];
        byte[] blob = encodeAll(coreEntries, detailEntries);

        if (blob.length > budget) {
            truncated = true;
            // First drop optional detail measurements while preserving core counters.
            byte[] coreBlob = encodeAll(coreEntries, new ArrayList<>());
            if (coreBlob.length <= budget) {
                omittedCount += detailEntries.size();
                blob = coreBlob;
            } else {
                // Binary search largest prefix of core entries that fits within budget.
                int fit = fitPrefixWithinBudget(coreEntries, budget);
                omittedCount += detailEntries.size() + (coreEntries.size() - fit);
                blob = encodePrefix(coreEntries, fit);
            }
        }

        String reason = closeFailureDetail;
        if (truncated) {
            reason = appendReason(reason, "summary_budget_exceeded");
        }
        MetricsQuality quality;
        if (blob.length == 0 && (truncated || closeFailed)) {
            quality = MetricsQuality.MISSING;
        } else if (closeFailed || truncated) {
            quality = MetricsQuality.PARTIAL;
        } else {
            quality = MetricsQuality.COMPLETE;
        }

        String fingerprint =
                computeFingerprint(sampleId, quality, reason, truncated, omittedCount, blob);
        return new TerminalMetricsSummary(
                TerminalMetricsSummary.CURRENT_SCHEMA_VERSION,
                sampleId,
                fingerprint,
                sampledAtMs,
                publishSeq,
                quality,
                reason,
                truncated,
                omittedCount,
                blob);
    }

    /**
     * Captures a bounded periodic backup snapshot with {@link MetricsQuality#BACKUP} (or {@link
     * MetricsQuality#PARTIAL} when truncated) sharing the exact tag layout and byte budget as
     * terminal snapshots.
     */
    public static TerminalMetricsSummary buildBackup(
            String jobRunId,
            int attemptSeq,
            long executionId,
            TaskGroup taskGroup,
            Member localMember,
            long publishSeq,
            long sampledAtMs,
            int maxSummaryBytes) {
        TerminalMetricsSummary raw =
                build(
                        jobRunId,
                        attemptSeq,
                        executionId,
                        taskGroup,
                        localMember,
                        publishSeq,
                        sampledAtMs,
                        false,
                        null,
                        maxSummaryBytes);
        MetricsQuality backupQuality =
                raw.getQuality() == MetricsQuality.COMPLETE
                        ? MetricsQuality.BACKUP
                        : raw.getQuality();
        if (backupQuality == raw.getQuality()) {
            return raw;
        }
        String fp =
                computeFingerprint(
                        raw.getSampleId(),
                        backupQuality,
                        raw.getDegradationReason(),
                        raw.isTruncated(),
                        raw.getOmittedMeasurementCount(),
                        raw.getCompressedMetricsBlob());
        return new TerminalMetricsSummary(
                raw.getSchemaVersion(),
                raw.getSampleId(),
                fp,
                raw.getSampledAtMs(),
                raw.getPublishSeq(),
                backupQuality,
                raw.getDegradationReason(),
                raw.isTruncated(),
                raw.getOmittedMeasurementCount(),
                raw.getCompressedMetricsBlob());
    }

    /**
     * Builds a deterministic sample identifier for a task-group execution attempt.
     *
     * @param jobRunId owning job run ID
     * @param location task group location
     * @param attemptSeq monotonic attempt sequence
     * @param executionId execution ID
     * @return deterministic sample identifier
     */
    public static String buildSampleId(
            String jobRunId, TaskGroupLocation location, int attemptSeq, long executionId) {
        String run = jobRunId == null ? "legacy" : jobRunId;
        return run
                + ":"
                + location.getJobId()
                + ":"
                + location.getPipelineId()
                + ":"
                + location.getTaskGroupId()
                + ":"
                + attemptSeq
                + ":"
                + executionId;
    }

    /**
     * Computes a canonical SHA-256 fingerprint over the summary metadata and compressed blob.
     *
     * @param sampleId sample identifier
     * @param quality metrics quality
     * @param degradationReason optional degradation reason
     * @param truncated whether truncation occurred
     * @param omittedCount omitted measurement count
     * @param blob compressed metrics blob
     * @return 64-character lowercase hexadecimal SHA-256 digest
     */
    public static String computeFingerprint(
            String sampleId,
            MetricsQuality quality,
            String degradationReason,
            boolean truncated,
            int omittedCount,
            byte[] blob) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            updateString(digest, sampleId);
            updateString(digest, quality == null ? "" : quality.name());
            updateString(digest, degradationReason == null ? "" : degradationReason);
            digest.update((byte) (truncated ? 1 : 0));
            digest.update((byte) (omittedCount >>> 24));
            digest.update((byte) (omittedCount >>> 16));
            digest.update((byte) (omittedCount >>> 8));
            digest.update((byte) omittedCount);
            if (blob != null) {
                digest.update(blob);
            }
            return toHex(digest.digest());
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 algorithm is unavailable", e);
        }
    }

    private static byte[] encodeAll(
            List<CapturedMeasurement> coreEntries, List<CapturedMeasurement> detailEntries) {
        MetricsCompressor compressor = new MetricsCompressor();
        for (CapturedMeasurement entry : coreEntries) {
            entry.writeTo(compressor);
        }
        for (CapturedMeasurement entry : detailEntries) {
            entry.writeTo(compressor);
        }
        return compressor.getBlobAndReset();
    }

    private static byte[] encodePrefix(List<CapturedMeasurement> entries, int count) {
        if (count <= 0) {
            return new byte[0];
        }
        MetricsCompressor compressor = new MetricsCompressor();
        for (int i = 0; i < count; i++) {
            entries.get(i).writeTo(compressor);
        }
        return compressor.getBlobAndReset();
    }

    private static int fitPrefixWithinBudget(List<CapturedMeasurement> entries, int budget) {
        int low = 0;
        int high = entries.size();
        while (low < high) {
            int mid = (low + high + 1) >>> 1;
            if (encodePrefix(entries, mid).length <= budget) {
                low = mid;
            } else {
                high = mid - 1;
            }
        }
        return low;
    }

    private static String appendReason(String existing, String addition) {
        if (addition == null || addition.isEmpty()) {
            return existing;
        }
        if (existing == null || existing.isEmpty()) {
            return addition;
        }
        return existing + ";" + addition;
    }

    private static void updateString(MessageDigest digest, String value) {
        if (value != null) {
            digest.update(value.getBytes(StandardCharsets.UTF_8));
        }
        digest.update((byte) 0);
    }

    private static String toHex(byte[] bytes) {
        char[] hex = new char[bytes.length * 2];
        char[] digits = "0123456789abcdef".toCharArray();
        for (int i = 0; i < bytes.length; i++) {
            int v = bytes[i] & 0xFF;
            hex[i * 2] = digits[v >>> 4];
            hex[i * 2 + 1] = digits[v & 0x0F];
        }
        return new String(hex);
    }

    private static boolean isCoreMetric(String metricName) {
        if (metricName == null) {
            return false;
        }
        if (CORE_METRIC_NAMES.contains(metricName)) {
            return true;
        }
        for (String core : CORE_METRIC_NAMES) {
            if (metricName.startsWith(core + "#")) {
                return true;
            }
        }
        return false;
    }

    private static final class CapturedMeasurement {
        private final MetricDescriptor descriptor;
        private final boolean isDouble;
        private final long longValue;
        private final double doubleValue;

        private CapturedMeasurement(MetricDescriptor descriptor, long value) {
            this.descriptor = descriptor;
            this.isDouble = false;
            this.longValue = value;
            this.doubleValue = 0.0d;
        }

        private CapturedMeasurement(MetricDescriptor descriptor, double value) {
            this.descriptor = descriptor;
            this.isDouble = true;
            this.longValue = 0L;
            this.doubleValue = value;
        }

        private void writeTo(MetricsCompressor compressor) {
            if (isDouble) {
                compressor.addDouble(descriptor, doubleValue);
            } else {
                compressor.addLong(descriptor, longValue);
            }
        }
    }

    private static final class BoundedCollectionContext implements MetricsCollectionContext {

        private final UnaryOperator<MetricDescriptor> memberPrefixFn;
        private final List<CapturedMeasurement> coreEntries;
        private final List<CapturedMeasurement> detailEntries;
        private final int[] droppedBeforeEncode;
        // The collector is local to one snapshot and visits tasks sequentially.
        private TaskExecutionContext execution;
        private boolean counterReset;

        private BoundedCollectionContext(
                UnaryOperator<MetricDescriptor> memberPrefixFn,
                List<CapturedMeasurement> coreEntries,
                List<CapturedMeasurement> detailEntries,
                int[] droppedBeforeEncode) {
            this.memberPrefixFn = memberPrefixFn;
            this.coreEntries = coreEntries;
            this.detailEntries = detailEntries;
            this.droppedBeforeEncode = droppedBeforeEncode;
        }

        @Override
        public void collect(
                MetricDescriptor descriptor,
                String name,
                ProbeLevel level,
                ProbeUnit unit,
                long value) {
            MetricDescriptor full =
                    memberPrefixFn.apply(descriptor.copy().withMetric(name).withUnit(unit));
            record(name, new CapturedMeasurement(full, value));
        }

        @Override
        public void collect(
                MetricDescriptor descriptor,
                String name,
                ProbeLevel level,
                ProbeUnit unit,
                double value) {
            MetricDescriptor full =
                    memberPrefixFn.apply(descriptor.copy().withMetric(name).withUnit(unit));
            record(name, new CapturedMeasurement(full, value));
        }

        @Override
        public void collect(MetricDescriptor descriptor, long value) {
            MetricDescriptor full = memberPrefixFn.apply(descriptor.copy());
            record(full.metric(), new CapturedMeasurement(full, value));
        }

        @Override
        public void collect(MetricDescriptor descriptor, double value) {
            MetricDescriptor full = memberPrefixFn.apply(descriptor.copy());
            record(full.metric(), new CapturedMeasurement(full, value));
        }

        @Override
        public void collect(MetricDescriptor descriptor, Object source) {
            // Static object reflection probes are not part of per-task metric context exports.
        }

        private void record(String name, CapturedMeasurement entry) {
            if (!entry.isDouble
                    && execution != null
                    && MetricsArchiveCoordinator.isAdditiveMetric(name)) {
                long initial = execution.getInitialCounter(name);
                if (entry.longValue < initial) {
                    counterReset = true;
                    return;
                }
                if (initial != 0) {
                    entry = new CapturedMeasurement(entry.descriptor, entry.longValue - initial);
                }
            }
            if (isCoreMetric(name)) {
                if (coreEntries.size() < MAX_CAPTURED_ENTRIES_BEFORE_TRUNCATION) {
                    coreEntries.add(entry);
                } else {
                    droppedBeforeEncode[0]++;
                }
            } else {
                if (detailEntries.size() < MAX_CAPTURED_ENTRIES_BEFORE_TRUNCATION) {
                    detailEntries.add(entry);
                } else {
                    droppedBeforeEncode[0]++;
                }
            }
        }
    }
}
