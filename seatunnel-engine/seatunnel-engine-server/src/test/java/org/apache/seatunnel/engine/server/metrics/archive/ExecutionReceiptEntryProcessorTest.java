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

import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.Map;

/**
 * Unit tests for partition-side receipt {@code EntryProcessor} invariants (B-1 key binding,
 * non-renewable creation deadline D, idempotent sample recording, conflict detection, deterministic
 * sealing, and conditional compaction/deletion).
 */
public class ExecutionReceiptEntryProcessorTest {

    private static final class SimpleMapEntry implements Map.Entry<Object, Object> {
        private final Object key;
        private Object value;

        private SimpleMapEntry(Object key, Object value) {
            this.key = key;
            this.value = value;
        }

        @Override
        public Object getKey() {
            return key;
        }

        @Override
        public Object getValue() {
            return value;
        }

        @Override
        public Object setValue(Object value) {
            Object old = this.value;
            this.value = value;
            return old;
        }
    }

    @Test
    public void testInitReceiptEnforcesDeadlineAndImmutableExecutionBinding() {
        ExecutionReceiptKey key =
                new ExecutionReceiptKey("run-1", new TaskGroupLocation(100L, 1, 1), 1);
        long deadline = 10_000L;

        // Creation after non-renewable deadline D must be rejected without creating a key.
        SimpleMapEntry expiredEntry = new SimpleMapEntry(key, null);
        InitExecutionReceiptEntryProcessor.Result expiredResult =
                new InitExecutionReceiptEntryProcessor(101L, "member-a", deadline, 10_001L)
                        .process(expiredEntry);
        Assertions.assertEquals(
                InitExecutionReceiptEntryProcessor.Result.EXPIRED_DEADLINE, expiredResult);
        Assertions.assertNull(expiredEntry.getValue());

        // Creation at or before D succeeds and binds executionId=101.
        SimpleMapEntry entry = new SimpleMapEntry(key, null);
        InitExecutionReceiptEntryProcessor.Result created =
                new InitExecutionReceiptEntryProcessor(101L, "member-a", deadline, 9_500L)
                        .process(entry);
        Assertions.assertEquals(InitExecutionReceiptEntryProcessor.Result.CREATED, created);
        ExecutionReceiptRecord record = (ExecutionReceiptRecord) entry.getValue();
        Assertions.assertNotNull(record);
        Assertions.assertEquals(101L, record.getExecutionId());
        Assertions.assertEquals(ExecutionReceiptRecord.Phase.OPEN, record.getPhase());

        // Same attemptSeq and executionId retry is idempotent even after D.
        InitExecutionReceiptEntryProcessor.Result retry =
                new InitExecutionReceiptEntryProcessor(101L, "member-a", deadline, 20_000L)
                        .process(entry);
        Assertions.assertEquals(InitExecutionReceiptEntryProcessor.Result.ALREADY_EXISTS, retry);

        // Same attemptSeq with a different executionId must return CONFLICT without overwriting.
        InitExecutionReceiptEntryProcessor.Result conflict =
                new InitExecutionReceiptEntryProcessor(102L, "member-b", deadline, 9_600L)
                        .process(entry);
        Assertions.assertEquals(InitExecutionReceiptEntryProcessor.Result.CONFLICT, conflict);
        Assertions.assertEquals(101L, ((ExecutionReceiptRecord) entry.getValue()).getExecutionId());
    }

    @Test
    public void testAcceptSampleNeverCreatesKeyAndEnforcesIdempotencyAndConflict() {
        ExecutionReceiptKey key =
                new ExecutionReceiptKey("run-1", new TaskGroupLocation(100L, 1, 2), 1);
        TerminalMetricsSummary summaryA = buildSummary("sample-1", "987", MetricsQuality.COMPLETE);
        TerminalMetricsSummary summaryTampered =
                buildSummary("sample-1", "999", MetricsQuality.COMPLETE);

        // Missing receipt key must never be created by sample acceptance.
        SimpleMapEntry missingEntry = new SimpleMapEntry(key, null);
        TaskStatusSampleAck missingAck =
                new AcceptTerminalSampleEntryProcessor(101L, summaryA).process(missingEntry);
        Assertions.assertEquals(TaskStatusSampleAck.STALE_EXECUTION, missingAck);
        Assertions.assertNull(missingEntry.getValue());

        // Pre-create receipt for executionId=101.
        SimpleMapEntry entry = new SimpleMapEntry(key, null);
        new InitExecutionReceiptEntryProcessor(101L, "member-a", 10_000L, 5_000L).process(entry);

        // Wrong executionId returns CONFLICT and preserves empty sample.
        Assertions.assertEquals(
                TaskStatusSampleAck.CONFLICT,
                new AcceptTerminalSampleEntryProcessor(999L, summaryA).process(entry));
        Assertions.assertNull(((ExecutionReceiptRecord) entry.getValue()).getTerminalSummary());

        // First matching sample is ACCEPTED.
        Assertions.assertEquals(
                TaskStatusSampleAck.ACCEPTED,
                new AcceptTerminalSampleEntryProcessor(101L, summaryA).process(entry));
        ExecutionReceiptRecord afterAccept = (ExecutionReceiptRecord) entry.getValue();
        Assertions.assertEquals("sample-1", afterAccept.getAcceptedSampleId());
        Assertions.assertEquals(
                summaryA.getContentFingerprint(), afterAccept.getAcceptedFingerprint());

        // Retrying with identical (sampleId, fingerprint) returns ALREADY_RECORDED.
        Assertions.assertEquals(
                TaskStatusSampleAck.ALREADY_RECORDED,
                new AcceptTerminalSampleEntryProcessor(101L, summaryA).process(entry));

        // Same sampleId with altered fingerprint returns CONFLICT without overwriting.
        Assertions.assertEquals(
                TaskStatusSampleAck.CONFLICT,
                new AcceptTerminalSampleEntryProcessor(101L, summaryTampered).process(entry));
        Assertions.assertEquals(
                summaryA.getContentFingerprint(),
                ((ExecutionReceiptRecord) entry.getValue()).getAcceptedFingerprint());
    }

    @Test
    public void testSealPrefersTerminalOverBackupAndRejectsPostSealSamples() {
        ExecutionReceiptKey key =
                new ExecutionReceiptKey("run-2", new TaskGroupLocation(200L, 1, 1), 1);
        TerminalMetricsSummary terminal = buildSummary("sample-t", "987", MetricsQuality.COMPLETE);
        TerminalMetricsSummary backup = buildSummary("sample-b", "900", MetricsQuality.BACKUP);

        // Case 1: terminal sample present -> selected over backup.
        SimpleMapEntry entryWithTerminal = new SimpleMapEntry(key, null);
        new InitExecutionReceiptEntryProcessor(101L, "m1", 10_000L, 1_000L)
                .process(entryWithTerminal);
        new AcceptTerminalSampleEntryProcessor(101L, terminal).process(entryWithTerminal);
        ExecutionReceiptRecord sealed1 =
                new SealExecutionReceiptEntryProcessor(101L, backup, 6_000L, "seal")
                        .process(entryWithTerminal);
        Assertions.assertEquals(ExecutionReceiptRecord.Phase.DECIDED, sealed1.getPhase());
        Assertions.assertEquals(MetricsQuality.COMPLETE, sealed1.getDecidedQuality());
        Assertions.assertEquals("sample-t", sealed1.getDecidedSummary().getSampleId());

        // Case 2: no terminal sample -> falls back to backup and refuses late new sample.
        SimpleMapEntry entryBackupOnly = new SimpleMapEntry(key, null);
        new InitExecutionReceiptEntryProcessor(102L, "m2", 10_000L, 1_000L)
                .process(entryBackupOnly);
        ExecutionReceiptRecord sealed2 =
                new SealExecutionReceiptEntryProcessor(102L, backup, 6_000L, "backup_used")
                        .process(entryBackupOnly);
        Assertions.assertEquals(ExecutionReceiptRecord.Phase.DECIDED, sealed2.getPhase());
        Assertions.assertEquals(MetricsQuality.BACKUP, sealed2.getDecidedQuality());
        Assertions.assertEquals(
                TaskStatusSampleAck.STALE_EXECUTION,
                new AcceptTerminalSampleEntryProcessor(102L, terminal).process(entryBackupOnly));

        // Case 3: neither terminal nor backup -> MISSING.
        SimpleMapEntry entryMissing = new SimpleMapEntry(key, null);
        new InitExecutionReceiptEntryProcessor(103L, "m3", 10_000L, 1_000L).process(entryMissing);
        ExecutionReceiptRecord sealed3 =
                new SealExecutionReceiptEntryProcessor(103L, null, 6_000L, "worker_lost")
                        .process(entryMissing);
        Assertions.assertEquals(MetricsQuality.MISSING, sealed3.getDecidedQuality());
        Assertions.assertNull(sealed3.getDecidedSummary());
    }

    @Test
    public void testConditionalCompactionAndPhysicalDeletionEnforcesGuards() {
        ExecutionReceiptKey key =
                new ExecutionReceiptKey("run-3", new TaskGroupLocation(300L, 1, 1), 1);
        SimpleMapEntry entry = new SimpleMapEntry(key, null);
        long deadline = 10_000L;
        long skew = 2_000L;
        new InitExecutionReceiptEntryProcessor(101L, "m1", deadline, 1_000L).process(entry);
        TerminalMetricsSummary terminal = buildSummary("sample-1", "987", MetricsQuality.COMPLETE);
        new AcceptTerminalSampleEntryProcessor(101L, terminal).process(entry);

        // OPEN receipt cannot be compacted or deleted.
        Assertions.assertEquals(
                DeleteExecutionReceiptEntryProcessor.Result.NOT_CLOSED,
                new DeleteExecutionReceiptEntryProcessor(101L, 0L, false, 20_000L, skew)
                        .process(entry));

        ExecutionReceiptRecord decided =
                new SealExecutionReceiptEntryProcessor(101L, null, 5_000L, null).process(entry);

        // Version mismatch is rejected.
        Assertions.assertEquals(
                DeleteExecutionReceiptEntryProcessor.Result.VERSION_MISMATCH,
                new DeleteExecutionReceiptEntryProcessor(
                                101L, decided.getVersion() + 99, false, 20_000L, skew)
                        .process(entry));

        // Before D + clockSkewMargin, physical deletion is denied, while compaction succeeds.
        Assertions.assertEquals(
                DeleteExecutionReceiptEntryProcessor.Result.DEADLINE_NOT_ELAPSED,
                new DeleteExecutionReceiptEntryProcessor(
                                101L, decided.getVersion(), false, 11_999L, skew)
                        .process(entry));
        Assertions.assertEquals(
                DeleteExecutionReceiptEntryProcessor.Result.COMPACTED,
                new DeleteExecutionReceiptEntryProcessor(
                                101L, decided.getVersion(), true, 11_999L, skew)
                        .process(entry));
        ExecutionReceiptRecord compacted = (ExecutionReceiptRecord) entry.getValue();
        Assertions.assertEquals(ExecutionReceiptRecord.Phase.COMPACTED, compacted.getPhase());
        Assertions.assertNull(compacted.getTerminalSummary());
        Assertions.assertNull(compacted.getDecidedSummary());
        Assertions.assertEquals("sample-1", compacted.getAcceptedSampleId());

        // Retrying the exact same sample against compacted receipt still returns ALREADY_RECORDED.
        Assertions.assertEquals(
                TaskStatusSampleAck.ALREADY_RECORDED,
                new AcceptTerminalSampleEntryProcessor(101L, terminal).process(entry));

        // Once safeNowMs >= D + clockSkewMargin, physical deletion removes the key.
        Assertions.assertEquals(
                DeleteExecutionReceiptEntryProcessor.Result.DELETED,
                new DeleteExecutionReceiptEntryProcessor(
                                101L, compacted.getVersion(), false, 12_000L, skew)
                        .process(entry));
        Assertions.assertNull(entry.getValue());
    }

    private static TerminalMetricsSummary buildSummary(
            String sampleId, String payload, MetricsQuality quality) {
        byte[] blob = payload.getBytes(StandardCharsets.UTF_8);
        String fp =
                TerminalMetricsSnapshotBuilder.computeFingerprint(
                        sampleId, quality, null, false, 0, blob);
        return new TerminalMetricsSummary(
                TerminalMetricsSummary.CURRENT_SCHEMA_VERSION,
                sampleId,
                fp,
                1_234L,
                1L,
                quality,
                null,
                false,
                0,
                blob);
    }
}
