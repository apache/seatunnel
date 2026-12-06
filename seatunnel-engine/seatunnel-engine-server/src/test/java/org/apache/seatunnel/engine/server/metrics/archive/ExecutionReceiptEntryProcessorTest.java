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

import com.hazelcast.map.EntryProcessor;

import java.nio.charset.StandardCharsets;
import java.util.Map;

/**
 * Unit tests for partition-side receipt {@code EntryProcessor} invariants (B-1 key binding,
 * non-renewable creation deadline D evaluated on partition primary clock with backup replication,
 * idempotent sample recording, conflict detection, deterministic sealing, and conditional
 * compaction/deletion).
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
        ExecutionReceiptRecord.Key key =
                new ExecutionReceiptRecord.Key("run-1", new TaskGroupLocation(100L, 1, 1), 1);
        long deadline = 10_000L;

        // Creation after non-renewable deadline D must be rejected without creating a key.
        SimpleMapEntry expiredEntry = new SimpleMapEntry(key, null);
        Object expiredResult =
                ExecutionReceiptEntryProcessor.init(101L, "member-a", deadline, 10_001L)
                        .process(expiredEntry);
        Assertions.assertEquals(
                ExecutionReceiptEntryProcessor.InitResult.EXPIRED_DEADLINE, expiredResult);
        Assertions.assertNull(expiredEntry.getValue());

        // Creation at or before D succeeds and binds executionId=101.
        SimpleMapEntry entry = new SimpleMapEntry(key, null);
        Object created =
                ExecutionReceiptEntryProcessor.init(101L, "member-a", deadline, 9_500L)
                        .process(entry);
        Assertions.assertEquals(ExecutionReceiptEntryProcessor.InitResult.CREATED, created);
        ExecutionReceiptRecord record = (ExecutionReceiptRecord) entry.getValue();
        Assertions.assertNotNull(record);
        Assertions.assertEquals(101L, record.getExecutionId());
        Assertions.assertEquals(ExecutionReceiptRecord.Phase.OPEN, record.getPhase());

        // Same attemptSeq and executionId retry is idempotent even after D.
        Object retry =
                ExecutionReceiptEntryProcessor.init(101L, "member-a", deadline, 20_000L)
                        .process(entry);
        Assertions.assertEquals(ExecutionReceiptEntryProcessor.InitResult.ALREADY_EXISTS, retry);

        // Same attemptSeq with a different executionId must return CONFLICT without overwriting.
        Object conflict =
                ExecutionReceiptEntryProcessor.init(102L, "member-b", deadline, 9_600L)
                        .process(entry);
        Assertions.assertEquals(ExecutionReceiptEntryProcessor.InitResult.CONFLICT, conflict);
        Assertions.assertEquals(101L, ((ExecutionReceiptRecord) entry.getValue()).getExecutionId());
    }

    @Test
    public void testInitUsesPrimaryWallClockWhenNowIsZeroAndReplicatesResolvedClockToBackup() {
        ExecutionReceiptRecord.Key key =
                new ExecutionReceiptRecord.Key("run-clock", new TaskGroupLocation(101L, 1, 1), 1);

        // Delayed INIT with caller nowMs=0L and past deadline must be rejected by primary clock.
        SimpleMapEntry expiredEntry = new SimpleMapEntry(key, null);
        long pastDeadline = System.currentTimeMillis() - 1_000L;
        ExecutionReceiptEntryProcessor expiredProc =
                ExecutionReceiptEntryProcessor.init(201L, "member-a", pastDeadline, 0L);
        Assertions.assertEquals(
                ExecutionReceiptEntryProcessor.InitResult.EXPIRED_DEADLINE,
                expiredProc.process(expiredEntry));
        Assertions.assertNull(expiredEntry.getValue());

        // Valid INIT with caller nowMs=0L creates on primary and replicates resolved timestamp to
        // backup.
        SimpleMapEntry primaryEntry = new SimpleMapEntry(key, null);
        long futureDeadline = System.currentTimeMillis() + 60_000L;
        ExecutionReceiptEntryProcessor validProc =
                ExecutionReceiptEntryProcessor.init(202L, "member-a", futureDeadline, 0L);
        Assertions.assertEquals(
                ExecutionReceiptEntryProcessor.InitResult.CREATED, validProc.process(primaryEntry));
        Assertions.assertNotNull(primaryEntry.getValue());

        EntryProcessor<Object, Object, Object> backupProc = validProc.getBackupProcessor();
        Assertions.assertNotNull(backupProc);
        SimpleMapEntry backupEntry = new SimpleMapEntry(key, null);
        Assertions.assertEquals(
                ExecutionReceiptEntryProcessor.InitResult.CREATED, backupProc.process(backupEntry));
        Assertions.assertNotNull(backupEntry.getValue());
        Assertions.assertEquals(
                202L, ((ExecutionReceiptRecord) backupEntry.getValue()).getExecutionId());
    }

    @Test
    public void testAcceptSampleNeverCreatesKeyAndEnforcesIdempotencyAndConflict() {
        ExecutionReceiptRecord.Key key =
                new ExecutionReceiptRecord.Key("run-1", new TaskGroupLocation(100L, 1, 2), 1);
        TerminalMetricsSummary summaryA = buildSummary("sample-1", "987", MetricsQuality.COMPLETE);
        TerminalMetricsSummary summaryTampered =
                buildSummary("sample-1", "999", MetricsQuality.COMPLETE);

        // Missing receipt key must never be created by sample acceptance.
        SimpleMapEntry missingEntry = new SimpleMapEntry(key, null);
        Object missingAck =
                ExecutionReceiptEntryProcessor.acceptSample(101L, summaryA).process(missingEntry);
        Assertions.assertEquals(TaskStatusAckResponse.SampleAck.STALE_EXECUTION, missingAck);
        Assertions.assertNull(missingEntry.getValue());

        // Pre-create receipt for executionId=101.
        SimpleMapEntry entry = new SimpleMapEntry(key, null);
        ExecutionReceiptEntryProcessor.init(101L, "member-a", 10_000L, 5_000L).process(entry);

        // Wrong executionId returns CONFLICT and preserves empty sample.
        Assertions.assertEquals(
                TaskStatusAckResponse.SampleAck.CONFLICT,
                ExecutionReceiptEntryProcessor.acceptSample(999L, summaryA).process(entry));
        Assertions.assertNull(((ExecutionReceiptRecord) entry.getValue()).getTerminalSummary());

        // First matching sample is ACCEPTED.
        Assertions.assertEquals(
                TaskStatusAckResponse.SampleAck.ACCEPTED,
                ExecutionReceiptEntryProcessor.acceptSample(101L, summaryA).process(entry));
        ExecutionReceiptRecord afterAccept = (ExecutionReceiptRecord) entry.getValue();
        Assertions.assertEquals("sample-1", afterAccept.getAcceptedSampleId());
        Assertions.assertEquals(
                summaryA.getContentFingerprint(), afterAccept.getAcceptedFingerprint());

        // Retrying with identical (sampleId, fingerprint) returns ALREADY_RECORDED.
        Assertions.assertEquals(
                TaskStatusAckResponse.SampleAck.ALREADY_RECORDED,
                ExecutionReceiptEntryProcessor.acceptSample(101L, summaryA).process(entry));

        // Same sampleId with altered fingerprint returns CONFLICT without overwriting.
        Assertions.assertEquals(
                TaskStatusAckResponse.SampleAck.CONFLICT,
                ExecutionReceiptEntryProcessor.acceptSample(101L, summaryTampered).process(entry));
        Assertions.assertEquals(
                summaryA.getContentFingerprint(),
                ((ExecutionReceiptRecord) entry.getValue()).getAcceptedFingerprint());
    }

    @Test
    public void testSealPrefersTerminalOverBackupAndRejectsPostSealSamples() {
        ExecutionReceiptRecord.Key key =
                new ExecutionReceiptRecord.Key("run-2", new TaskGroupLocation(200L, 1, 1), 1);
        TerminalMetricsSummary terminal = buildSummary("sample-t", "987", MetricsQuality.COMPLETE);
        TerminalMetricsSummary backup = buildSummary("sample-b", "900", MetricsQuality.BACKUP);

        // Case 1: terminal sample present -> selected over backup.
        SimpleMapEntry entryWithTerminal = new SimpleMapEntry(key, null);
        ExecutionReceiptEntryProcessor.init(101L, "m1", 10_000L, 1_000L).process(entryWithTerminal);
        ExecutionReceiptEntryProcessor.acceptSample(101L, terminal).process(entryWithTerminal);
        ExecutionReceiptRecord sealed1 =
                (ExecutionReceiptRecord)
                        ExecutionReceiptEntryProcessor.seal(101L, backup, 6_000L, "seal")
                                .process(entryWithTerminal);
        Assertions.assertEquals(ExecutionReceiptRecord.Phase.DECIDED, sealed1.getPhase());
        Assertions.assertEquals(MetricsQuality.COMPLETE, sealed1.getDecidedQuality());
        Assertions.assertEquals("sample-t", sealed1.getDecidedSummary().getSampleId());

        // Case 2: no terminal sample -> falls back to backup and refuses late new sample.
        SimpleMapEntry entryBackupOnly = new SimpleMapEntry(key, null);
        ExecutionReceiptEntryProcessor.init(102L, "m2", 10_000L, 1_000L).process(entryBackupOnly);
        ExecutionReceiptRecord sealed2 =
                (ExecutionReceiptRecord)
                        ExecutionReceiptEntryProcessor.seal(102L, backup, 6_000L, "backup_used")
                                .process(entryBackupOnly);
        Assertions.assertEquals(ExecutionReceiptRecord.Phase.DECIDED, sealed2.getPhase());
        Assertions.assertEquals(MetricsQuality.BACKUP, sealed2.getDecidedQuality());
        Assertions.assertEquals(
                TaskStatusAckResponse.SampleAck.STALE_EXECUTION,
                ExecutionReceiptEntryProcessor.acceptSample(102L, terminal)
                        .process(entryBackupOnly));

        // Case 3: neither terminal nor backup -> MISSING.
        SimpleMapEntry entryMissing = new SimpleMapEntry(key, null);
        ExecutionReceiptEntryProcessor.init(103L, "m3", 10_000L, 1_000L).process(entryMissing);
        ExecutionReceiptRecord sealed3 =
                (ExecutionReceiptRecord)
                        ExecutionReceiptEntryProcessor.seal(103L, null, 6_000L, "worker_lost")
                                .process(entryMissing);
        Assertions.assertEquals(MetricsQuality.MISSING, sealed3.getDecidedQuality());
        Assertions.assertNull(sealed3.getDecidedSummary());
    }

    @Test
    public void testConditionalCompactionAndPhysicalDeletionEnforcesGuards() {
        ExecutionReceiptRecord.Key key =
                new ExecutionReceiptRecord.Key("run-3", new TaskGroupLocation(300L, 1, 1), 1);
        SimpleMapEntry entry = new SimpleMapEntry(key, null);
        long deadline = 10_000L;
        long skew = 2_000L;
        ExecutionReceiptEntryProcessor.init(101L, "m1", deadline, 1_000L).process(entry);
        TerminalMetricsSummary terminal = buildSummary("sample-1", "987", MetricsQuality.COMPLETE);
        ExecutionReceiptEntryProcessor.acceptSample(101L, terminal).process(entry);

        // OPEN receipt cannot be compacted or deleted.
        Assertions.assertEquals(
                ExecutionReceiptEntryProcessor.DeleteResult.NOT_DECIDED,
                ExecutionReceiptEntryProcessor.delete(101L, 0L, false, 20_000L, skew)
                        .process(entry));

        ExecutionReceiptRecord decided =
                (ExecutionReceiptRecord)
                        ExecutionReceiptEntryProcessor.seal(101L, null, 5_000L, null)
                                .process(entry);

        // Version mismatch is rejected.
        Assertions.assertEquals(
                ExecutionReceiptEntryProcessor.DeleteResult.VERSION_MISMATCH,
                ExecutionReceiptEntryProcessor.delete(
                                101L, decided.getVersion() + 99, false, 20_000L, skew)
                        .process(entry));

        // Before D + clockSkewMargin, physical deletion is denied, while compaction succeeds.
        Assertions.assertEquals(
                ExecutionReceiptEntryProcessor.DeleteResult.DEADLINE_NOT_ELAPSED,
                ExecutionReceiptEntryProcessor.delete(
                                101L, decided.getVersion(), false, 11_999L, skew)
                        .process(entry));
        Assertions.assertEquals(
                ExecutionReceiptEntryProcessor.DeleteResult.COMPACTED,
                ExecutionReceiptEntryProcessor.delete(
                                101L, decided.getVersion(), true, 11_999L, skew)
                        .process(entry));
        ExecutionReceiptRecord compacted = (ExecutionReceiptRecord) entry.getValue();
        Assertions.assertEquals(ExecutionReceiptRecord.Phase.COMPACTED, compacted.getPhase());
        Assertions.assertNull(compacted.getTerminalSummary());
        Assertions.assertNull(compacted.getDecidedSummary());
        Assertions.assertEquals("sample-1", compacted.getAcceptedSampleId());

        // Retrying the exact same sample against compacted receipt still returns ALREADY_RECORDED.
        Assertions.assertEquals(
                TaskStatusAckResponse.SampleAck.ALREADY_RECORDED,
                ExecutionReceiptEntryProcessor.acceptSample(101L, terminal).process(entry));

        // Once safeNowMs >= D + clockSkewMargin, physical deletion removes the key.
        Assertions.assertEquals(
                ExecutionReceiptEntryProcessor.DeleteResult.DELETED,
                ExecutionReceiptEntryProcessor.delete(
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
