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

package org.apache.seatunnel.translation.flink.sink;

import org.apache.seatunnel.api.serialization.Serializer;
import org.apache.seatunnel.api.sink.SeaTunnelSink;
import org.apache.seatunnel.api.sink.SinkAggregatedCommitter;
import org.apache.seatunnel.api.sink.SinkCommitter;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.sink.SupportSchemaEvolutionSink;
import org.apache.seatunnel.api.sink.SupportSchemaEvolutionSinkWriter;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.schema.SchemaChangeType;
import org.apache.seatunnel.api.table.schema.event.AlterTableAddColumnEvent;
import org.apache.seatunnel.api.table.schema.event.SchemaChangeEvent;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import java.util.stream.LongStream;

/**
 * Mini-cluster end-to-end coverage for the Flink 2.3 translation sink.
 *
 * <p>Runs real Flink 2.3 jobs on the local mini cluster (bounded source, checkpointing and restarts
 * enabled) to protect the runtime contracts that mocked unit tests cannot reach:
 *
 * <ul>
 *   <li>commit retry preservation: {@link FlinkCommitter} must map SeaTunnel's retry list to {@code
 *       CommitRequest#retryLater()} so retriable committables are retried instead of being
 *       discarded by {@code signalFailedWithKnownReason};
 *   <li>writer restore: a failing writer is recovered from the last checkpoint through {@code
 *       FlinkSink#restoreWriter} and the restored job still commits each record exactly once;
 *   <li>duplicate-free durable commits: a replayed transaction is de-duplicated, while a different
 *       transaction replaying an already committed row fails the job, on both the simple and the
 *       aggregated committer path;
 *   <li>schema change transitions: a schema change event delivered through the row options is
 *       applied by the writer while data rows keep flowing and are all committed.
 * </ul>
 */
class FlinkSinkMiniClusterTest {

    // ===== shared recorders; tests run sequentially in one JVM =====
    private static final Map<Long, Integer> DURABLE_COMMIT_COUNTS = new ConcurrentHashMap<>();
    private static final Set<String> RETRIED_BATCHES = ConcurrentHashMap.newKeySet();
    private static final List<String> APPLIED_SCHEMA_CHANGES =
            Collections.synchronizedList(new ArrayList<>());
    private static final AtomicInteger COMMIT_ATTEMPTS = new AtomicInteger();
    private static final AtomicLong BATCH_SEQUENCE = new AtomicLong();
    private static final Set<String> COMMITTED_TRANSACTION_IDS = ConcurrentHashMap.newKeySet();
    private static final Set<String> REPLAYED_TRANSACTIONS = ConcurrentHashMap.newKeySet();
    private static volatile boolean AGGREGATED_COMBINE_INVOKED;

    private static volatile boolean RESTORE_INVOKED;
    private static volatile List<Long> RESTORED_STATE;
    private static volatile String RETRY_ONCE_BATCH;
    private static volatile String AMBIGUOUS_COMMIT_BATCH;
    private static volatile long FAIL_AT_ROW = -1L;

    @BeforeEach
    void resetSharedState() {
        DURABLE_COMMIT_COUNTS.clear();
        RETRIED_BATCHES.clear();
        APPLIED_SCHEMA_CHANGES.clear();
        COMMIT_ATTEMPTS.set(0);
        BATCH_SEQUENCE.set(0);
        COMMITTED_TRANSACTION_IDS.clear();
        REPLAYED_TRANSACTIONS.clear();
        AGGREGATED_COMBINE_INVOKED = false;
        RESTORE_INVOKED = false;
        RESTORED_STATE = null;
        RETRY_ONCE_BATCH = null;
        AMBIGUOUS_COMMIT_BATCH = null;
        FAIL_AT_ROW = -1L;
    }

    // ===== Scenario 1: a retriable commit response must be retried, not dropped =====
    @Test
    void testRetryableCommitIsRetriedAndAllDataIsCommitted() throws Exception {
        RETRY_ONCE_BATCH = "batch-0";
        runBoundedJob(500, -1L);

        assertDurableCommitsAreDuplicateFree(expectedIds(500));
        Assertions.assertTrue(
                COMMIT_ATTEMPTS.get() >= 2, "the retriable batch must have been retried");
        Assertions.assertFalse(RETRIED_BATCHES.isEmpty());
    }

    // ===== Scenario 2: a failing writer is restored from the last checkpoint =====
    @Test
    void testWriterRestoreAfterFailureKeepsExactlyOnceCommits() throws Exception {
        FAIL_AT_ROW = 300L;
        runBoundedJob(500, -1L);

        Assertions.assertTrue(RESTORE_INVOKED, "the job must have restored the writer");
        Assertions.assertNotNull(RESTORED_STATE);
        Assertions.assertFalse(RESTORED_STATE.isEmpty());
        assertDurableCommitsAreDuplicateFree(expectedIds(500));
    }

    // ===== Scenario 3: schema changes are applied while data keeps flowing =====
    @Test
    void testSchemaChangeAppliedAndDataStillCommitted() throws Exception {
        runBoundedJob(500, 250L);

        Assertions.assertEquals(
                1, APPLIED_SCHEMA_CHANGES.size(), "exactly one schema change must be applied");
        Assertions.assertTrue(
                APPLIED_SCHEMA_CHANGES.get(0).contains("mini_cluster_added_col"),
                "the applied event must be the added column event");
        assertDurableCommitsAreDuplicateFree(expectedIds(500));
    }

    // ===== Scenario 4: the aggregated committer path commits duplicate-free too =====
    @Test
    void testAggregatedCommitterRestoresAndCommitsDuplicateFree() throws Exception {
        FAIL_AT_ROW = 300L;
        runBoundedJob(500, -1L, new MiniClusterAggregatedSink());

        Assertions.assertTrue(
                AGGREGATED_COMBINE_INVOKED, "the aggregated committer path must be used");
        Assertions.assertTrue(RESTORE_INVOKED, "the job must have restored the writer");
        assertDurableCommitsAreDuplicateFree(expectedIds(500));
    }

    // ===== Scenario 5: an ambiguous commit is replayed and de-duplicated =====
    @Test
    void testAmbiguousCommitReplayIsDeduplicated() throws Exception {
        AMBIGUOUS_COMMIT_BATCH = "batch-0";
        runBoundedJob(500, -1L);

        assertDurableCommitsAreDuplicateFree(expectedIds(500));
        Assertions.assertTrue(
                COMMIT_ATTEMPTS.get() >= 2, "the ambiguous batch must have been replayed");
        Assertions.assertTrue(
                REPLAYED_TRANSACTIONS.contains(AMBIGUOUS_COMMIT_BATCH),
                "the replayed transaction must be de-duplicated instead of re-committed");
    }

    // ===== Scenario 6: aggregated duplicate input is detected at the guard =====
    @Test
    void testAggregatedCombineDetectsDuplicateRowsAcrossTransactions() throws Exception {
        TestAggregatedCommitter committer = new TestAggregatedCommitter();

        // the same transaction replayed through combine is still de-duplicated
        String replayed = committer.combine(Collections.singletonList("batch-3:1,2,3"));
        persistDurably(replayed.substring(0, replayed.indexOf(':')), idsPartOf(replayed));
        persistDurably(replayed.substring(0, replayed.indexOf(':')), idsPartOf(replayed));
        Assertions.assertTrue(
                REPLAYED_TRANSACTIONS.contains("agg[batch-3]"),
                "the replayed aggregated transaction must be de-duplicated");

        // two different transactions carrying the same row keep their multiplicity
        // through combine and fail the job at the durable-write guard
        String duplicated = committer.combine(Arrays.asList("batch-4:4,5", "batch-5:5,6"));
        Assertions.assertEquals("agg[batch-4|batch-5]:4,5,5,6", duplicated);
        Assertions.assertThrows(
                IOException.class,
                () ->
                        persistDurably(
                                duplicated.substring(0, duplicated.indexOf(':')),
                                idsPartOf(duplicated)));
    }

    private static Set<Long> expectedIds(int count) {
        return LongStream.range(0, count).boxed().collect(Collectors.toSet());
    }

    /**
     * Asserts that every expected record is durably committed exactly once. A duplicate durable
     * write would already have failed the job through {@link #persistDurably(String[])}, so the
     * per-ID counts make the guarantee explicit and guard against silent accounting changes.
     */
    private static void assertDurableCommitsAreDuplicateFree(Set<Long> expected) {
        Assertions.assertEquals(expected, DURABLE_COMMIT_COUNTS.keySet(), "durable commit set");
        DURABLE_COMMIT_COUNTS.forEach(
                (id, count) ->
                        Assertions.assertEquals(
                                1, count.intValue(), "duplicate durable commit for id " + id));
    }

    /**
     * Persists the rows of one transaction with a transaction-aware duplicate guard, modelling the
     * connector idempotency contract:
     *
     * <ul>
     *   <li>the same transaction replayed after a checkpoint-based restart is an allowed retry: it
     *       is de-duplicated and recorded in {@code REPLAYED_TRANSACTIONS};
     *   <li>a different transaction that replays a row another transaction already durably
     *       committed is duplicate durable output and fails the job instead of being silently
     *       absorbed.
     * </ul>
     */
    private static void persistDurably(String transactionId, String[] ids) throws IOException {
        if (COMMITTED_TRANSACTION_IDS.contains(transactionId)) {
            REPLAYED_TRANSACTIONS.add(transactionId);
            return;
        }
        for (String id : ids) {
            long value = Long.parseLong(id.trim());
            if (DURABLE_COMMIT_COUNTS.containsKey(value)) {
                throw new IOException(
                        "transaction "
                                + transactionId
                                + " replays durable row "
                                + value
                                + " committed by another transaction");
            }
        }
        for (String id : ids) {
            if (DURABLE_COMMIT_COUNTS.putIfAbsent(Long.parseLong(id.trim()), 1) != null) {
                throw new IOException("duplicate durable commit for id " + id);
            }
        }
        COMMITTED_TRANSACTION_IDS.add(transactionId);
    }

    private static String[] idsPartOf(String committable) {
        return committable.substring(committable.indexOf(':') + 1).split(",");
    }

    /**
     * Runs a bounded Flink 2.3 job on the local mini cluster. Rows in [0, count) are written as
     * data rows; when {@code schemaChangeAt} >= 0, that row is replaced by a schema change event
     * delivered through the row options.
     */
    private void runBoundedJob(int count, long schemaChangeAt) throws Exception {
        runBoundedJob(count, schemaChangeAt, new MiniClusterSink());
    }

    private void runBoundedJob(
            int count,
            long schemaChangeAt,
            SeaTunnelSink<SeaTunnelRow, List<Long>, String, ?> seaTunnelSink)
            throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        env.enableCheckpointing(100);
        Configuration restartConf = new Configuration();
        restartConf.setString("restart-strategy", "fixed-delay");
        restartConf.setString("restart-strategy.fixed-delay.attempts", "5");
        restartConf.setString("restart-strategy.fixed-delay.delay", "0 ms");
        env.configure(restartConf);

        DataStream<SeaTunnelRow> stream =
                env.fromSequence(0, count - 1)
                        .map(
                                i -> {
                                    try {
                                        Thread.sleep(2L);
                                    } catch (InterruptedException e) {
                                        Thread.currentThread().interrupt();
                                    }
                                    return new SeaTunnelRow(new Object[] {i});
                                })
                        .returns(SeaTunnelRow.class);

        if (schemaChangeAt >= 0) {
            // inject the schema change event as an extra record so no data row is replaced
            stream = stream.union(env.fromElements(createSchemaChangeRow()));
        }

        stream.sinkTo(
                new FlinkSink<String, List<Long>, Void>(
                        seaTunnelSink, Collections.singletonList(testCatalogTable()), 1));
        env.execute("flink-2.3-translation-mini-cluster-it");
    }

    private static SeaTunnelRow createSchemaChangeRow() {
        AlterTableAddColumnEvent event =
                AlterTableAddColumnEvent.add(
                        TableIdentifier.of(
                                "mini_cluster_catalog", "default_db", "mini_cluster_test"),
                        PhysicalColumn.of(
                                "mini_cluster_added_col",
                                BasicType.STRING_TYPE,
                                64L,
                                true,
                                null,
                                null));
        SeaTunnelRow schemaEvent = new SeaTunnelRow(0);
        Map<String, Object> options = new LinkedHashMap<>();
        options.put("schema_change_event", event);
        options.put("schema_subtask_id", 0L);
        schemaEvent.setOptions(options);
        return schemaEvent;
    }

    private static CatalogTable testCatalogTable() {
        return CatalogTable.of(
                TableIdentifier.of("mini_cluster_catalog", "default_db", "mini_cluster_test"),
                TableSchema.builder()
                        .column(PhysicalColumn.of("id", BasicType.LONG_TYPE, 0L, true, null, null))
                        .build(),
                new HashMap<>(),
                Collections.emptyList(),
                null);
    }

    // ===== test sink stack =====

    /** In-memory sink with a writer, committer, state and schema evolution support. */
    private static class MiniClusterSink
            implements SeaTunnelSink<SeaTunnelRow, List<Long>, String, Void>,
                    SupportSchemaEvolutionSink {

        private static final long serialVersionUID = 1L;

        @Override
        public String getPluginName() {
            return "MiniClusterSink";
        }

        @Override
        public SinkWriter<SeaTunnelRow, String, List<Long>> createWriter(
                org.apache.seatunnel.api.sink.SinkWriter.Context context) {
            return new TestWriter();
        }

        @Override
        public SinkWriter<SeaTunnelRow, String, List<Long>> restoreWriter(
                org.apache.seatunnel.api.sink.SinkWriter.Context context, List<List<Long>> states) {
            RESTORE_INVOKED = true;
            List<Long> merged = new ArrayList<>();
            states.forEach(merged::addAll);
            RESTORED_STATE = Collections.unmodifiableList(new ArrayList<>(merged));
            return new TestWriter(merged);
        }

        @Override
        public Optional<Serializer<List<Long>>> getWriterStateSerializer() {
            return Optional.of(new LongListSerializer());
        }

        @Override
        public Optional<SinkCommitter<String>> createCommitter() {
            return Optional.of(new TestCommitter());
        }

        @Override
        public Optional<Serializer<String>> getCommitInfoSerializer() {
            return Optional.of(new StringSerializer());
        }

        @Override
        public List<SchemaChangeType> supports() {
            return Collections.singletonList(SchemaChangeType.ADD_COLUMN);
        }
    }

    /**
     * Writer that records ids, can fail once at a configured row and emits batched committables.
     */
    private static class TestWriter
            implements SinkWriter<SeaTunnelRow, String, List<Long>>,
                    SupportSchemaEvolutionSinkWriter {

        private final List<Long> writtenIds;
        private final List<Long> pendingIds = Collections.synchronizedList(new ArrayList<>());

        TestWriter() {
            this(new ArrayList<>());
        }

        TestWriter(List<Long> restoredIds) {
            this.writtenIds = restoredIds;
        }

        @Override
        public void write(SeaTunnelRow element) throws IOException {
            long id = (Long) element.getField(0);
            if (id == FAIL_AT_ROW) {
                // one-shot failure to trigger a checkpoint-based restart
                FAIL_AT_ROW = -1L;
                throw new IOException("injected writer failure at row " + id);
            }
            writtenIds.add(id);
            pendingIds.add(id);
        }

        @Override
        public void applySchemaChange(SchemaChangeEvent event) {
            APPLIED_SCHEMA_CHANGES.add(event.toString());
        }

        @Override
        public Optional<String> prepareCommit() {
            synchronized (pendingIds) {
                if (pendingIds.isEmpty()) {
                    return Optional.empty();
                }
                String committable =
                        "batch-" + BATCH_SEQUENCE.getAndIncrement() + ":" + joinIds(pendingIds);
                pendingIds.clear();
                return Optional.of(committable);
            }
        }

        @Override
        public List<List<Long>> snapshotState(long checkpointId) {
            return Collections.singletonList(new ArrayList<>(writtenIds));
        }

        @Override
        public void abortPrepare() {}

        @Override
        public void close() {}

        private static String joinIds(List<Long> ids) {
            StringBuilder sb = new StringBuilder();
            for (Long id : ids) {
                if (sb.length() > 0) {
                    sb.append(',');
                }
                sb.append(id);
            }
            return sb.toString();
        }
    }

    /** Committer that commits ids and returns a configured batch as retriable exactly once. */
    private static class TestCommitter implements SinkCommitter<String> {

        @Override
        public List<String> commit(List<String> commitInfos) throws IOException {
            COMMIT_ATTEMPTS.incrementAndGet();
            List<String> retry = new ArrayList<>();
            for (String committable : commitInfos) {
                int separator = committable.indexOf(':');
                String batchLabel = committable.substring(0, separator);
                String[] ids = committable.substring(separator + 1).split(",");
                if (batchLabel.equals(RETRY_ONCE_BATCH) && RETRIED_BATCHES.add(batchLabel)) {
                    // SeaTunnel contract: return the committable for retry on the next attempt
                    retry.add(committable);
                    continue;
                }
                if (batchLabel.equals(AMBIGUOUS_COMMIT_BATCH) && RETRIED_BATCHES.add(batchLabel)) {
                    // Ambiguous commit: the rows are durably written, but the response is
                    // retriable, so Flink replays the same transaction, which the sink must
                    // de-duplicate instead of writing twice.
                    persistDurably(batchLabel, ids);
                    retry.add(committable);
                    continue;
                }
                persistDurably(batchLabel, ids);
            }
            return retry;
        }

        @Override
        public void abort(List<String> commitInfos) {}
    }

    /** In-memory sink whose commits run through the aggregated committer path. */
    private static class MiniClusterAggregatedSink
            implements SeaTunnelSink<SeaTunnelRow, List<Long>, String, String> {

        private static final long serialVersionUID = 1L;

        @Override
        public String getPluginName() {
            return "MiniClusterAggregatedSink";
        }

        @Override
        public SinkWriter<SeaTunnelRow, String, List<Long>> createWriter(
                org.apache.seatunnel.api.sink.SinkWriter.Context context) {
            return new TestWriter();
        }

        @Override
        public SinkWriter<SeaTunnelRow, String, List<Long>> restoreWriter(
                org.apache.seatunnel.api.sink.SinkWriter.Context context, List<List<Long>> states) {
            RESTORE_INVOKED = true;
            List<Long> merged = new ArrayList<>();
            states.forEach(merged::addAll);
            RESTORED_STATE = Collections.unmodifiableList(new ArrayList<>(merged));
            return new TestWriter(merged);
        }

        @Override
        public Optional<Serializer<List<Long>>> getWriterStateSerializer() {
            return Optional.of(new LongListSerializer());
        }

        @Override
        public Optional<SinkCommitter<String>> createCommitter() {
            // empty on purpose: FlinkSink falls back to the aggregated committer path
            return Optional.empty();
        }

        @Override
        public Optional<Serializer<String>> getCommitInfoSerializer() {
            return Optional.of(new StringSerializer());
        }

        @Override
        public Optional<SinkAggregatedCommitter<String, String>> createAggregatedCommitter() {
            return Optional.of(new TestAggregatedCommitter());
        }

        @Override
        public Optional<Serializer<String>> getAggregatedCommitInfoSerializer() {
            return Optional.of(new StringSerializer());
        }
    }

    /** Aggregated committer that combines batches and persists ids exactly once. */
    private static class TestAggregatedCommitter
            implements SinkAggregatedCommitter<String, String> {

        @Override
        public List<String> commit(List<String> aggregatedCommitInfo) throws IOException {
            for (String aggregated : aggregatedCommitInfo) {
                persistDurably(
                        aggregated.substring(0, aggregated.indexOf(':')), idsPartOf(aggregated));
            }
            return Collections.emptyList();
        }

        /**
         * Combines the committables of one checkpoint into a single aggregated commit. The combined
         * label keeps the source batch labels, so a replayed checkpoint combines to the same
         * transaction identity, while a different checkpoint combines to a different one. Row
         * multiplicity is preserved so the durable-write guard can still reject a row repeated by a
         * different input transaction.
         */
        @Override
        public String combine(List<String> commitInfos) {
            AGGREGATED_COMBINE_INVOKED = true;
            Map<String, List<String>> idsByLabel = new TreeMap<>();
            for (String committable : commitInfos) {
                String label = committable.substring(0, committable.indexOf(':'));
                List<String> ids = idsByLabel.computeIfAbsent(label, k -> new ArrayList<>());
                for (String id : idsPartOf(committable)) {
                    ids.add(id.trim());
                }
            }
            StringBuilder sb = new StringBuilder("agg[");
            boolean first = true;
            for (Map.Entry<String, List<String>> entry : idsByLabel.entrySet()) {
                if (!first) {
                    sb.append('|');
                }
                sb.append(entry.getKey());
                first = false;
            }
            sb.append("]:");
            first = true;
            for (List<String> ids : idsByLabel.values()) {
                for (String id : ids) {
                    if (!first) {
                        sb.append(',');
                    }
                    sb.append(id);
                    first = false;
                }
            }
            return sb.toString();
        }

        @Override
        public void abort(List<String> aggregatedCommitInfo) throws Exception {}

        @Override
        public void close() {}
    }

    // ===== simple serializers =====

    private static class StringSerializer implements Serializer<String>, Serializable {

        private static final long serialVersionUID = 1L;

        @Override
        public byte[] serialize(String obj) {
            return obj.getBytes(StandardCharsets.UTF_8);
        }

        @Override
        public String deserialize(byte[] bytes) {
            return new String(bytes, StandardCharsets.UTF_8);
        }
    }

    private static class LongListSerializer implements Serializer<List<Long>>, Serializable {

        private static final long serialVersionUID = 1L;

        @Override
        public byte[] serialize(List<Long> obj) {
            ByteArrayOutputStream bos = new ByteArrayOutputStream();
            try (DataOutputStream out = new DataOutputStream(bos)) {
                out.writeInt(obj.size());
                for (Long value : obj) {
                    out.writeLong(value);
                }
            } catch (IOException e) {
                throw new IllegalStateException("failed to serialize writer state", e);
            }
            return bos.toByteArray();
        }

        @Override
        public List<Long> deserialize(byte[] bytes) {
            try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(bytes))) {
                int size = in.readInt();
                List<Long> result = new ArrayList<>(size);
                for (int i = 0; i < size; i++) {
                    result.add(in.readLong());
                }
                return result;
            } catch (IOException e) {
                throw new IllegalStateException("failed to deserialize writer state", e);
            }
        }
    }
}
