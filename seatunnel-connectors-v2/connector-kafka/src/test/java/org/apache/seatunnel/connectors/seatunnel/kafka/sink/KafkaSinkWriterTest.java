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

package org.apache.seatunnel.connectors.seatunnel.kafka.sink;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.serialization.DefaultSerializer;
import org.apache.seatunnel.api.sink.SeaTunnelSink;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.sink.multitablesink.MultiTableSink;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.CatalogTableUtil;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.connectors.seatunnel.kafka.state.KafkaSinkState;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedConstruction;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.when;

class KafkaSinkWriterTest {

    private static final String PREFIX = "shared-prefix-7";
    private static final String GENERATION = "gtest";
    private static final Pattern LEGACY_TRANSACTION_ID =
            Pattern.compile(Pattern.quote(PREFIX) + "-\\d+");

    @Test
    void shouldKeepParallelWritersIsolatedAcrossCheckpoints() {
        // SeaTunnel-13044: a shared configured prefix must not let parallel writers fence each
        // other.
        try (MockedConstruction<KafkaInternalProducer> producers =
                        mockProducers(new ArrayList<>());
                TestWriter first = writer(0, Collections.emptyList());
                TestWriter second = writer(1, Collections.emptyList())) {
            first.write(new SeaTunnelRow(new Object[] {"first"}));
            second.write(new SeaTunnelRow(new Object[] {"second"}));
            List<String> ids = new ArrayList<>();
            ids.add(first.prepareCommit().get().getTransactionId());
            ids.add(second.prepareCommit().get().getTransactionId());

            List<KafkaSinkState> firstState = first.snapshotState(1);
            List<KafkaSinkState> secondState = second.snapshotState(1);
            ids.add(first.prepareCommit().get().getTransactionId());
            ids.add(second.prepareCommit().get().getTransactionId());

            Assertions.assertEquals(
                    4,
                    new HashSet<>(ids).size(),
                    "Every writer/checkpoint needs its own transaction");
            Assertions.assertEquals(PREFIX, firstState.get(0).getTransactionIdPrefix());
            Assertions.assertEquals(PREFIX, secondState.get(0).getTransactionIdPrefix());
        }
    }

    @Test
    void shouldFenceLegacyTransactionsBeforeStartingWriterScopedTransactions() {
        List<String> initializedIds = new ArrayList<>();
        try (MockedConstruction<KafkaInternalProducer> producers = mockProducers(initializedIds);
                TestWriter writer = writer(2, legacyState())) {
            String currentId = writer.prepareCommit().get().getTransactionId();

            Assertions.assertEquals(
                    List.of(PREFIX + "-10", PREFIX + "-11"),
                    legacyIds(initializedIds),
                    "Legacy cleanup must fence the first ID opened after the restored checkpoint,"
                            + " continue until an unused ID, and leave the saved P-4 to the"
                            + " committer");
            Assertions.assertNotEquals(
                    PREFIX + "-10",
                    currentId,
                    "New transactions must leave the legacy shared namespace");
            Assertions.assertFalse(
                    initializedIds.stream()
                            .anyMatch(id -> id.startsWith(freshWriterPrefix(PREFIX, 1) + "-")),
                    "Restore must not fence another current writer");
        }
    }

    @Test
    void shouldIsolateWritersRestoredFromLegacyState() {
        try (MockedConstruction<KafkaInternalProducer> producers =
                        mockProducers(new ArrayList<>());
                TestWriter first = writer(0, legacyState());
                TestWriter second = writer(1, legacyState())) {
            Assertions.assertNotEquals(
                    first.prepareCommit().get().getTransactionId(),
                    second.prepareCommit().get().getTransactionId());
        }
    }

    @Test
    void shouldLetEveryRestoringWriterFenceTheSharedLegacyNamespace() {
        // The released job opened P-10 and P-11 after checkpoint 9; P-4 waits for the committer.
        Map<String, Integer> initializations = new HashMap<>();
        initializations.put(PREFIX + "-4", 1);
        initializations.put(PREFIX + "-10", 1);
        initializations.put(PREFIX + "-11", 1);
        List<String> initializedIds = new ArrayList<>();
        List<List<String>> probesByWriter = new ArrayList<>();

        try (MockedConstruction<KafkaInternalProducer> producers =
                mockBroker(initializations, initializedIds)) {
            for (int index = 0; index < 3; index++) {
                int firstInitialization = initializedIds.size();
                try (TestWriter writer = writer(index, 3, legacyState())) {
                    probesByWriter.add(
                            legacyIds(
                                    initializedIds.subList(
                                            firstInitialization, initializedIds.size())));
                }
            }
        }

        Assertions.assertEquals(
                List.of(
                        List.of(PREFIX + "-10", PREFIX + "-11", PREFIX + "-12"),
                        List.of(PREFIX + "-10", PREFIX + "-11", PREFIX + "-12", PREFIX + "-13"),
                        List.of(
                                PREFIX + "-10",
                                PREFIX + "-11",
                                PREFIX + "-12",
                                PREFIX + "-13",
                                PREFIX + "-14")),
                probesByWriter,
                "Every writer must fence the released job's open transactions; a sibling's"
                        + " probe can only extend another writer's scan by one ID");
        Assertions.assertEquals(
                1,
                initializations.get(PREFIX + "-4"),
                "Legacy cleanup must leave the checkpointed transaction to the committer");
    }

    @Test
    void shouldKeepLegacyPrefixWhenConfiguredPrefixWasOmitted() {
        try (MockedConstruction<KafkaInternalProducer> producers =
                mockProducers(new ArrayList<>())) {
            List<KafkaSinkState> migratedState;
            try (TestWriter migrated = writerWithoutConfiguredPrefix(2, 3, legacyState())) {
                migratedState = migrated.snapshotState(10);
                Assertions.assertEquals(PREFIX, migratedState.get(0).getTransactionIdPrefix());
                Assertions.assertEquals(
                        freshWriterPrefix(PREFIX, 2) + "-1",
                        migratedState.get(0).getTransactionId());
            }

            try (TestWriter restored = writerWithoutConfiguredPrefix(2, 3, migratedState)) {
                Assertions.assertEquals(
                        recoveredWriterPrefix(PREFIX, 2, 1, 2) + "-1",
                        restored.prepareCommit().orElseThrow().getTransactionId());
            }
        }
    }

    @Test
    void shouldFenceContiguouslyAssignedFlinkNamespacesAfterScaleDown() {
        List<String> initializedIds = new ArrayList<>();
        String firstWriterPrefix = freshWriterPrefix(PREFIX, 0);
        String secondWriterPrefix = freshWriterPrefix(PREFIX, 1);
        Set<String> unfinishedIds = Set.of(firstWriterPrefix + "-5", secondWriterPrefix + "-5");
        List<KafkaSinkState> states =
                List.of(
                        new KafkaSinkState(firstWriterPrefix + "-4", PREFIX, 4, new Properties()),
                        new KafkaSinkState(secondWriterPrefix + "-4", PREFIX, 4, new Properties()));
        try (MockedConstruction<KafkaInternalProducer> producers =
                        mockProducers(initializedIds, unfinishedIds);
                TestWriter writer = writer(0, 2, states)) {
            Assertions.assertTrue(
                    initializedIds.containsAll(unfinishedIds),
                    "A Flink 3-to-2 restore must fence both contiguously assigned namespaces");
            Assertions.assertEquals(
                    recoveredWriterPrefix(PREFIX, 0, 1, 0) + "-1",
                    writer.prepareCommit().get().getTransactionId());
        }
    }

    @Test
    void shouldRejectMalformedRestoredWriterNamespace() {
        List<KafkaSinkState> states =
                Collections.singletonList(
                        new KafkaSinkState(PREFIX + "-writer-4", PREFIX, 4, new Properties()));

        IllegalStateException exception =
                Assertions.assertThrows(IllegalStateException.class, () -> writer(0, 2, states));

        Assertions.assertTrue(
                exception
                        .getMessage()
                        .contains("Cannot determine the writer owner of Kafka transaction prefix"));
    }

    @Test
    void shouldRejectOverflowingNamespaceRevisionBeforeProducerInitialization() {
        List<KafkaSinkState> states =
                Collections.singletonList(
                        new KafkaSinkState(
                                PREFIX + "-gtestw0_r9223372036854775808w0-1",
                                PREFIX,
                                1,
                                new Properties()));

        try (MockedConstruction<KafkaInternalProducer> producers =
                mockProducers(new ArrayList<>(), Collections.emptySet())) {
            IllegalStateException exception =
                    Assertions.assertThrows(
                            IllegalStateException.class, () -> writer(0, 1, states));

            Assertions.assertTrue(
                    exception
                            .getMessage()
                            .contains("Cannot determine the writer revision of Kafka transaction"));
            Assertions.assertTrue(
                    producers.constructed().isEmpty(),
                    "Malformed state must fail before producer initialization");
        }
    }

    @Test
    void shouldFenceEveryAssignedWriterNamespaceAfterScaleDown() {
        List<String> initializedIds = new ArrayList<>();
        String firstWriterPrefix = freshWriterPrefix(PREFIX, 0);
        String thirdWriterPrefix = freshWriterPrefix(PREFIX, 2);
        Set<String> unfinishedIds = Set.of(firstWriterPrefix + "-5", thirdWriterPrefix + "-5");
        List<KafkaSinkState> states =
                List.of(
                        new KafkaSinkState(firstWriterPrefix + "-4", PREFIX, 4, new Properties()),
                        new KafkaSinkState(thirdWriterPrefix + "-4", PREFIX, 4, new Properties()));
        try (MockedConstruction<KafkaInternalProducer> producers =
                        mockProducers(initializedIds, unfinishedIds);
                TestWriter writer = writer(0, 2, states)) {
            Assertions.assertTrue(
                    initializedIds.containsAll(unfinishedIds),
                    "A 3-to-2 restore must fence both namespaces assigned to writer zero");
            Assertions.assertTrue(initializedIds.contains(firstWriterPrefix + "-6"));
            Assertions.assertTrue(initializedIds.contains(thirdWriterPrefix + "-6"));
            Assertions.assertEquals(
                    recoveredWriterPrefix(PREFIX, 0, 1, 0) + "-1",
                    writer.prepareCommit().get().getTransactionId());
        }
    }

    @Test
    void shouldRestoreMixedGeneratedPrefixesAfterScaleDown() {
        String firstPrefix = "SeaTunnel0001";
        String secondPrefix = "SeaTunnel0002";
        String firstWriterPrefix = freshWriterPrefix(firstPrefix, 0);
        String thirdWriterPrefix = freshWriterPrefix(secondPrefix, 2);
        List<String> initializedIds = new ArrayList<>();
        Set<String> unfinishedIds = Set.of(firstWriterPrefix + "-5", thirdWriterPrefix + "-5");
        List<KafkaSinkState> states =
                List.of(
                        new KafkaSinkState(
                                firstWriterPrefix + "-4", firstPrefix, 4, new Properties()),
                        new KafkaSinkState(
                                thirdWriterPrefix + "-4", secondPrefix, 4, new Properties()));

        try (MockedConstruction<KafkaInternalProducer> producers =
                        mockProducers(initializedIds, unfinishedIds);
                TestWriter writer = writerWithoutConfiguredPrefix(0, 2, states)) {
            Assertions.assertTrue(initializedIds.containsAll(unfinishedIds));
            Assertions.assertEquals(
                    recoveredWriterPrefix(firstPrefix, 0, 1, 0) + "-1",
                    writer.prepareCommit().get().getTransactionId());
            Assertions.assertEquals(
                    firstPrefix, writer.snapshotState(5).get(0).getTransactionIdPrefix());
        }
    }

    @Test
    void shouldAdvanceSameGenerationNamespaceBeforeScaleUp() {
        List<String> initializedIds = new ArrayList<>();
        String reassignedWriterPrefix = freshWriterPrefix(PREFIX, 2);
        String advancedWriterPrefix = recoveredWriterPrefix(PREFIX, 2, 1, 1);
        List<KafkaSinkState> adoptedState =
                Collections.singletonList(
                        new KafkaSinkState(
                                reassignedWriterPrefix + "-4", PREFIX, 4, new Properties()));

        try (MockedConstruction<KafkaInternalProducer> producers =
                        mockProducers(
                                initializedIds,
                                Collections.singleton(advancedWriterPrefix + "-1"));
                TestWriter adoptedWriter = writer(1, 2, adoptedState)) {
            String adoptedTransactionId =
                    adoptedWriter.prepareCommit().orElseThrow().getTransactionId();
            Assertions.assertTrue(
                    initializedIds.contains(advancedWriterPrefix + "-1"),
                    "A retry must fence its deterministic recovered namespace");
            Assertions.assertEquals(advancedWriterPrefix + "-1", adoptedTransactionId);
            initializedIds.clear();

            try (TestWriter freshWriter = writer(2, 3, Collections.emptyList())) {
                String freshTransactionId =
                        freshWriter.prepareCommit().orElseThrow().getTransactionId();

                Assertions.assertNotEquals(
                        transactionIdPrefix(adoptedTransactionId),
                        transactionIdPrefix(freshTransactionId),
                        "A stateless writer must not reuse a namespace adopted after scale-down");
                Assertions.assertFalse(
                        initializedIds.stream()
                                .anyMatch(id -> id.startsWith(advancedWriterPrefix + "-")),
                        "Fresh-writer cleanup must not fence the recovered live namespace");
            }
        }
    }

    @Test
    void shouldAdvanceNamespaceRevisionAcrossRecoveries() {
        List<String> initializedIds = new ArrayList<>();
        String reassignedWriterPrefix = freshWriterPrefix(PREFIX, 2);
        String firstRecoveredWriterPrefix = recoveredWriterPrefix(PREFIX, 2, 1, 1);
        String secondRecoveredWriterPrefix = recoveredWriterPrefix(PREFIX, 2, 2, 1);

        List<KafkaSinkState> originalState =
                Collections.singletonList(
                        new KafkaSinkState(
                                reassignedWriterPrefix + "-4", PREFIX, 4, new Properties()));
        List<KafkaSinkState> firstRecoveredState;
        try (MockedConstruction<KafkaInternalProducer> producers =
                        mockProducers(initializedIds, Collections.emptySet());
                TestWriter writer = writer(1, 2, originalState)) {
            Assertions.assertEquals(
                    firstRecoveredWriterPrefix + "-1",
                    writer.prepareCommit().orElseThrow().getTransactionId());
            firstRecoveredState = writer.snapshotState(5);
        }

        try (MockedConstruction<KafkaInternalProducer> producers =
                        mockProducers(initializedIds, Collections.emptySet());
                TestWriter retry = writer(1, 2, originalState)) {
            Assertions.assertEquals(
                    firstRecoveredWriterPrefix + "-1",
                    retry.prepareCommit().orElseThrow().getTransactionId(),
                    "A retry of the same recovery point must reuse its recovered namespace");
        }

        KafkaSinkState divergentCheckpointState =
                new KafkaSinkState(
                        firstRecoveredState.get(0).getTransactionId(), PREFIX, 1, new Properties());
        try (MockedConstruction<KafkaInternalProducer> producers =
                        mockProducers(initializedIds, Collections.emptySet());
                TestWriter writer =
                        writer(1, 3, Collections.singletonList(divergentCheckpointState))) {
            Assertions.assertEquals(
                    secondRecoveredWriterPrefix + "-1",
                    writer.prepareCommit().orElseThrow().getTransactionId(),
                    "Namespace revision must advance independently of local checkpoint counters");
        }
    }

    @Test
    void shouldKeepNamespacesDistinctWhenFlinkLocalCheckpointCountersRestart() {
        List<KafkaSinkState> states = new ArrayList<>();
        for (int index = 0; index < 3; index++) {
            states.add(
                    new KafkaSinkState(
                            freshWriterPrefix(PREFIX, index) + "-4", PREFIX, 4, new Properties()));
        }

        try (MockedConstruction<KafkaInternalProducer> producers =
                mockProducers(new ArrayList<>(), Collections.emptySet())) {
            for (int parallelism : new int[] {4, 3, 4, 3}) {
                List<KafkaSinkState> nextStates = new ArrayList<>();
                Set<String> activeNamespaces = new HashSet<>();
                int oldParallelism = states.size();
                int offset = 0;

                for (int index = 0; index < parallelism; index++) {
                    int assignedCount =
                            oldParallelism / parallelism
                                    + (index < oldParallelism % parallelism ? 1 : 0);
                    List<KafkaSinkState> assigned =
                            new ArrayList<>(states.subList(offset, offset + assignedCount));
                    offset += assignedCount;

                    // The common Flink adapter restarts an empty-state writer at checkpoint 1.
                    long nextLocalCheckpoint =
                            assigned.isEmpty() ? 1 : assigned.get(0).getCheckpointId() + 1;

                    try (TestWriter current = writer(index, parallelism, assigned)) {
                        String namespace =
                                transactionIdPrefix(
                                        current.prepareCommit().orElseThrow().getTransactionId());
                        Assertions.assertTrue(
                                activeNamespaces.add(namespace),
                                "Duplicate namespace at parallelism "
                                        + parallelism
                                        + ": "
                                        + namespace);
                        nextStates.addAll(current.snapshotState(nextLocalCheckpoint));
                    }
                }

                states = nextStates;
            }
        }
    }

    @Test
    void shouldNotFenceSiblingRecoveredNamespaceDuringCleanup() {
        String baseWriterPrefix = freshWriterPrefix(PREFIX, 3);
        String firstRevisionPrefix = recoveredWriterPrefix(PREFIX, 3, 1, 2);
        String siblingCurrentPrefix = recoveredWriterPrefix(PREFIX, 3, 2, 1);
        List<KafkaSinkState> siblingState =
                Collections.singletonList(
                        new KafkaSinkState(
                                firstRevisionPrefix + "-2", PREFIX, 3, new Properties()));
        List<KafkaSinkState> recreatedBaseState =
                Collections.singletonList(
                        new KafkaSinkState(baseWriterPrefix + "-1", PREFIX, 1, new Properties()));
        List<String> initializedIds = new ArrayList<>();

        try (MockedConstruction<KafkaInternalProducer> producers =
                        mockProducers(initializedIds, Collections.emptySet());
                TestWriter sibling = writer(1, 3, siblingState)) {
            Assertions.assertEquals(
                    siblingCurrentPrefix + "-1",
                    sibling.prepareCommit().orElseThrow().getTransactionId());
            long siblingInitializations =
                    initializedIds.stream()
                            .filter(id -> id.equals(siblingCurrentPrefix + "-1"))
                            .count();

            try (TestWriter current = writer(2, 3, recreatedBaseState)) {
                Assertions.assertEquals(
                        firstRevisionPrefix + "-1",
                        current.prepareCommit().orElseThrow().getTransactionId());
                Assertions.assertEquals(
                        siblingInitializations,
                        initializedIds.stream()
                                .filter(id -> id.equals(siblingCurrentPrefix + "-1"))
                                .count(),
                        "Cleanup must not initialize or fence a sibling's recovered namespace");
            }
        }
    }

    @Test
    void shouldKeepTransactionSequenceContiguousWhenCheckpointIdsJump() {
        try (MockedConstruction<KafkaInternalProducer> producers =
                        mockProducers(new ArrayList<>(), Collections.emptySet());
                TestWriter writer = writer(0, Collections.emptyList())) {
            List<KafkaSinkState> state = writer.snapshotState(9);

            Assertions.assertEquals(
                    freshWriterPrefix(PREFIX, 0) + "-1", state.get(0).getTransactionId());
            Assertions.assertEquals(
                    freshWriterPrefix(PREFIX, 0) + "-2",
                    writer.prepareCommit().get().getTransactionId());
        }
    }

    @Test
    void shouldNotWalkStatelessWriterTransactionHistory() {
        List<String> initializedIds = new ArrayList<>();
        String writerPrefix = freshWriterPrefix(PREFIX, 2);
        Set<String> historicalIds =
                Set.of(
                        writerPrefix + "-1",
                        writerPrefix + "-2",
                        writerPrefix + "-3",
                        writerPrefix + "-4");

        try (MockedConstruction<KafkaInternalProducer> producers =
                mockProducers(initializedIds, historicalIds)) {
            for (int attempt = 0; attempt < 3; attempt++) {
                try (TestWriter writer = writer(2, 3, Collections.emptyList())) {
                    Assertions.assertEquals(
                            writerPrefix + "-1",
                            writer.prepareCommit().orElseThrow().getTransactionId());
                }
            }
        }

        Assertions.assertEquals(
                List.of(writerPrefix + "-1", writerPrefix + "-1", writerPrefix + "-1"),
                initializedIds,
                "A fresh writer must fence sequence one without scanning or extending history");
    }

    @Test
    void shouldReuseGeneratedPrefixWhenStatelessWriterRetries() throws Exception {
        ReadonlyConfig config = config(false);
        SeaTunnelRowType rowType = rowType();
        CatalogTable catalogTable =
                CatalogTableUtil.getCatalogTable("test", "test", "test", "test", rowType);
        KafkaSink sink = new KafkaSink(config, catalogTable);
        SinkWriter.Context context = context(2, 3);
        when(context.getIndexOfSubtask()).thenReturn(99);
        String abandonedTransactionId;

        try (MockedConstruction<KafkaInternalProducer> producers =
                mockProducers(new ArrayList<>(), Collections.emptySet())) {
            KafkaSinkWriter firstAttempt = (KafkaSinkWriter) sink.createWriter(context);
            try {
                abandonedTransactionId =
                        firstAttempt.prepareCommit().orElseThrow().getTransactionId();
            } finally {
                firstAttempt.close();
            }
        }

        DefaultSerializer<KafkaSink> sinkSerializer = new DefaultSerializer<>();
        KafkaSink retrySink = sinkSerializer.deserialize(sinkSerializer.serialize(sink));
        when(context.getIndexOfSubtask()).thenReturn(100);
        List<String> initializedIds = new ArrayList<>();
        try (MockedConstruction<KafkaInternalProducer> producers =
                mockProducers(initializedIds, Collections.singleton(abandonedTransactionId))) {
            KafkaSinkWriter retry = (KafkaSinkWriter) retrySink.createWriter(context);
            try {
                Assertions.assertTrue(
                        initializedIds.contains(abandonedTransactionId),
                        "A retry must fence the abandoned generated-prefix transaction");
                Assertions.assertEquals(
                        abandonedTransactionId,
                        retry.prepareCommit().orElseThrow().getTransactionId());
            } finally {
                retry.close();
            }
        }
    }

    /**
     * A job plan stored by 3.1.0 has no transaction prefix or writer namespace for the sink. They
     * must be created when the plan is loaded, so that its sinks do not share transactional IDs,
     * and then travel with the sink, so that every task of the loaded plan uses the same ones.
     */
    @Test
    void shouldCreateWriterNamespacesForSinksStoredBy310() throws Exception {
        MultiTableSink stored =
                (MultiTableSink)
                        KafkaSinkCommitterTest.readFixture(
                                "/serialization/kafka-multi-table-sink-3.1.0.base64");
        DefaultSerializer<KafkaSink> sinkSerializer = new DefaultSerializer<>();
        List<String> ids = new ArrayList<>();
        for (SeaTunnelSink<?, ?, ?, ?> tableSink : stored.getSinks().values()) {
            KafkaSink sink = (KafkaSink) tableSink;
            String id = firstTransactionId(sink, 0);
            Assertions.assertTrue(id.matches("SeaTunnel\\d{4}-g[0-9a-z]+w0-1"), id);
            Assertions.assertEquals(
                    id,
                    firstTransactionId(
                            sinkSerializer.deserialize(sinkSerializer.serialize(sink)), 0));
            ids.add(id);
        }
        Assertions.assertEquals(2, ids.size());
        Assertions.assertNotEquals(ids.get(0), ids.get(1));
    }

    @Test
    void shouldKeepTheConfiguredPrefixOfAStoredSinkWithoutWriterNamespace() throws Exception {
        KafkaSink sink =
                new KafkaSink(
                        config(true),
                        CatalogTableUtil.getCatalogTable(
                                "test", "test", "test", "test", rowType()));
        for (String name : new String[] {"transactionPrefix", "writerNamespaceGeneration"}) {
            Field field = KafkaSink.class.getDeclaredField(name);
            field.setAccessible(true);
            field.set(sink, null);
        }
        DefaultSerializer<KafkaSink> sinkSerializer = new DefaultSerializer<>();

        KafkaSink loaded = sinkSerializer.deserialize(sinkSerializer.serialize(sink));

        String id = firstTransactionId(loaded, 1);
        Assertions.assertTrue(id.matches(Pattern.quote(PREFIX) + "-g[0-9a-z]+w1-1"), id);
    }

    private static String firstTransactionId(KafkaSink sink, int index) throws Exception {
        try (MockedConstruction<KafkaInternalProducer> producers =
                mockProducers(new ArrayList<>(), Collections.emptySet())) {
            KafkaSinkWriter writer = (KafkaSinkWriter) sink.createWriter(context(index, index + 1));
            try {
                return writer.prepareCommit().orElseThrow().getTransactionId();
            } finally {
                writer.close();
            }
        }
    }

    @Test
    void shouldFenceAllUnfinishedTransactionsBeforeAdvancingNamespace() {
        List<String> initializedIds = new ArrayList<>();
        String writerPrefix = freshWriterPrefix(PREFIX, 2);
        Set<String> unfinishedIds = Set.of(writerPrefix + "-5", writerPrefix + "-6");
        List<KafkaSinkState> state =
                Collections.singletonList(
                        new KafkaSinkState(writerPrefix + "-4", PREFIX, 4, new Properties()));
        try (MockedConstruction<KafkaInternalProducer> producers =
                        mockProducers(initializedIds, unfinishedIds);
                TestWriter writer = writer(2, state)) {
            Assertions.assertTrue(
                    initializedIds.containsAll(unfinishedIds),
                    "Recovery must fence every unfinished transaction in the writer namespace");
            Assertions.assertTrue(
                    initializedIds.contains(writerPrefix + "-7"),
                    "Recovery must probe the next unused transaction before it stops");
            Assertions.assertEquals(
                    recoveredWriterPrefix(PREFIX, 2, 1, 2) + "-1",
                    writer.prepareCommit().get().getTransactionId());
        }
    }

    @Test
    void shouldAdvanceTheWriterNamespaceAfterRestore() {
        try (MockedConstruction<KafkaInternalProducer> producers =
                mockProducers(new ArrayList<>())) {
            List<KafkaSinkState> state;
            try (TestWriter original = writer(2, Collections.emptyList())) {
                state = original.snapshotState(3);
            }

            try (TestWriter restored = writer(2, state)) {
                Assertions.assertEquals(
                        recoveredWriterPrefix(PREFIX, 2, 1, 2) + "-1",
                        restored.prepareCommit().get().getTransactionId(),
                        "Restore must advance the namespace revision before opening new work");
                Assertions.assertEquals(
                        PREFIX, restored.snapshotState(4).get(0).getTransactionIdPrefix());
            }
        }
    }

    /**
     * Released state after the checkpoint IDs jumped: the writer saved its open transaction P-4
     * with checkpoint 9 and had then opened P-10.
     */
    private static List<KafkaSinkState> legacyState() {
        return Collections.singletonList(
                new KafkaSinkState(PREFIX + "-4", PREFIX, 9, new Properties()));
    }

    private static List<String> legacyIds(List<String> transactionIds) {
        return transactionIds.stream()
                .filter(id -> LEGACY_TRANSACTION_ID.matcher(id).matches())
                .collect(Collectors.toList());
    }

    private static TestWriter writer(int index, List<KafkaSinkState> state) {
        return writer(index, Math.max(index + 1, 1), state);
    }

    private static TestWriter writer(int index, int parallelism, List<KafkaSinkState> state) {
        return writer(index, parallelism, state, true);
    }

    private static TestWriter writerWithoutConfiguredPrefix(
            int index, int parallelism, List<KafkaSinkState> state) {
        return writer(index, parallelism, state, false);
    }

    private static TestWriter writer(
            int index,
            int parallelism,
            List<KafkaSinkState> state,
            boolean configureTransactionPrefix) {
        SinkWriter.Context context = context(index, parallelism);
        ReadonlyConfig config = config(configureTransactionPrefix);
        return new TestWriter(
                context,
                rowType(),
                config,
                state,
                configureTransactionPrefix ? PREFIX : "SeaTunnel9999",
                GENERATION);
    }

    private static SinkWriter.Context context(int index, int parallelism) {
        SinkWriter.Context context = mock(SinkWriter.Context.class);
        when(context.getIndexOfSubtask()).thenReturn(index);
        when(context.getStableSubtaskIndex()).thenReturn(index);
        when(context.getNumberOfParallelSubtasks()).thenReturn(parallelism);
        return context;
    }

    private static ReadonlyConfig config(boolean configureTransactionPrefix) {
        Map<String, Object> configValues = new HashMap<>();
        configValues.put("bootstrap.servers", "unused:9092");
        configValues.put("topic", "test");
        configValues.put("format", "text");
        configValues.put("semantics", "EXACTLY_ONCE");
        if (configureTransactionPrefix) {
            configValues.put("transaction_prefix", PREFIX);
        }
        return ReadonlyConfig.fromMap(configValues);
    }

    private static SeaTunnelRowType rowType() {
        return new SeaTunnelRowType(
                new String[] {"value"}, new SeaTunnelDataType[] {BasicType.STRING_TYPE});
    }

    private static String freshWriterPrefix(String transactionPrefix, int writerIndex) {
        return transactionPrefix + "-" + GENERATION + "w" + writerIndex;
    }

    private static String recoveredWriterPrefix(
            String transactionPrefix, int originWriterIndex, long revision, int writerIndex) {
        return freshWriterPrefix(transactionPrefix, originWriterIndex)
                + "_r"
                + revision
                + "w"
                + writerIndex;
    }

    private static String transactionIdPrefix(String transactionId) {
        return transactionId.substring(0, transactionId.lastIndexOf('-'));
    }

    /** Adapt the writer's close lifecycle to try-with-resources without changing its SPI. */
    private static final class TestWriter extends KafkaSinkWriter implements AutoCloseable {
        private TestWriter(
                SinkWriter.Context context,
                SeaTunnelRowType rowType,
                ReadonlyConfig config,
                List<KafkaSinkState> state,
                String transactionPrefix,
                String writerNamespaceGeneration) {
            super(context, rowType, config, state, transactionPrefix, writerNamespaceGeneration);
        }
    }

    /** Replace only the external Kafka client; execute the real writer and transaction sender. */
    private static MockedConstruction<KafkaInternalProducer> mockProducers(
            List<String> initializedIds) {
        return mockProducers(initializedIds, Collections.singleton(PREFIX + "-10"));
    }

    private static MockedConstruction<KafkaInternalProducer> mockProducers(
            List<String> initializedIds, Set<String> unfinishedIds) {
        return mockConstruction(
                KafkaInternalProducer.class,
                (producer, context) -> {
                    String transactionId = (String) context.arguments().get(1);
                    doAnswer(
                                    invocation -> {
                                        initializedIds.add(transactionId);
                                        return null;
                                    })
                            .when(producer)
                            .initTransactions();
                    when(producer.getEpoch())
                            .thenReturn(
                                    unfinishedIds.contains(transactionId) ? (short) 1 : (short) 0);
                    when(producer.isTxnStarted()).thenReturn(true);
                });
    }

    /**
     * Shares one broker across all writers: like Kafka, initializing a transactional ID returns
     * epoch zero only the first time that ID is ever initialized.
     */
    private static MockedConstruction<KafkaInternalProducer> mockBroker(
            Map<String, Integer> initializations, List<String> initializedIds) {
        return mockConstruction(
                KafkaInternalProducer.class,
                (producer, context) -> {
                    String transactionId = (String) context.arguments().get(1);
                    short[] epoch = new short[1];
                    doAnswer(
                                    invocation -> {
                                        initializedIds.add(transactionId);
                                        epoch[0] =
                                                (short)
                                                        (initializations.merge(
                                                                        transactionId,
                                                                        1,
                                                                        Integer::sum)
                                                                - 1);
                                        return null;
                                    })
                            .when(producer)
                            .initTransactions();
                    when(producer.getEpoch()).thenAnswer(invocation -> epoch[0]);
                    when(producer.isTxnStarted()).thenReturn(true);
                });
    }
}
