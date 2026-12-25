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

package org.apache.seatunnel.connectors.seatunnel.tablestore.source;

import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.event.EventListener;
import org.apache.seatunnel.api.serialization.DefaultSerializer;
import org.apache.seatunnel.api.source.SourceEvent;
import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.connectors.seatunnel.tablestore.config.TableStoreConfig;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TableStoreSourceSplitEnumeratorTest {

    // Serialized at 1f151817 before completion markers were added. Only customers is pending.
    private static final String LEGACY_CHECKPOINT =
            "rO0ABXNyAFFvcmcuYXBhY2hlLnNlYXR1bm5lbC5jb25uZWN0b3JzLnNlYXR1bm5lbC50YWJsZXN0b3JlLnNvdXJj"
                    + "ZS5UYWJsZVN0b3JlU291cmNlU3RhdGXXK2TbdSrGwgIAAloAD3Nob3VsZEVudW1lcmF0ZUwADXBlbmRpbmdTcGxp"
                    + "dHN0AA9MamF2YS91dGlsL01hcDt4cABzcgARamF2YS51dGlsLkhhc2hNYXAFB9rBwxZg0QMAAkYACmxvYWRGYWN0"
                    + "b3JJAAl0aHJlc2hvbGR4cD9AAAAAAAAMdwgAAAAQAAAAAXNyABFqYXZhLmxhbmcuSW50ZWdlchLioKT3gYc4AgAB"
                    + "SQAFdmFsdWV4cgAQamF2YS5sYW5nLk51bWJlcoaslR0LlOCLAgAAeHAAAAABc3IAE2phdmEudXRpbC5BcnJheUxp"
                    + "c3R4gdIdmcdhnQMAAUkABHNpemV4cAAAAAF3BAAAAAFzcgBRb3JnLmFwYWNoZS5zZWF0dW5uZWwuY29ubmVjdG9y"
                    + "cy5zZWF0dW5uZWwudGFibGVzdG9yZS5zb3VyY2UuVGFibGVTdG9yZVNvdXJjZVNwbGl0WdCRhy5YthwCAANMAApw"
                    + "cmltYXJ5S2V5dAASTGphdmEvbGFuZy9TdHJpbmc7TAAHc3BsaXRJZHQAE0xqYXZhL2xhbmcvSW50ZWdlcjtMAAl0"
                    + "YWJsZU5hbWVxAH4AC3hwdAALY3VzdG9tZXJfaWRxAH4AB3QACWN1c3RvbWVyc3h4";

    private final TestingContext context = new TestingContext();
    private final TableStoreConfig config = new TableStoreConfig();
    private final DefaultSerializer<TableStoreSourceState> serializer = new DefaultSerializer<>();

    @BeforeEach
    void setUp() {
        config.setTable("orders,customers");
        config.setPrimaryKeys(List.of("order_id", "customer_id"));
    }

    @Test
    void restoreAfterFirstAssignmentFailureFinishesEveryReaderIncludingIdleOnes() throws Exception {
        context.parallelism = 3;
        context.readers.add(2);
        TableStoreSourceSplitEnumerator enumerator =
                new TableStoreSourceSplitEnumerator(context, config);
        context.failOnSplitId = 0;
        assertSame(context.failure, assertThrows(IllegalStateException.class, enumerator::run));
        assertTrue(context.events.isEmpty());

        TableStoreSourceState checkpoint =
                serializer.deserialize(serializer.serialize(enumerator.snapshotState(1L)));
        TableStoreSourceSplitEnumerator restored =
                new TableStoreSourceSplitEnumerator(context, config, checkpoint);
        restored.run();
        restored.run();
        assertEquals(0, restored.currentUnassignedSplitSize());
        assertEquals(
                List.of("0:orders", "1:customers", "0:finished", "1:finished", "2:finished"),
                context.events);
    }

    @Test
    void freshRunFinishesIdleAndLateReadersOnce() throws Exception {
        config.setTable("orders");
        context.parallelism = 3;
        TableStoreSourceSplitEnumerator enumerator =
                new TableStoreSourceSplitEnumerator(context, config);
        enumerator.run();
        assertEquals(List.of("0:orders", "0:finished", "1:finished"), context.events);

        context.readers.add(2);
        enumerator.registerReader(2);
        enumerator.run();
        assertEquals(List.of("0:orders", "0:finished", "1:finished", "2:finished"), context.events);
    }

    @Test
    void runRetriesFailedAndUnattemptedSplits() throws Exception {
        TableStoreSourceSplitEnumerator enumerator =
                new TableStoreSourceSplitEnumerator(context, config);
        context.failOnSplitId = 0;
        assertSame(context.failure, assertThrows(IllegalStateException.class, enumerator::run));
        assertTrue(context.events.isEmpty());
        TableStoreSourceState checkpoint = enumerator.snapshotState(1L);
        assertFalse(checkpoint.isShouldEnumerate());
        assertEquals(Set.of(0, 1), checkpoint.getPendingSplits().keySet());

        enumerator.run();
        assertEquals(
                List.of("0:orders", "1:customers", "0:finished", "1:finished"), context.events);
        assertEquals(0, enumerator.currentUnassignedSplitSize());
        assertEquals(Set.of(0, 1), checkpoint.getPendingSplits().keySet());
    }

    @Test
    void restoreRetriesOnlyTheFailedReader() throws Exception {
        TableStoreSourceSplitEnumerator enumerator =
                new TableStoreSourceSplitEnumerator(context, config);
        context.failOnSplitId = 1;
        assertSame(context.failure, assertThrows(IllegalStateException.class, enumerator::run));
        assertEquals(List.of("0:orders"), context.events);
        TableStoreSourceState checkpoint = enumerator.snapshotState(1L);
        assertEquals(Set.of(1), checkpoint.getPendingSplits().keySet());
        assertEquals(1, checkpoint.getPendingSplits().get(1).size());

        TableStoreSourceSplitEnumerator restored =
                new TableStoreSourceSplitEnumerator(context, config, checkpoint);
        restored.run();
        assertEquals(
                List.of("0:orders", "1:customers", "0:finished", "1:finished"), context.events);
        assertEquals(0, restored.currentUnassignedSplitSize());
    }

    @Test
    void restoreReadsCheckpointWrittenBeforeCompletionMarkers() throws Exception {
        TableStoreSourceState checkpoint =
                serializer.deserialize(Base64.getDecoder().decode(LEGACY_CHECKPOINT));
        assertTrue(checkpoint.getPendingNoMoreSplits().isEmpty());

        TableStoreSourceSplitEnumerator restored =
                new TableStoreSourceSplitEnumerator(context, config, checkpoint);
        restored.run();
        assertEquals(List.of("1:customers", "0:finished", "1:finished"), context.events);
        assertEquals(0, restored.currentUnassignedSplitSize());
    }

    @Test
    void registerReaderKeepsFailedAssignmentPending() throws Exception {
        TableStoreSourceSplit split = new TableStoreSourceSplit(1, "customers", "customer_id");
        TableStoreSourceState state = new TableStoreSourceState(false, Map.of(1, List.of(split)));
        TableStoreSourceSplitEnumerator enumerator =
                new TableStoreSourceSplitEnumerator(context, config, state);
        context.failOnSplitId = 1;
        assertSame(
                context.failure,
                assertThrows(IllegalStateException.class, () -> enumerator.registerReader(1)));
        assertTrue(context.events.isEmpty());
        assertEquals(state.getPendingSplits(), enumerator.snapshotState(1L).getPendingSplits());

        enumerator.registerReader(1);
        enumerator.run();
        assertEquals(List.of("1:customers", "0:finished", "1:finished"), context.events);
        assertEquals(0, enumerator.currentUnassignedSplitSize());
    }

    @Test
    void addSplitsBackSignalsCompletionOnlyAfterSuccessfulReassignment() throws Exception {
        TableStoreSourceSplitEnumerator enumerator =
                new TableStoreSourceSplitEnumerator(
                        context, config, new TableStoreSourceState(false, Map.of()));
        enumerator.run();
        context.events.clear();
        TableStoreSourceSplit split = new TableStoreSourceSplit(0, "orders", "order_id");
        context.failOnSplitId = 0;
        assertSame(
                context.failure,
                assertThrows(
                        IllegalStateException.class,
                        () -> enumerator.addSplitsBack(List.of(split), 0)));
        assertTrue(context.events.isEmpty());
        TableStoreSourceState checkpoint = enumerator.snapshotState(1L);
        assertEquals(Map.of(0, List.of(split)), checkpoint.getPendingSplits());

        enumerator.addSplitsBack(List.of(new TableStoreSourceSplit(0, "orders", "order_id")), 0);
        assertEquals(List.of("0:orders", "0:finished"), context.events);
        assertEquals(0, enumerator.currentUnassignedSplitSize());
        assertEquals(Map.of(0, List.of(split)), checkpoint.getPendingSplits());
    }

    @Test
    void restoreRetriesOnlyTheFailedCompletionSignal() throws Exception {
        TableStoreSourceSplitEnumerator enumerator =
                new TableStoreSourceSplitEnumerator(
                        context, config, new TableStoreSourceState(false, Map.of()));
        enumerator.run();
        context.events.clear();
        TableStoreSourceSplit split = new TableStoreSourceSplit(0, "orders", "order_id");
        context.completionFailure = new IllegalStateException("Completion failed");
        assertSame(
                context.completionFailure,
                assertThrows(
                        IllegalStateException.class,
                        () -> enumerator.addSplitsBack(List.of(split), 0)));
        assertEquals(List.of("0:orders"), context.events);

        TableStoreSourceState checkpoint =
                serializer.deserialize(serializer.serialize(enumerator.snapshotState(1L)));
        assertTrue(checkpoint.getPendingSplits().isEmpty());
        assertEquals(Set.of(0), checkpoint.getPendingNoMoreSplits());

        TestingContext restarted = new TestingContext();
        TableStoreSourceSplitEnumerator restored =
                new TableStoreSourceSplitEnumerator(restarted, config, checkpoint);
        restored.run();
        restored.run();
        assertEquals(List.of("0:finished", "1:finished"), restarted.events);
        assertTrue(restored.snapshotState(2L).getPendingNoMoreSplits().isEmpty());
    }

    @Test
    void returnedSplitWaitsForRegistrationAndSurvivesFailedDelivery() throws Exception {
        context.readers.remove(0);
        TableStoreSourceSplitEnumerator enumerator =
                new TableStoreSourceSplitEnumerator(
                        context, config, new TableStoreSourceState(false, Map.of()));
        TableStoreSourceSplit split = new TableStoreSourceSplit(0, "orders", "order_id");
        enumerator.addSplitsBack(List.of(split), 0);
        assertTrue(context.events.isEmpty());

        context.readers.add(0);
        context.failOnSplitId = 0;
        assertSame(
                context.failure,
                assertThrows(IllegalStateException.class, () -> enumerator.registerReader(0)));
        assertTrue(context.events.isEmpty());
        TableStoreSourceState checkpoint = enumerator.snapshotState(1L);
        assertEquals(Map.of(0, List.of(split)), checkpoint.getPendingSplits());

        TableStoreSourceSplitEnumerator restored =
                new TableStoreSourceSplitEnumerator(context, config, checkpoint);
        restored.registerReader(0);
        restored.run();
        assertEquals(List.of("0:orders", "1:finished", "0:finished"), context.events);
        assertEquals(0, restored.currentUnassignedSplitSize());
    }

    @Test
    void restoreRoutesReturnedSplitsToTheCurrentReaderAfterScaleDown() throws Exception {
        TableStoreSourceSplit split = new TableStoreSourceSplit(1, "customers", "customer_id");
        TableStoreSourceSplitEnumerator enumerator =
                new TableStoreSourceSplitEnumerator(
                        context, config, new TableStoreSourceState(false, Map.of()));
        context.failOnSplitId = 1;
        assertThrows(
                IllegalStateException.class, () -> enumerator.addSplitsBack(List.of(split), 1));
        TableStoreSourceState checkpoint = enumerator.snapshotState(1L);

        context.parallelism = 1;
        context.readers.remove(1);
        TableStoreSourceSplitEnumerator restored =
                new TableStoreSourceSplitEnumerator(context, config, checkpoint);
        restored.run();
        restored.run();
        assertEquals(List.of("0:customers", "0:finished"), context.events);
        assertEquals(0, restored.currentUnassignedSplitSize());
        assertEquals(Map.of(1, List.of(split)), checkpoint.getPendingSplits());
    }

    @Test
    void restoreRoutesCompletionToBothNewOwnersAfterScaleUp() throws Exception {
        // At parallelism one, both returned splits shared a single completion marker.
        TableStoreSourceSplit orders = new TableStoreSourceSplit(0, "orders", "order_id");
        TableStoreSourceSplit customers = new TableStoreSourceSplit(1, "customers", "customer_id");
        TableStoreSourceState checkpoint =
                new TableStoreSourceState(false, Map.of(0, List.of(orders, customers)), Set.of(0));

        TableStoreSourceSplitEnumerator restored =
                new TableStoreSourceSplitEnumerator(context, config, checkpoint);
        restored.run();
        restored.run();
        assertEquals(
                List.of("0:orders", "1:customers", "0:finished", "1:finished"), context.events);
        assertEquals(0, restored.currentUnassignedSplitSize());
    }

    @Test
    void returnBeforeDiscoveryDoesNotFinishOrAssignTheSameTableTwice() throws Exception {
        TableStoreSourceSplitEnumerator enumerator =
                new TableStoreSourceSplitEnumerator(context, config);
        context.readers.remove(0);
        enumerator.addSplitsBack(List.of(new TableStoreSourceSplit(0, "orders", "order_id")), 0);
        context.readers.add(0);
        enumerator.registerReader(0);
        assertTrue(context.events.isEmpty());

        enumerator.run();
        assertEquals(
                List.of("1:customers", "0:orders", "1:finished", "0:finished"), context.events);
        assertEquals(0, enumerator.currentUnassignedSplitSize());
    }

    @Test
    void snapshotKeepsItsOwnCopyOfEachReadersBatch() throws Exception {
        context.readers.remove(0);
        TableStoreSourceSplitEnumerator enumerator =
                new TableStoreSourceSplitEnumerator(
                        context, config, new TableStoreSourceState(false, Map.of()));
        TableStoreSourceSplit first = new TableStoreSourceSplit(0, "orders", "order_id");
        TableStoreSourceSplit second = new TableStoreSourceSplit(2, "products", "product_id");
        enumerator.addSplitsBack(List.of(first), 0);
        TableStoreSourceState checkpoint = enumerator.snapshotState(1L);
        enumerator.addSplitsBack(List.of(second), 0);
        assertEquals(Map.of(0, List.of(first)), checkpoint.getPendingSplits());
        assertEquals(2, enumerator.currentUnassignedSplitSize());

        context.readers.add(0);
        enumerator.registerReader(0);
        enumerator.run();
        assertEquals(List.of("0:orders", "0:products", "1:finished", "0:finished"), context.events);
        assertEquals(Map.of(0, List.of(first)), checkpoint.getPendingSplits());
    }

    @Test
    void failedSecondTableDoesNotReplayTheFirstTableOnTheSameReader() throws Exception {
        TableStoreSourceSplitEnumerator enumerator =
                new TableStoreSourceSplitEnumerator(
                        context, config, new TableStoreSourceState(false, Map.of()));
        enumerator.run();
        context.events.clear();
        TableStoreSourceSplit first = new TableStoreSourceSplit(0, "orders", "order_id");
        TableStoreSourceSplit second = new TableStoreSourceSplit(2, "products", "product_id");
        context.failOnSplitId = 2;
        assertSame(
                context.failure,
                assertThrows(
                        IllegalStateException.class,
                        () -> enumerator.addSplitsBack(List.of(first, second), 0)));
        assertEquals(List.of("0:orders"), context.events);
        TableStoreSourceState checkpoint = enumerator.snapshotState(1L);
        assertEquals(Map.of(0, List.of(second)), checkpoint.getPendingSplits());

        new TableStoreSourceSplitEnumerator(context, config, checkpoint).run();
        assertEquals(List.of("0:orders", "0:products", "0:finished", "1:finished"), context.events);
    }

    @Test
    void waitsForOtherReadersToReturnSplitsBeforeFinishingAfterRescale() throws Exception {
        TableStoreSourceSplitEnumerator enumerator =
                new TableStoreSourceSplitEnumerator(
                        context, config, new TableStoreSourceState(false, Map.of()));
        context.readers.clear();
        enumerator.addSplitsBack(List.of(new TableStoreSourceSplit(1, "orders", "order_id")), 1);
        context.readers.add(1);
        enumerator.registerReader(1);
        // Split 3 belonged to reader 0 at parallelism 3 and now belongs to reader 1.
        enumerator.addSplitsBack(
                List.of(new TableStoreSourceSplit(3, "products", "product_id")), 0);
        context.readers.add(0);
        enumerator.registerReader(0);
        enumerator.run();
        assertEquals(List.of("1:orders", "1:products", "1:finished", "0:finished"), context.events);
    }

    private static class TestingContext
            implements SourceSplitEnumerator.Context<TableStoreSourceSplit> {
        private final Set<Integer> readers = new LinkedHashSet<>(List.of(0, 1));
        private final List<String> events = new ArrayList<>();
        private final IllegalStateException failure =
                new IllegalStateException("Assignment failed");
        private IllegalStateException completionFailure;
        private int failOnSplitId = -1;
        private int parallelism = 2;

        @Override
        public int currentParallelism() {
            return parallelism;
        }

        @Override
        public Set<Integer> registeredReaders() {
            return readers;
        }

        @Override
        public void assignSplit(int subtaskId, List<TableStoreSourceSplit> splits) {
            for (TableStoreSourceSplit split : splits) {
                if (split.getSplitId() == failOnSplitId) {
                    failOnSplitId = -1;
                    throw failure;
                }
                events.add(subtaskId + ":" + split.getTableName());
            }
        }

        @Override
        public void signalNoMoreSplits(int subtaskId) {
            if (completionFailure != null) {
                throw completionFailure;
            }
            events.add(subtaskId + ":finished");
        }

        @Override
        public void sendEventToSourceReader(int subtaskId, SourceEvent event) {}

        @Override
        public MetricsContext getMetricsContext() {
            return null;
        }

        @Override
        public EventListener getEventListener() {
            return null;
        }
    }
}
