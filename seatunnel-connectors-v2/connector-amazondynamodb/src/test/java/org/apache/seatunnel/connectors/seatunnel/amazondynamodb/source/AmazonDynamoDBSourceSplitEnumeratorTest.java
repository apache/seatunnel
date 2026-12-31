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

package org.apache.seatunnel.connectors.seatunnel.amazondynamodb.source;

import org.apache.seatunnel.api.common.metrics.AbstractMetricsContext;
import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.event.Event;
import org.apache.seatunnel.api.event.EventListener;
import org.apache.seatunnel.api.source.SourceEvent;
import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.connectors.seatunnel.amazondynamodb.config.AmazonDynamoDBConfig;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

class AmazonDynamoDBSourceSplitEnumeratorTest {

    @Test
    void runShouldDeliverSplitsBeforeSignalingCompletion() throws Exception {
        TestingEnumeratorContext context =
                new TestingEnumeratorContext(1, Collections.singleton(0));
        AmazonDynamoDBSourceSplitEnumerator enumerator = newEnumerator(context, 1);

        enumerator.run();

        Assertions.assertEquals(Arrays.asList("assign:0", "complete:0"), context.events);
        Assertions.assertEquals(1, context.getAssignedSplits(0).size());
        Assertions.assertTrue(enumerator.snapshotState(1L).getPendingSplits().isEmpty());
    }

    @Test
    void runShouldKeepFailedSplitUntilReaderRegistersAgain() throws Exception {
        TestingEnumeratorContext context =
                new TestingEnumeratorContext(1, Collections.singleton(0));
        AmazonDynamoDBSourceSplitEnumerator enumerator = newEnumerator(context, 1);
        IllegalStateException failure = context.failNextAssignment(0);

        Assertions.assertSame(
                failure, Assertions.assertThrows(IllegalStateException.class, enumerator::run));
        Assertions.assertTrue(context.events.isEmpty());
        Assertions.assertTrue(context.getAssignedSplits(0).isEmpty());
        List<AmazonDynamoDBSourceSplit> pending =
                enumerator.snapshotState(1L).getPendingSplits().get(0);
        Assertions.assertEquals(1, pending.size());
        Assertions.assertEquals("0", pending.get(0).splitId());

        enumerator.registerReader(0);

        Assertions.assertEquals(pending, context.getAssignedSplits(0));
        Assertions.assertEquals(Arrays.asList("assign:0", "complete:0"), context.events);
        Assertions.assertEquals(0, enumerator.currentUnassignedSplitSize());
    }

    @Test
    void secondReaderFailureShouldNotReplayFirstReaderSplits() throws Exception {
        TestingEnumeratorContext context =
                new TestingEnumeratorContext(2, new LinkedHashSet<>(Arrays.asList(0, 1)));
        AmazonDynamoDBSourceSplitEnumerator enumerator = newEnumerator(context, 4);
        IllegalStateException failure = context.failNextAssignment(1);

        Assertions.assertSame(
                failure, Assertions.assertThrows(IllegalStateException.class, enumerator::run));
        Assertions.assertEquals(Arrays.asList("assign:0", "complete:0"), context.events);
        Assertions.assertEquals(Arrays.asList("0", "2"), splitIds(context.getAssignedSplits(0)));
        Assertions.assertTrue(context.getAssignedSplits(1).isEmpty());
        Map<Integer, List<AmazonDynamoDBSourceSplit>> pending =
                enumerator.snapshotState(1L).getPendingSplits();
        Assertions.assertEquals(Collections.singleton(1), pending.keySet());
        Assertions.assertEquals(Arrays.asList("1", "3"), splitIds(pending.get(1)));

        enumerator.registerReader(1);

        Assertions.assertEquals(Arrays.asList("0", "2"), splitIds(context.getAssignedSplits(0)));
        Assertions.assertEquals(Arrays.asList("1", "3"), splitIds(context.getAssignedSplits(1)));
        Assertions.assertEquals(
                Arrays.asList("assign:0", "complete:0", "assign:1", "complete:1"), context.events);
        Assertions.assertEquals(0, enumerator.currentUnassignedSplitSize());
    }

    @Test
    void addSplitsBackAndRegisterReaderShouldPropagateAssignmentFailures() throws Exception {
        TestingEnumeratorContext context =
                new TestingEnumeratorContext(1, Collections.singleton(0));
        AmazonDynamoDBSourceSplitEnumerator enumerator = newEnumerator(context, 1);
        List<AmazonDynamoDBSourceSplit> splits = Arrays.asList(newSplit(0), newSplit(1));
        IllegalStateException failure = context.failNextAssignment(0);

        Assertions.assertSame(
                failure,
                Assertions.assertThrows(
                        IllegalStateException.class, () -> enumerator.addSplitsBack(splits, 0)));
        Assertions.assertEquals(splits, enumerator.snapshotState(1L).getPendingSplits().get(0));
        failure = context.failNextAssignment(0);
        Assertions.assertSame(
                failure,
                Assertions.assertThrows(
                        IllegalStateException.class, () -> enumerator.registerReader(0)));
        Assertions.assertTrue(context.events.isEmpty());
        Assertions.assertEquals(splits, enumerator.snapshotState(2L).getPendingSplits().get(0));

        enumerator.registerReader(0);

        Assertions.assertEquals(splits, context.getAssignedSplits(0));
        Assertions.assertEquals(Arrays.asList("assign:0", "complete:0"), context.events);
        Assertions.assertEquals(0, enumerator.currentUnassignedSplitSize());
    }

    private static List<String> splitIds(List<AmazonDynamoDBSourceSplit> splits) {
        return splits.stream().map(AmazonDynamoDBSourceSplit::splitId).collect(Collectors.toList());
    }

    private static AmazonDynamoDBSourceSplitEnumerator newEnumerator(
            TestingEnumeratorContext context, int scanSegments) {
        Map<String, Object> options = new HashMap<>();
        options.put("url", "http://localhost:8000");
        options.put("region", "us-east-1");
        options.put("access_key_id", "id");
        options.put("secret_access_key", "key");
        options.put("table", "orders");
        options.put("parallel_scan_threads", scanSegments);
        options.put("scan_item_limit", 100);
        AmazonDynamoDBConfig config = new AmazonDynamoDBConfig(ReadonlyConfig.fromMap(options));
        AmazonDynamoDBSourceSplitEnumerator enumerator =
                new AmazonDynamoDBSourceSplitEnumerator(context, config);
        enumerator.open();
        return enumerator;
    }

    @Test
    void addPendingSplitShouldAssignSegmentsRoundRobin() throws Exception {
        TestingEnumeratorContext context =
                new TestingEnumeratorContext(2, new HashSet<>(Arrays.asList(0, 1)));
        AmazonDynamoDBSourceSplitEnumerator enumerator =
                new AmazonDynamoDBSourceSplitEnumerator(context, null);

        invokeAddPendingSplit(
                enumerator, Arrays.asList(newSplit(0), newSplit(1), newSplit(2), newSplit(3)));
        enumerator.registerReader(0);

        Assertions.assertEquals(2, context.getAssignedSplits(0).size());
        Assertions.assertEquals(2, enumerator.currentUnassignedSplitSize());
    }

    @Test
    void addSplitsBackShouldReturnSplitsToOriginalReader() {
        TestingEnumeratorContext context =
                new TestingEnumeratorContext(2, new HashSet<>(Arrays.asList(0, 1)));
        AmazonDynamoDBSourceSplitEnumerator enumerator =
                new AmazonDynamoDBSourceSplitEnumerator(context, null);

        enumerator.addSplitsBack(
                Arrays.asList(newSplit(0), newSplit(1), newSplit(2), newSplit(3)), 0);

        Assertions.assertEquals(4, context.getAssignedSplits(0).size());
        Assertions.assertEquals(0, enumerator.currentUnassignedSplitSize());
    }

    @Test
    void snapshotStateShouldKeepAssignCountAcrossRestore() throws Exception {
        TestingEnumeratorContext context =
                new TestingEnumeratorContext(2, new HashSet<>(Arrays.asList(0, 1)));
        AmazonDynamoDBSourceSplitEnumerator enumerator =
                new AmazonDynamoDBSourceSplitEnumerator(context, null);

        invokeAddPendingSplit(enumerator, Arrays.asList(newSplit(0), newSplit(1), newSplit(2)));
        AmazonDynamoDBSourceState snapshot = enumerator.snapshotState(1L);

        Assertions.assertEquals(3, snapshot.getAssignCount());

        AmazonDynamoDBSourceSplitEnumerator restored =
                new AmazonDynamoDBSourceSplitEnumerator(context, null, snapshot);
        invokeAddPendingSplit(restored, Collections.singletonList(newSplit(3)));
        AmazonDynamoDBSourceState restoredSnapshot = restored.snapshotState(2L);

        Assertions.assertEquals(4, restoredSnapshot.getAssignCount());
    }

    private static AmazonDynamoDBSourceSplit newSplit(int splitId) {
        return new AmazonDynamoDBSourceSplit(splitId, 4, 100);
    }

    private static void invokeAddPendingSplit(
            AmazonDynamoDBSourceSplitEnumerator enumerator,
            Collection<AmazonDynamoDBSourceSplit> splits)
            throws Exception {
        Method addPendingSplit =
                AmazonDynamoDBSourceSplitEnumerator.class.getDeclaredMethod(
                        "addPendingSplit", Collection.class);
        addPendingSplit.setAccessible(true);
        addPendingSplit.invoke(enumerator, splits);
    }

    private static class TestingEnumeratorContext
            implements SourceSplitEnumerator.Context<AmazonDynamoDBSourceSplit> {
        private final int parallelism;
        private final Set<Integer> registeredReaders;
        private final Map<Integer, IllegalStateException> failures = new HashMap<>();
        private final List<String> events = new ArrayList<>();
        private final Map<Integer, List<AmazonDynamoDBSourceSplit>> assignedSplitsByReader =
                new HashMap<>();
        private final MetricsContext metricsContext = new AbstractMetricsContext() {};
        private final EventListener eventListener =
                new EventListener() {
                    @Override
                    public void onEvent(Event event) {
                        // no-op
                    }
                };

        private TestingEnumeratorContext(int parallelism, Set<Integer> registeredReaders) {
            this.parallelism = parallelism;
            this.registeredReaders = registeredReaders;
        }

        @Override
        public int currentParallelism() {
            return parallelism;
        }

        @Override
        public Set<Integer> registeredReaders() {
            return registeredReaders;
        }

        private IllegalStateException failNextAssignment(int reader) {
            IllegalStateException failure =
                    new IllegalStateException("injected assignment failure");
            failures.put(reader, failure);
            return failure;
        }

        @Override
        public void assignSplit(int subtaskId, List<AmazonDynamoDBSourceSplit> splits) {
            IllegalStateException failure = failures.remove(subtaskId);
            if (failure != null) {
                throw failure;
            }
            assignedSplitsByReader
                    .computeIfAbsent(subtaskId, ignored -> new ArrayList<>())
                    .addAll(splits);
            events.add("assign:" + subtaskId);
        }

        @Override
        public void signalNoMoreSplits(int subtask) {
            events.add("complete:" + subtask);
        }

        @Override
        public void sendEventToSourceReader(int subtaskId, SourceEvent event) {}

        @Override
        public MetricsContext getMetricsContext() {
            return metricsContext;
        }

        @Override
        public EventListener getEventListener() {
            return eventListener;
        }

        private List<AmazonDynamoDBSourceSplit> getAssignedSplits(int subtaskId) {
            return assignedSplitsByReader.getOrDefault(subtaskId, Collections.emptyList());
        }
    }
}
