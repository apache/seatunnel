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

package org.apache.seatunnel.connectors.seatunnel.influxdb.source;

import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.event.EventListener;
import org.apache.seatunnel.api.source.SourceEvent;
import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.connectors.seatunnel.influxdb.config.SourceConfig;
import org.apache.seatunnel.connectors.seatunnel.influxdb.state.InfluxDBSourceState;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class InfluxDBSourceSplitEnumeratorTest {

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    void shouldKeepUndeliveredSplitsPendingWithoutSignalingCompletion(int failedReader) {
        Map<String, Object> options = new HashMap<>();
        options.put("url", "http://localhost:8086");
        options.put("database", "test");
        options.put("sql", "select seq from readings");
        options.put("split_column", "seq");
        options.put("lower_bound", 1);
        options.put("upper_bound", 8);
        options.put("partition_num", 2);
        SourceConfig config = SourceConfig.loadConfig(ReadonlyConfig.fromMap(options));
        TestingContext context = new TestingContext(2);
        context.failedReader = failedReader;
        InfluxDBSourceSplitEnumerator enumerator =
                new InfluxDBSourceSplitEnumerator(context, config);

        Assertions.assertSame(
                context.failure,
                Assertions.assertThrows(IllegalStateException.class, enumerator::run));
        Assertions.assertTrue(context.finishedReaders.isEmpty());
        Assertions.assertEquals(failedReader, context.assignments.size());
        InfluxDBSourceState state = enumerator.snapshotState(1L);
        Assertions.assertFalse(state.isShouldEnumerate());
        Assertions.assertEquals(2 - failedReader, state.getPendingSplit().size());
        Assertions.assertEquals(1, state.getPendingSplit().get(failedReader).size());

        TestingContext restored = new TestingContext(2);
        new InfluxDBSourceSplitEnumerator(restored, state, config).run();
        Assertions.assertEquals(state.getPendingSplit(), restored.assignments);
        Assertions.assertEquals(restored.registeredReaders(), restored.finishedReaders);
    }

    @Test
    void shouldKeepSplitsPendingUntilDeliverySucceeds() {
        TestingContext context = new TestingContext(1);
        List<InfluxDBSourceSplit> pending = buildSplits(2);
        InfluxDBSourceState state =
                new InfluxDBSourceState(false, Collections.singletonMap(0, pending), 2);
        InfluxDBSourceSplitEnumerator enumerator =
                new InfluxDBSourceSplitEnumerator(context, state, null);
        context.onAssignment =
                () ->
                        Assertions.assertEquals(
                                pending, enumerator.snapshotState(1L).getPendingSplit().get(0));

        enumerator.run();

        Assertions.assertEquals(pending, context.assignments.get(0));
        Assertions.assertTrue(enumerator.snapshotState(2L).getPendingSplit().isEmpty());
    }

    @Test
    void shouldIsolateSnapshotsFromReturnedSplitsAndLaterAssignments() {
        TestingContext context = new TestingContext(1);
        context.readers.clear();
        List<InfluxDBSourceSplit> original = buildSplits(1);
        InfluxDBSourceState restored =
                new InfluxDBSourceState(false, Collections.singletonMap(0, original), 1);
        InfluxDBSourceSplitEnumerator enumerator =
                new InfluxDBSourceSplitEnumerator(context, restored, null);
        InfluxDBSourceState snapshot = enumerator.snapshotState(1L);
        InfluxDBSourceSplit returned = new InfluxDBSourceSplit("1", "query-1");

        enumerator.addSplitsBack(Collections.singletonList(returned), 0);
        context.readers.add(0);
        enumerator.registerReader(0);

        Assertions.assertEquals(
                Arrays.asList(original.get(0), returned), context.assignments.get(0));
        Assertions.assertEquals(1, restored.getPendingSplit().get(0).size());
        Assertions.assertEquals(restored.getPendingSplit(), snapshot.getPendingSplit());
        Assertions.assertEquals(0, enumerator.currentUnassignedSplitSize());
    }

    @Test
    void shouldPropagateAssignmentFailureOnReaderRegistration() {
        TestingContext context = new TestingContext(1);
        context.failedReader = 0;
        List<InfluxDBSourceSplit> pending = buildSplits(2);
        InfluxDBSourceState state =
                new InfluxDBSourceState(false, Collections.singletonMap(0, pending), 2);
        InfluxDBSourceSplitEnumerator enumerator =
                new InfluxDBSourceSplitEnumerator(context, state, null);

        Assertions.assertSame(
                context.failure,
                Assertions.assertThrows(
                        IllegalStateException.class, () -> enumerator.registerReader(0)));
        Assertions.assertEquals(
                "Failed to assign InfluxDB splits [0, 1] to reader 0",
                context.failure.getSuppressed()[0].getMessage());
        Assertions.assertTrue(context.finishedReaders.isEmpty());
        Assertions.assertEquals(pending, enumerator.snapshotState(1L).getPendingSplit().get(0));
    }

    @Test
    void shouldPropagateAssignmentFailureWhenReturningSplits() {
        TestingContext context = new TestingContext(1);
        context.failedReader = 0;
        InfluxDBSourceSplitEnumerator enumerator = new InfluxDBSourceSplitEnumerator(context, null);
        List<InfluxDBSourceSplit> returned = buildSplits(2);

        Assertions.assertSame(
                context.failure,
                Assertions.assertThrows(
                        IllegalStateException.class, () -> enumerator.addSplitsBack(returned, 0)));
        Assertions.assertTrue(context.finishedReaders.isEmpty());
        Assertions.assertEquals(returned, enumerator.snapshotState(1L).getPendingSplit().get(0));
    }

    @Test
    public void shouldBalanceSplitsEvenlyAcrossReaders() throws Exception {
        TestingContext context = new TestingContext(4);
        InfluxDBSourceSplitEnumerator enumerator =
                new InfluxDBSourceSplitEnumerator(context, null, null);

        invokeAddPendingSplit(enumerator, buildSplits(10));

        InfluxDBSourceState state = enumerator.snapshotState(1L);
        Map<Integer, List<InfluxDBSourceSplit>> pendingSplits = state.getPendingSplit();

        Assertions.assertEquals(4, pendingSplits.size());
        Assertions.assertEquals(3, pendingSplits.get(0).size());
        Assertions.assertEquals(3, pendingSplits.get(1).size());
        Assertions.assertEquals(2, pendingSplits.get(2).size());
        Assertions.assertEquals(2, pendingSplits.get(3).size());
    }

    @Test
    public void shouldContinueRoundRobinAfterRestore() throws Exception {
        TestingContext context = new TestingContext(3);
        InfluxDBSourceState restoredState = new InfluxDBSourceState(true, new HashMap<>(), 1);
        InfluxDBSourceSplitEnumerator enumerator =
                new InfluxDBSourceSplitEnumerator(context, restoredState, null);

        invokeAddPendingSplit(
                enumerator, Collections.singletonList(new InfluxDBSourceSplit("7", "")));

        InfluxDBSourceState state = enumerator.snapshotState(1L);

        Assertions.assertFalse(state.getPendingSplit().containsKey(0));
        Assertions.assertEquals(1, state.getPendingSplit().get(1).size());
        Assertions.assertFalse(state.getPendingSplit().containsKey(2));
    }

    @Test
    public void shouldReassignReturnedSplitsToOriginalReader() throws Exception {
        TestingContext context = new TestingContext(3);
        InfluxDBSourceSplitEnumerator enumerator =
                new InfluxDBSourceSplitEnumerator(context, null, null);

        enumerator.addSplitsBack(buildSplits(3), 2);

        Assertions.assertEquals(0, context.getAssignedSplitCount(0));
        Assertions.assertEquals(0, context.getAssignedSplitCount(1));
        Assertions.assertEquals(3, context.getAssignedSplitCount(2));

        InfluxDBSourceState state = enumerator.snapshotState(1L);
        Assertions.assertTrue(state.getPendingSplit().isEmpty());
    }

    private void invokeAddPendingSplit(
            InfluxDBSourceSplitEnumerator enumerator, List<InfluxDBSourceSplit> splits)
            throws Exception {
        Method addPendingSplit =
                InfluxDBSourceSplitEnumerator.class.getDeclaredMethod(
                        "addPendingSplit", java.util.Collection.class);
        addPendingSplit.setAccessible(true);
        addPendingSplit.invoke(enumerator, splits);
    }

    private List<InfluxDBSourceSplit> buildSplits(int size) {
        List<InfluxDBSourceSplit> splits = new ArrayList<>();
        for (int i = 0; i < size; i++) {
            splits.add(new InfluxDBSourceSplit(String.valueOf(i), "query-" + i));
        }
        return splits;
    }

    private static class TestingContext
            implements SourceSplitEnumerator.Context<InfluxDBSourceSplit> {
        private final int parallelism;
        private final Set<Integer> readers;
        private final Map<Integer, List<InfluxDBSourceSplit>> assignments = new HashMap<>();
        private final Set<Integer> finishedReaders = new LinkedHashSet<>();
        private final IllegalStateException failure =
                new IllegalStateException("Split delivery failed");
        private int failedReader = -1;
        private Runnable onAssignment = () -> {};

        private TestingContext(int parallelism) {
            this.parallelism = parallelism;
            this.readers = new LinkedHashSet<>();
            for (int i = 0; i < parallelism; i++) {
                readers.add(i);
            }
        }

        @Override
        public int currentParallelism() {
            return parallelism;
        }

        @Override
        public Set<Integer> registeredReaders() {
            return readers;
        }

        @Override
        public void assignSplit(int subtaskId, List<InfluxDBSourceSplit> splits) {
            onAssignment.run();
            if (subtaskId == failedReader) {
                throw failure;
            }
            assignments.computeIfAbsent(subtaskId, ignored -> new ArrayList<>()).addAll(splits);
        }

        @Override
        public void signalNoMoreSplits(int subtask) {
            finishedReaders.add(subtask);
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

        private int getAssignedSplitCount(int subtaskId) {
            return assignments.getOrDefault(subtaskId, Collections.emptyList()).size();
        }
    }
}
