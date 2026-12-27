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

package org.apache.seatunnel.connectors.seatunnel.iotdbv2.source;

import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.event.EventListener;
import org.apache.seatunnel.api.source.SourceEvent;
import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.common.exception.CommonErrorCodeDeprecated;
import org.apache.seatunnel.connectors.seatunnel.iotdbv2.exception.IotdbConnectorException;
import org.apache.seatunnel.connectors.seatunnel.iotdbv2.state.IoTDBv2SourceState;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

public class IoTDBv2SourceSplitEnumeratorTest {

    private static final String SQL = "select s from root.test";

    @Test
    public void shouldKeepFailedAssignmentPendingWithoutSignalingCompletion() throws Exception {
        IllegalStateException failure = new IllegalStateException("Split delivery failed");
        TestingContext context =
                new TestingContext(2) {
                    @Override
                    public void assignSplit(int reader, List<IoTDBv2SourceSplit> splits) {
                        if (reader == 1) {
                            throw failure;
                        }
                        super.assignSplit(reader, splits);
                    }
                };
        IoTDBv2SourceSplitEnumerator enumerator =
                new IoTDBv2SourceSplitEnumerator(context, partitionConfig(1, 8, 2));

        Assertions.assertSame(
                failure, Assertions.assertThrows(IllegalStateException.class, enumerator::run));
        Assertions.assertTrue(context.finishedReaders.isEmpty());
        Assertions.assertEquals(1, context.getAssignedSplitCount(0));
        IoTDBv2SourceState state = enumerator.snapshotState(1L);
        Assertions.assertEquals(Collections.singleton(1), state.getPendingSplit().keySet());
        Assertions.assertEquals(1, state.getPendingSplit().get(1).size());

        TestingContext restored = new TestingContext(2);
        new IoTDBv2SourceSplitEnumerator(restored, partitionConfig(1, 8, 2), state).run();
        Assertions.assertEquals(state.getPendingSplit(), restored.assignments);
        Assertions.assertEquals(restored.registeredReaders(), restored.finishedReaders);
    }

    @Test
    public void shouldCoverSingleTableTimeRangeExactlyOnce() {
        assertPartitionQueries(
                1,
                8,
                3,
                "time >= 1 and time < 4",
                "time >= 4 and time < 7",
                "time >= 7 and time < 9");
        assertPartitionQueries(
                1,
                9,
                3,
                "time >= 1 and time < 4",
                "time >= 4 and time < 7",
                "time >= 7 and time < 10");
        assertPartitionQueries(1, 8, 1, "time >= 1 and time < 9");
        assertPartitionQueries(1, 3, 10, "time >= 1 and time < 3", "time >= 3 and time < 4");
        assertPartitionQueries(5, 5, 3, "time >= 5 and time < 6");
    }

    @Test
    public void shouldPartitionTheFullTimestampRangeWithoutOverflow() {
        assertPartitionQueries(
                Long.MIN_VALUE,
                Long.MAX_VALUE,
                2,
                "time >= -9223372036854775808 and time < 0",
                "time >= 0 and time <= 9223372036854775807");
    }

    @ParameterizedTest
    @CsvSource({"9, 1, 2", "1, 8, -2", "1, 8, 0"})
    public void shouldRejectInvalidRootTimePartitions(long lower, long upper, int count) {
        IoTDBv2SourceSplitEnumerator enumerator =
                new IoTDBv2SourceSplitEnumerator(
                        new TestingContext(1), partitionConfig(lower, upper, count));
        IotdbConnectorException exception =
                Assertions.assertThrows(IotdbConnectorException.class, enumerator::run);
        Assertions.assertEquals(
                CommonErrorCodeDeprecated.ILLEGAL_ARGUMENT, exception.getSeaTunnelErrorCode());
    }

    private ReadonlyConfig partitionConfig(long lower, long upper, int count) {
        Map<String, Object> options = new HashMap<>();
        options.put("sql", SQL);
        options.put("lower_bound", lower);
        options.put("upper_bound", upper);
        options.put("num_partitions", count);
        return ReadonlyConfig.fromMap(options);
    }

    private void assertPartitionQueries(long lower, long upper, int count, String... predicates) {
        TestingContext context = new TestingContext(1);
        new IoTDBv2SourceSplitEnumerator(context, partitionConfig(lower, upper, count)).run();

        List<String> queries =
                context.assignments.getOrDefault(0, Collections.emptyList()).stream()
                        .map(IoTDBv2SourceSplit::getQuery)
                        .map(String::trim)
                        .sorted()
                        .collect(Collectors.toList());
        List<String> expected =
                Arrays.stream(predicates)
                        .map(predicate -> SQL + " where (" + predicate + ")")
                        .sorted()
                        .collect(Collectors.toList());
        Assertions.assertEquals(expected, queries);
    }

    @Test
    public void shouldBalanceSplitsEvenlyAcrossReaders() throws Exception {
        TestingContext context = new TestingContext(4);
        IoTDBv2SourceSplitEnumerator enumerator =
                new IoTDBv2SourceSplitEnumerator(context, null, null);

        invokeAddPendingSplit(enumerator, buildSplits(10));

        IoTDBv2SourceState state = enumerator.snapshotState(1L);
        Map<Integer, List<IoTDBv2SourceSplit>> pendingSplits = state.getPendingSplit();

        Assertions.assertEquals(4, pendingSplits.size());
        Assertions.assertEquals(3, pendingSplits.get(0).size());
        Assertions.assertEquals(3, pendingSplits.get(1).size());
        Assertions.assertEquals(2, pendingSplits.get(2).size());
        Assertions.assertEquals(2, pendingSplits.get(3).size());
    }

    @Test
    public void shouldContinueRoundRobinAfterRestore() throws Exception {
        TestingContext context = new TestingContext(3);
        IoTDBv2SourceState restoredState = new IoTDBv2SourceState(true, new HashMap<>(), 1);
        IoTDBv2SourceSplitEnumerator enumerator =
                new IoTDBv2SourceSplitEnumerator(context, null, restoredState);

        invokeAddPendingSplit(
                enumerator, Collections.singletonList(new IoTDBv2SourceSplit("7", "")));

        IoTDBv2SourceState state = enumerator.snapshotState(1L);

        Assertions.assertFalse(state.getPendingSplit().containsKey(0));
        Assertions.assertEquals(1, state.getPendingSplit().get(1).size());
        Assertions.assertFalse(state.getPendingSplit().containsKey(2));
    }

    @Test
    public void shouldReassignReturnedSplitsToOriginalReader() throws Exception {
        TestingContext context = new TestingContext(3);
        IoTDBv2SourceSplitEnumerator enumerator =
                new IoTDBv2SourceSplitEnumerator(context, null, null);

        enumerator.addSplitsBack(buildSplits(3), 2);

        Assertions.assertEquals(0, context.getAssignedSplitCount(0));
        Assertions.assertEquals(0, context.getAssignedSplitCount(1));
        Assertions.assertEquals(3, context.getAssignedSplitCount(2));

        IoTDBv2SourceState state = enumerator.snapshotState(1L);
        Assertions.assertTrue(state.getPendingSplit().isEmpty());
    }

    private void invokeAddPendingSplit(
            IoTDBv2SourceSplitEnumerator enumerator, List<IoTDBv2SourceSplit> splits)
            throws Exception {
        Method addPendingSplit =
                IoTDBv2SourceSplitEnumerator.class.getDeclaredMethod(
                        "addPendingSplit", java.util.Collection.class);
        addPendingSplit.setAccessible(true);
        addPendingSplit.invoke(enumerator, splits);
    }

    private List<IoTDBv2SourceSplit> buildSplits(int size) {
        List<IoTDBv2SourceSplit> splits = new ArrayList<>();
        for (int i = 0; i < size; i++) {
            splits.add(new IoTDBv2SourceSplit(String.valueOf(i), "query-" + i));
        }
        return splits;
    }

    private static class TestingContext
            implements SourceSplitEnumerator.Context<IoTDBv2SourceSplit> {
        private final int parallelism;
        private final Set<Integer> readers;
        private final Set<Integer> finishedReaders = new LinkedHashSet<>();
        private final Map<Integer, List<IoTDBv2SourceSplit>> assignments = new HashMap<>();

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
        public void assignSplit(int subtaskId, List<IoTDBv2SourceSplit> splits) {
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
