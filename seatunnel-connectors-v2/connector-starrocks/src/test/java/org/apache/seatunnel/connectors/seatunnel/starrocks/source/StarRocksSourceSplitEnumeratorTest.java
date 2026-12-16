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

package org.apache.seatunnel.connectors.seatunnel.starrocks.source;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.connectors.seatunnel.starrocks.config.SourceConfig;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;

import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class StarRocksSourceSplitEnumeratorTest {

    @Test
    public void shouldBalanceSplitsEvenlyAcrossReaders() throws Exception {
        Map<Integer, List<StarRocksSourceSplit>> assignments = new HashMap<>();
        SourceSplitEnumerator.Context<StarRocksSourceSplit> context = createContext(4, assignments);
        StartRocksSourceSplitEnumerator enumerator =
                new StartRocksSourceSplitEnumerator(
                        context, new SourceConfig(ReadonlyConfig.fromMap(configMap())));

        Method addPendingSplit =
                StartRocksSourceSplitEnumerator.class.getDeclaredMethod(
                        "addPendingSplit", java.util.Collection.class);
        addPendingSplit.setAccessible(true);
        addPendingSplit.invoke(enumerator, buildSplits(10));

        StarRocksSourceState state = enumerator.snapshotState(1L);
        Map<Integer, List<StarRocksSourceSplit>> pendingSplits = state.getPendingSplit();

        Assertions.assertEquals(4, pendingSplits.size());
        Assertions.assertEquals(3, pendingSplits.get(0).size());
        Assertions.assertEquals(3, pendingSplits.get(1).size());
        Assertions.assertEquals(2, pendingSplits.get(2).size());
        Assertions.assertEquals(2, pendingSplits.get(3).size());
    }

    @Test
    public void shouldBalanceSingleSplitTablesAcrossReadersInRun() {
        Map<Integer, List<StarRocksSourceSplit>> assignments = new HashMap<>();
        SourceSplitEnumerator.Context<StarRocksSourceSplit> context = createContext(3, assignments);
        StartRocksSourceSplitEnumerator enumerator =
                spy(
                        new StartRocksSourceSplitEnumerator(
                                context,
                                new SourceConfig(ReadonlyConfig.fromMap(configMap())),
                                new StarRocksSourceState(
                                        new HashMap<>(),
                                        new ConcurrentLinkedQueue<>(
                                                new ArrayList<String>() {
                                                    {
                                                        add("table_0");
                                                        add("table_1");
                                                        add("table_2");
                                                    }
                                                }),
                                        0)));

        doReturn(Collections.singletonList(buildSplit("split-0")))
                .when(enumerator)
                .getStarRocksSourceSplit("table_0");
        doReturn(Collections.singletonList(buildSplit("split-1")))
                .when(enumerator)
                .getStarRocksSourceSplit("table_1");
        doReturn(Collections.singletonList(buildSplit("split-2")))
                .when(enumerator)
                .getStarRocksSourceSplit("table_2");

        enumerator.run();

        Assertions.assertEquals(1, getAssignedSplitCount(assignments, 0));
        Assertions.assertEquals(1, getAssignedSplitCount(assignments, 1));
        Assertions.assertEquals(1, getAssignedSplitCount(assignments, 2));
    }

    @Test
    public void shouldReassignReturnedSplitsToOriginalReader() {
        Map<Integer, List<StarRocksSourceSplit>> assignments = new HashMap<>();
        SourceSplitEnumerator.Context<StarRocksSourceSplit> context = createContext(3, assignments);
        StartRocksSourceSplitEnumerator enumerator =
                new StartRocksSourceSplitEnumerator(
                        context, new SourceConfig(ReadonlyConfig.fromMap(configMap())));

        enumerator.addSplitsBack(buildSplits(3), 2);

        Assertions.assertEquals(0, getAssignedSplitCount(assignments, 0));
        Assertions.assertEquals(0, getAssignedSplitCount(assignments, 1));
        Assertions.assertEquals(3, getAssignedSplitCount(assignments, 2));

        StarRocksSourceState state = enumerator.snapshotState(1L);
        Assertions.assertTrue(state.getPendingSplit().isEmpty());
    }

    @Test
    public void shouldContinueRoundRobinAfterRestore() {
        Map<Integer, List<StarRocksSourceSplit>> assignments = new HashMap<>();
        SourceSplitEnumerator.Context<StarRocksSourceSplit> context = createContext(3, assignments);
        String remainingTable = "table_after_restore";
        StartRocksSourceSplitEnumerator enumerator =
                spy(
                        new StartRocksSourceSplitEnumerator(
                                context,
                                new SourceConfig(ReadonlyConfig.fromMap(configMap())),
                                new StarRocksSourceState(
                                        new HashMap<>(),
                                        new ConcurrentLinkedQueue<>(
                                                Collections.singletonList(remainingTable)),
                                        1)));

        doReturn(Collections.singletonList(buildSplit("split-after-restore")))
                .when(enumerator)
                .getStarRocksSourceSplit(remainingTable);

        enumerator.run();

        Assertions.assertEquals(0, getAssignedSplitCount(assignments, 0));
        Assertions.assertEquals(1, getAssignedSplitCount(assignments, 1));
        Assertions.assertEquals(0, getAssignedSplitCount(assignments, 2));
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    public void shouldRestoreOnlyUndeliveredSplitsAfterAssignmentFailure(int failedReader) {
        Map<String, Object> options = configMap();
        options.remove("table_list");
        options.put("schema", Map.of("fields", Map.of("id", "INT")));
        SourceConfig config = new SourceConfig(ReadonlyConfig.fromMap(options));
        List<StarRocksSourceSplit> splits = buildSplits(6);
        Map<Integer, List<StarRocksSourceSplit>> expected = new HashMap<>();
        for (int reader = 0; reader < 3; reader++) {
            expected.put(reader, List.of(splits.get(reader), splits.get(reader + 3)));
        }

        Map<Integer, List<StarRocksSourceSplit>> assignments = new HashMap<>();
        SourceSplitEnumerator.Context<StarRocksSourceSplit> context = createContext(3, assignments);
        RuntimeException failure = new IllegalStateException("Split assignment failed");
        doThrow(failure).when(context).assignSplit(failedReader, expected.get(failedReader));
        StartRocksSourceSplitEnumerator enumerator =
                spy(new StartRocksSourceSplitEnumerator(context, config));
        doReturn(splits).when(enumerator).getStarRocksSourceSplit("test_table");

        Assertions.assertSame(
                failure, Assertions.assertThrows(RuntimeException.class, enumerator::run));
        verify(context, never()).signalNoMoreSplits(anyInt());
        StarRocksSourceState checkpoint = enumerator.snapshotState(1L);
        Map<Integer, List<StarRocksSourceSplit>> pending = new HashMap<>(expected);
        for (int reader = 0; reader < failedReader; reader++) {
            Assertions.assertEquals(pending.remove(reader), assignments.get(reader));
        }
        Assertions.assertEquals(failedReader, assignments.size());
        Assertions.assertEquals(pending, checkpoint.getPendingSplit());

        SourceSplitEnumerator.Context<StarRocksSourceSplit> restoredContext =
                createContext(3, assignments);
        StartRocksSourceSplitEnumerator restored =
                spy(new StartRocksSourceSplitEnumerator(restoredContext, config, checkpoint));
        doReturn(splits).when(restored).getStarRocksSourceSplit("test_table");
        restored.run();

        verify(restored, never()).getStarRocksSourceSplit("test_table");
        Assertions.assertEquals(expected, assignments);
        Assertions.assertTrue(restored.snapshotState(2L).getPendingSplit().isEmpty());
        for (int reader = 0; reader < 3; reader++) {
            verify(restoredContext).signalNoMoreSplits(reader);
        }
    }

    @Test
    public void shouldKeepReturnedSplitsPendingUntilReaderRegistrationSucceeds() {
        SourceSplitEnumerator.Context<StarRocksSourceSplit> context =
                createContext(2, new HashMap<>());
        StartRocksSourceSplitEnumerator enumerator =
                new StartRocksSourceSplitEnumerator(
                        context, new SourceConfig(ReadonlyConfig.fromMap(configMap())));
        List<StarRocksSourceSplit> returned = buildSplits(2);
        RuntimeException failure = new IllegalStateException("Split reassignment failed");
        doThrow(failure).doThrow(failure).doNothing().when(context).assignSplit(1, returned);

        Assertions.assertSame(
                failure,
                Assertions.assertThrows(
                        RuntimeException.class, () -> enumerator.addSplitsBack(returned, 1)));
        Assertions.assertEquals(
                Map.of(1, returned), enumerator.snapshotState(1L).getPendingSplit());
        Assertions.assertSame(
                failure,
                Assertions.assertThrows(
                        RuntimeException.class, () -> enumerator.registerReader(1)));
        Assertions.assertEquals(
                Map.of(1, returned), enumerator.snapshotState(2L).getPendingSplit());
        verify(context, never()).signalNoMoreSplits(anyInt());

        enumerator.registerReader(1);
        Assertions.assertTrue(enumerator.snapshotState(3L).getPendingSplit().isEmpty());
        enumerator.run();
        verify(context, times(3)).assignSplit(1, returned);
        verify(context).signalNoMoreSplits(0);
        verify(context).signalNoMoreSplits(1);
    }

    @Test
    public void shouldDeferReturnedSplitsUntilReaderRegisters() {
        Map<Integer, List<StarRocksSourceSplit>> assignments = new HashMap<>();
        SourceSplitEnumerator.Context<StarRocksSourceSplit> context = createContext(2, assignments);
        when(context.registeredReaders()).thenReturn(Set.of(0));
        StartRocksSourceSplitEnumerator enumerator =
                new StartRocksSourceSplitEnumerator(
                        context, new SourceConfig(ReadonlyConfig.fromMap(configMap())));
        List<StarRocksSourceSplit> returned = buildSplits(2);

        enumerator.addSplitsBack(returned, 1);

        verify(context, never()).assignSplit(anyInt(), anyList());
        Assertions.assertEquals(
                Map.of(1, returned), enumerator.snapshotState(1L).getPendingSplit());

        when(context.registeredReaders()).thenReturn(createReaders(2));
        enumerator.registerReader(1);

        verify(context).assignSplit(1, returned);
        Assertions.assertEquals(Map.of(1, returned), assignments);
        Assertions.assertTrue(enumerator.snapshotState(2L).getPendingSplit().isEmpty());
    }

    private Map<String, Object> configMap() {
        Map<String, Object> config = new HashMap<>();
        config.put("nodeUrls", Collections.singletonList("localhost:8030"));
        config.put("username", "root");
        config.put("password", "");
        config.put("database", "test_db");
        config.put("table", "test_table");
        config.put("table_list", Collections.emptyList());
        return config;
    }

    private List<StarRocksSourceSplit> buildSplits(int size) {
        List<StarRocksSourceSplit> splits = new ArrayList<>();
        for (int i = 0; i < size; i++) {
            splits.add(buildSplit("split-" + i));
        }
        return splits;
    }

    private StarRocksSourceSplit buildSplit(String splitId) {
        return new StarRocksSourceSplit(null, splitId);
    }

    private SourceSplitEnumerator.Context<StarRocksSourceSplit> createContext(
            int parallelism, Map<Integer, List<StarRocksSourceSplit>> assignments) {
        @SuppressWarnings("unchecked")
        SourceSplitEnumerator.Context<StarRocksSourceSplit> context =
                mock(SourceSplitEnumerator.Context.class);
        when(context.currentParallelism()).thenReturn(parallelism);
        when(context.registeredReaders()).thenReturn(createReaders(parallelism));
        doAnswer(
                        invocation -> {
                            int subtaskId = invocation.getArgument(0);
                            List<StarRocksSourceSplit> splits = invocation.getArgument(1);
                            assignments
                                    .computeIfAbsent(subtaskId, ignored -> new ArrayList<>())
                                    .addAll(splits);
                            return null;
                        })
                .when(context)
                .assignSplit(anyInt(), anyList());
        return context;
    }

    private Set<Integer> createReaders(int parallelism) {
        Set<Integer> readers = new java.util.LinkedHashSet<>();
        for (int i = 0; i < parallelism; i++) {
            readers.add(i);
        }
        return readers;
    }

    private int getAssignedSplitCount(
            Map<Integer, List<StarRocksSourceSplit>> assignments, int subtaskId) {
        return assignments.getOrDefault(subtaskId, Collections.emptyList()).size();
    }
}
