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

package org.apache.seatunnel.connectors.seatunnel.hudi.source;

import org.apache.seatunnel.api.source.SourceSplitEnumerator;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Callable;

class HudiSourceSplitEnumeratorTest {

    private static final HudiSourceSplit FIRST = new HudiSourceSplit("a.parquet", 0, "schema");
    private static final HudiSourceSplit SECOND = new HudiSourceSplit("b.parquet", 1, "schema");
    private static final HudiSourceSplit THIRD = new HudiSourceSplit("c.parquet", 2, "schema");
    private static final HudiSourceState INITIAL_STATE =
            new HudiSourceState("001", "schema", Collections.emptyList(), false);

    private final Set<Integer> readers = new HashSet<>();
    private SourceSplitEnumerator.Context<HudiSourceSplit> context;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        context = Mockito.mock(SourceSplitEnumerator.Context.class);
        Mockito.when(context.currentParallelism()).thenReturn(2);
        Mockito.when(context.registeredReaders()).thenReturn(readers);
    }

    @Test
    void shouldAssignEverySplitToItsReaderAndFinish() throws Exception {
        readers.addAll(Arrays.asList(0, 1));
        HudiSourceSplitEnumerator enumerator =
                new HudiSourceSplitEnumerator(
                        context, () -> Arrays.asList(FIRST, SECOND, THIRD), INITIAL_STATE);

        enumerator.run();

        Mockito.verify(context).assignSplit(0, Arrays.asList(FIRST, THIRD));
        Mockito.verify(context).assignSplit(1, Collections.singletonList(SECOND));
        Mockito.verify(context).signalNoMoreSplits(0);
        Mockito.verify(context).signalNoMoreSplits(1);
        Assertions.assertEquals(0, enumerator.currentUnassignedSplitSize());
    }

    @Test
    void shouldKeepSplitsOfMissingReaderUntilItRegisters() throws Exception {
        readers.add(0);
        HudiSourceSplitEnumerator enumerator =
                new HudiSourceSplitEnumerator(
                        context, () -> Arrays.asList(FIRST, SECOND), INITIAL_STATE);

        // Spark runs one enumerator per subtask, which only sees its own reader.
        enumerator.run();

        Mockito.verify(context).assignSplit(0, Collections.singletonList(FIRST));
        Assertions.assertEquals(
                Collections.singletonList(SECOND), enumerator.snapshotState(1L).getPendingSplits());

        readers.add(1);
        enumerator.registerReader(1);

        Mockito.verify(context).assignSplit(1, Collections.singletonList(SECOND));
    }

    @Test
    void shouldReassignReturnedSplits() throws Exception {
        readers.addAll(Arrays.asList(0, 1));
        HudiSourceSplitEnumerator enumerator =
                new HudiSourceSplitEnumerator(
                        context, () -> Arrays.asList(FIRST, SECOND), INITIAL_STATE);
        enumerator.run();

        readers.remove(1);
        enumerator.addSplitsBack(Collections.singletonList(SECOND), 1);
        Assertions.assertEquals(1, enumerator.currentUnassignedSplitSize());
        readers.add(1);
        enumerator.registerReader(1);

        Mockito.verify(context, Mockito.times(2)).assignSplit(1, Collections.singletonList(SECOND));
        Assertions.assertEquals(0, enumerator.currentUnassignedSplitSize());
    }

    @Test
    void shouldNotPlanAgainAfterRestore() throws Exception {
        readers.addAll(Arrays.asList(0, 1));
        HudiSourceState state =
                new HudiSourceState("001", "schema", Collections.singletonList(SECOND), true);
        List<String> plans = new ArrayList<>();
        Callable<List<HudiSourceSplit>> planner =
                () -> {
                    plans.add("planned");
                    return Arrays.asList(FIRST, SECOND);
                };

        HudiSourceSplitEnumerator enumerator =
                new HudiSourceSplitEnumerator(context, planner, state);
        enumerator.run();

        Assertions.assertTrue(plans.isEmpty());
        Mockito.verify(context).assignSplit(1, Collections.singletonList(SECOND));
        Mockito.verify(context, Mockito.never()).assignSplit(Mockito.eq(0), Mockito.anyList());
        Mockito.verify(context).signalNoMoreSplits(0);
        Mockito.verify(context).signalNoMoreSplits(1);
        HudiSourceState saved = enumerator.snapshotState(1L);
        Assertions.assertEquals("001", saved.getInstant());
        Assertions.assertEquals("schema", saved.getSchemaFingerprint());
    }
}
