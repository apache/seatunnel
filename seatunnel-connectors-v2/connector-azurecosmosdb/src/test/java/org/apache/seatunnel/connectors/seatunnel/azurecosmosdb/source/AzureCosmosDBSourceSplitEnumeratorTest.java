/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.seatunnel.connectors.seatunnel.azurecosmosdb.source;

import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.event.EventListener;
import org.apache.seatunnel.api.source.SourceEvent;
import org.apache.seatunnel.api.source.SourceSplitEnumerator;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import lombok.SneakyThrows;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class AzureCosmosDBSourceSplitEnumeratorTest {

    @Test
    public void testEnumeratorAssignsSingleSplit() throws Exception {
        Set<Integer> readers = new HashSet<>();
        RecordingContext context = new RecordingContext(2, readers);
        AzureCosmosDBSourceSplitEnumerator enumerator =
                new AzureCosmosDBSourceSplitEnumerator(context, null);

        try {
            readers.add(0);
            enumerator.registerReader(0);
            readers.add(1);
            enumerator.registerReader(1);
            Assertions.assertTrue(context.assignedSplits.isEmpty());
            Assertions.assertTrue(context.noMoreSplitReaders.isEmpty());
            enumerator.run();
        } finally {
            enumerator.close();
        }

        Assertions.assertEquals(1, context.assignedSplits.get(0).size());
        Assertions.assertEquals("0", context.assignedSplits.get(0).get(0).splitId());
        Assertions.assertTrue(
                context.assignedSplits.getOrDefault(1, Collections.emptyList()).isEmpty());
        Assertions.assertEquals(readers, new HashSet<>(context.noMoreSplitReaders));
        Assertions.assertEquals(readers.size(), context.noMoreSplitReaders.size());
    }

    @Test
    public void testLegacyPendingScanTakesPrecedenceOverEnumeration() throws Exception {
        RecordingContext context = new RecordingContext(1, Collections.singleton(0));
        AzureCosmosDBSourceState checkpoint =
                new AzureCosmosDBSourceState(
                        true,
                        Collections.singletonMap(
                                0,
                                Collections.singletonList(
                                        new AzureCosmosDBSourceSplit(0, "token-1"))));
        try (AzureCosmosDBSourceSplitEnumerator restored =
                new AzureCosmosDBSourceSplitEnumerator(context, checkpoint)) {
            restored.registerReader(0);
            restored.run();
            Assertions.assertEquals(1, context.assignedSplits.get(0).size());
            Assertions.assertEquals(
                    "token-1", context.assignedSplits.get(0).get(0).getContinuationToken());
        }
    }

    @Test
    public void testDirectRestoreOnAnotherReaderRetriesOwnerCompletion() throws Exception {
        RecordingContext context = new RecordingContext(2, Set.of(0, 1));
        AzureCosmosDBSourceState checkpoint;
        try (AzureCosmosDBSourceSplitEnumerator original =
                new AzureCosmosDBSourceSplitEnumerator(context, null)) {
            original.run();
            checkpoint = original.snapshotState(1L);
        }
        RecordingContext restoredContext = new RecordingContext(2, Set.of(0, 1));
        try (AzureCosmosDBSourceSplitEnumerator restored =
                new AzureCosmosDBSourceSplitEnumerator(restoredContext, checkpoint)) {
            restored.run();
            Assertions.assertEquals(
                    Collections.singletonList(1), restoredContext.noMoreSplitReaders);
            restoredContext.failNextSignal = true;
            Assertions.assertThrows(
                    IllegalStateException.class, () -> restored.handleSplitRequest(1));
            restored.handleSplitRequest(1);
            restored.run();
            Assertions.assertEquals(Arrays.asList(1, 0), restoredContext.noMoreSplitReaders);
            Assertions.assertTrue(restoredContext.assignedSplits.isEmpty());
        }
    }

    @Test
    public void testFailedInitialAssignmentIsDeliveredOnRestore() throws Exception {
        RecordingContext context = new RecordingContext(1, Collections.singleton(0));
        context.failNextAssignmentTo = 0;
        AzureCosmosDBSourceState checkpoint;
        try (AzureCosmosDBSourceSplitEnumerator enumerator =
                new AzureCosmosDBSourceSplitEnumerator(context, null)) {
            Assertions.assertSame(
                    context.failure,
                    Assertions.assertThrows(IllegalStateException.class, enumerator::run)
                            .getCause());
            Assertions.assertTrue(context.noMoreSplitReaders.isEmpty());
            checkpoint = enumerator.snapshotState(1L);
            Assertions.assertFalse(checkpoint.isShouldEnumerate());
            Assertions.assertEquals(1, checkpoint.getPendingSplits().get(0).size());
        }

        try (AzureCosmosDBSourceSplitEnumerator restored =
                new AzureCosmosDBSourceSplitEnumerator(context, checkpoint)) {
            restored.run();
            Assertions.assertEquals(0, restored.currentUnassignedSplitSize());
        }
        Assertions.assertEquals(1, context.assignedSplits.get(0).size());
        Assertions.assertEquals("0", context.assignedSplits.get(0).get(0).splitId());
        Assertions.assertEquals(Collections.singletonList(0), context.noMoreSplitReaders);
    }

    @Test
    public void testRetrySkipsPreviouslyAssignedSplits() throws Exception {
        RecordingContext context =
                new RecordingContext(2, new LinkedHashSet<>(Arrays.asList(0, 1)));
        context.failNextAssignmentTo = 1;
        // Zeta can rethrow a checked exception from the split serializer.
        context.failure = new IOException("Split serialization failed");
        Map<Integer, List<AzureCosmosDBSourceSplit>> pending = new HashMap<>();
        pending.put(0, Collections.singletonList(new AzureCosmosDBSourceSplit(0)));
        pending.put(1, Collections.singletonList(new AzureCosmosDBSourceSplit(3, "token-1")));
        try (AzureCosmosDBSourceSplitEnumerator enumerator =
                new AzureCosmosDBSourceSplitEnumerator(
                        context, new AzureCosmosDBSourceState(false, pending))) {
            IllegalStateException failure =
                    Assertions.assertThrows(IllegalStateException.class, enumerator::run);
            Assertions.assertSame(context.failure, failure.getCause());
            Assertions.assertTrue(failure.getMessage().contains("reader 1"));
            Assertions.assertTrue(failure.getMessage().contains("splits [3]"));
            Assertions.assertFalse(failure.getMessage().contains("token-1"));
            Assertions.assertEquals(Collections.singletonList(0), context.noMoreSplitReaders);
            AzureCosmosDBSourceState checkpoint = enumerator.snapshotState(1L);
            Assertions.assertEquals(
                    Collections.singleton(1), checkpoint.getPendingSplits().keySet());
            enumerator.registerReader(1);
            Assertions.assertEquals(0, enumerator.currentUnassignedSplitSize());
            Assertions.assertEquals(1, checkpoint.getPendingSplits().get(1).size());
        }
        Assertions.assertEquals(1, context.assignedSplits.get(0).size());
        Assertions.assertEquals(1, context.assignedSplits.get(1).size());
        Assertions.assertEquals(Arrays.asList(0, 1), context.noMoreSplitReaders);
    }

    @Test
    public void testReturnedSplitSurvivesAssignmentAndRegistrationFailures() throws Exception {
        RecordingContext context = new RecordingContext(1, Collections.singleton(0));
        AzureCosmosDBSourceSplit split = new AzureCosmosDBSourceSplit(0, "token-1");
        try (AzureCosmosDBSourceSplitEnumerator enumerator =
                new AzureCosmosDBSourceSplitEnumerator(context, null)) {
            context.failNextAssignmentTo = 0;
            Assertions.assertSame(
                    context.failure,
                    Assertions.assertThrows(
                                    IllegalStateException.class,
                                    () ->
                                            enumerator.addSplitsBack(
                                                    Collections.singletonList(split), 0))
                            .getCause());
            context.failNextAssignmentTo = 0;
            Assertions.assertSame(
                    context.failure,
                    Assertions.assertThrows(
                                    IllegalStateException.class, () -> enumerator.registerReader(0))
                            .getCause());
            Assertions.assertTrue(context.noMoreSplitReaders.isEmpty());
            AzureCosmosDBSourceState checkpoint = enumerator.snapshotState(1L);
            Assertions.assertEquals(1, checkpoint.getPendingSplits().get(0).size());
            enumerator.addSplitsBack(Collections.singletonList(split), 0);
            enumerator.run();
            Assertions.assertEquals(0, enumerator.currentUnassignedSplitSize());
            Assertions.assertEquals(1, context.assignedSplits.get(0).size());
            AzureCosmosDBSourceSplit delivered = context.assignedSplits.get(0).get(0);
            Assertions.assertEquals("token-1", delivered.getContinuationToken());
            delivered.setContinuationToken("token-2");
            Assertions.assertEquals(
                    "token-1", checkpoint.getPendingSplits().get(0).get(0).getContinuationToken());
            Assertions.assertEquals(Collections.singletonList(0), context.noMoreSplitReaders);
        }
    }

    @Test
    public void testReturnedSplitWaitsForReaderRegistration() throws Exception {
        RecordingContext context = new RecordingContext(2, new HashSet<>());
        try (AzureCosmosDBSourceSplitEnumerator enumerator =
                new AzureCosmosDBSourceSplitEnumerator(
                        context, new AzureCosmosDBSourceState(false, Collections.emptyMap()))) {
            AzureCosmosDBSourceSplit split = new AzureCosmosDBSourceSplit(0, "token-1");
            enumerator.addSplitsBack(Collections.singletonList(split), 0);
            context.registeredReaders.add(1);
            enumerator.registerReader(1);
            Assertions.assertTrue(context.assignedSplits.isEmpty());
            Assertions.assertTrue(context.noMoreSplitReaders.isEmpty());
            context.registeredReaders.add(0);
            enumerator.registerReader(0);
            Assertions.assertEquals(
                    "token-1", context.assignedSplits.get(0).get(0).getContinuationToken());
            Assertions.assertEquals(Collections.singletonList(0), context.noMoreSplitReaders);
            enumerator.run();
            Assertions.assertEquals(1, context.assignedSplits.get(0).size());
            Assertions.assertEquals(Arrays.asList(0, 1), context.noMoreSplitReaders);
        }
    }

    @Test
    public void testRedeliveryToRegisteredReaderDoesNotRepeatCompletionSignal() throws Exception {
        RecordingContext context = new RecordingContext(1, Collections.singleton(0));
        try (AzureCosmosDBSourceSplitEnumerator enumerator =
                new AzureCosmosDBSourceSplitEnumerator(context, null)) {
            enumerator.registerReader(0);
            enumerator.run();
            Assertions.assertEquals(Collections.singletonList(0), context.noMoreSplitReaders);

            AzureCosmosDBSourceSplit returned = new AzureCosmosDBSourceSplit(0, "token-1");
            enumerator.addSplitsBack(Collections.singletonList(returned), 0);
            Assertions.assertEquals(2, context.assignedSplits.get(0).size());
            Assertions.assertEquals(
                    "token-1", context.assignedSplits.get(0).get(1).getContinuationToken());
            Assertions.assertEquals(0, enumerator.currentUnassignedSplitSize());
            Assertions.assertEquals(Collections.singletonList(0), context.noMoreSplitReaders);
        }
    }

    @Test
    public void testRetryAfterFailedSignalDoesNotReassignSplit() throws Exception {
        RecordingContext context = new RecordingContext(1, Collections.singleton(0));
        try (AzureCosmosDBSourceSplitEnumerator enumerator =
                new AzureCosmosDBSourceSplitEnumerator(context, null)) {
            context.failNextSignal = true;
            IllegalStateException failure =
                    Assertions.assertThrows(IllegalStateException.class, enumerator::run);
            Assertions.assertSame(context.signalFailure, failure.getCause());
            Assertions.assertTrue(failure.getMessage().contains("no more splits"));
            Assertions.assertTrue(failure.getMessage().contains("reader 0"));
            Assertions.assertEquals(0, enumerator.currentUnassignedSplitSize());
            Assertions.assertTrue(context.noMoreSplitReaders.isEmpty());

            enumerator.run();
            Assertions.assertEquals(1, context.assignedSplits.get(0).size());
            Assertions.assertEquals(Collections.singletonList(0), context.noMoreSplitReaders);
        }
    }

    @Test
    public void testAddSplitsBackPreservesContinuationToken() throws Exception {
        RecordingContext context = new RecordingContext(1, Collections.singleton(0));
        AzureCosmosDBSourceSplitEnumerator enumerator =
                new AzureCosmosDBSourceSplitEnumerator(context, null);
        AzureCosmosDBSourceSplit restoredSplit = new AzureCosmosDBSourceSplit(0, "token-1");

        try {
            enumerator.addSplitsBack(Collections.singletonList(restoredSplit), 0);
        } finally {
            enumerator.close();
        }

        Assertions.assertEquals(
                "token-1", context.assignedSplits.get(0).get(0).getContinuationToken());
        Assertions.assertEquals(Collections.singletonList(0), context.noMoreSplitReaders);
    }

    @Test
    public void testSplitOwnerRoutesNonZeroSplitIdsByBucketIndex() throws Exception {
        RecordingContext context = new RecordingContext(3, new HashSet<>(Arrays.asList(0, 1, 2)));
        AzureCosmosDBSourceSplitEnumerator enumerator =
                new AzureCosmosDBSourceSplitEnumerator(context, null);
        // bucketIndex(4, 3) is 1 and bucketIndex(5, 3) is 2, so the two splits are owned by
        // different readers even though they are handed back to the enumerator together.
        AzureCosmosDBSourceSplit ownedByReaderOne = new AzureCosmosDBSourceSplit(4);
        AzureCosmosDBSourceSplit ownedByReaderTwo = new AzureCosmosDBSourceSplit(5);

        try {
            enumerator.addSplitsBack(Arrays.asList(ownedByReaderOne, ownedByReaderTwo), 1);
            enumerator.registerReader(2);
        } finally {
            enumerator.close();
        }

        Assertions.assertEquals(1, context.assignedSplits.get(1).size());
        Assertions.assertEquals("4", context.assignedSplits.get(1).get(0).splitId());
        Assertions.assertEquals(1, context.assignedSplits.get(2).size());
        Assertions.assertEquals("5", context.assignedSplits.get(2).get(0).splitId());
    }

    @Test
    public void testSplitOwnerKeepsIntegerMinValueSplitIdInRange() throws Exception {
        RecordingContext context = new RecordingContext(3, new HashSet<>(Arrays.asList(0, 1, 2)));
        AzureCosmosDBSourceSplitEnumerator enumerator =
                new AzureCosmosDBSourceSplitEnumerator(context, null);
        // Math.abs(Integer.MIN_VALUE) is itself negative, so a split id at the minimum value is
        // the input that would yield a negative owner index without the masking in HashUtils.
        AzureCosmosDBSourceSplit split = new AzureCosmosDBSourceSplit(Integer.MIN_VALUE);

        try {
            enumerator.addSplitsBack(Collections.singletonList(split), 0);
        } finally {
            enumerator.close();
        }

        context.assignedSplits.keySet().forEach(reader -> Assertions.assertTrue(reader >= 0));
        Assertions.assertEquals(1, context.assignedSplits.get(0).size());
        Assertions.assertEquals(
                String.valueOf(Integer.MIN_VALUE), context.assignedSplits.get(0).get(0).splitId());
    }

    private static class RecordingContext
            implements SourceSplitEnumerator.Context<AzureCosmosDBSourceSplit> {

        private final int parallelism;
        private final Set<Integer> registeredReaders;
        private final Map<Integer, List<AzureCosmosDBSourceSplit>> assignedSplits = new HashMap<>();
        private final List<Integer> noMoreSplitReaders = new ArrayList<>();
        private Exception failure = new IllegalStateException("Assignment failed");
        private final IOException signalFailure = new IOException("Completion signal failed");
        private int failNextAssignmentTo = -1;
        private boolean failNextSignal;

        private RecordingContext(int parallelism, Set<Integer> registeredReaders) {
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

        @Override
        @SneakyThrows
        public void assignSplit(int subtaskId, List<AzureCosmosDBSourceSplit> splits) {
            Assertions.assertTrue(
                    Thread.holdsLock(this), "Assignment must share Zeta's barrier lock");
            if (subtaskId == failNextAssignmentTo) {
                failNextAssignmentTo = -1;
                throw failure;
            }
            assignedSplits.computeIfAbsent(subtaskId, id -> new ArrayList<>()).addAll(splits);
        }

        @Override
        @SneakyThrows
        public void signalNoMoreSplits(int subtask) {
            if (failNextSignal) {
                failNextSignal = false;
                throw signalFailure;
            }
            noMoreSplitReaders.add(subtask);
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
