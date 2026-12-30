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

package org.apache.seatunnel.connectors.seatunnel.amazondocumentdb.source;

import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.event.EventListener;
import org.apache.seatunnel.api.source.SourceEvent;
import org.apache.seatunnel.api.source.SourceSplitEnumerator;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class AmazonDocumentDBSourceSplitEnumeratorTest {

    @Test
    public void testAssignsOneSplitAndSignalsAllReaders() throws Exception {
        Set<Integer> readers = new HashSet<>(Arrays.asList(0, 1));
        RecordingContext context = new RecordingContext(2, readers);
        AmazonDocumentDBSourceSplitEnumerator enumerator =
                new AmazonDocumentDBSourceSplitEnumerator(
                        context, null, "{\"status\": \"OPEN\"}", "{\"status\": 1}");

        try {
            enumerator.run();
        } finally {
            enumerator.close();
        }

        Assertions.assertEquals(1, context.assignedSplits.get(0).size());
        Assertions.assertEquals("0", context.assignedSplits.get(0).get(0).splitId());
        Assertions.assertEquals(
                "{\"status\": \"OPEN\"}", context.assignedSplits.get(0).get(0).getMatchQuery());
        Assertions.assertTrue(
                context.assignedSplits.getOrDefault(1, Collections.emptyList()).isEmpty());
        Assertions.assertEquals(readers, context.noMoreSplitReaders);
    }

    @Test
    public void testFailedAssignmentCanBeRetriedWithoutEnumeratingAgain() {
        RecordingContext context = new RecordingContext(1, Collections.singleton(0));
        AmazonDocumentDBSourceSplitEnumerator enumerator =
                new AmazonDocumentDBSourceSplitEnumerator(
                        context, null, "{\"score\": 20}", "{\"score\": 1}");
        context.assignmentFailure = new IllegalStateException("Split delivery failed");

        Assertions.assertSame(
                context.assignmentFailure,
                Assertions.assertThrows(IllegalStateException.class, enumerator::run));
        Assertions.assertTrue(context.noMoreSplitReaders.isEmpty());
        Assertions.assertEquals(1, enumerator.currentUnassignedSplitSize());
        AmazonDocumentDBSourceState state = enumerator.snapshotState(1L);
        Assertions.assertFalse(state.isShouldEnumerate());

        context.assignmentFailure = null;
        enumerator.run();

        Assertions.assertEquals(0, enumerator.currentUnassignedSplitSize());
        Assertions.assertEquals(1, context.assignedSplits.get(0).size());
        Assertions.assertTrue(context.noMoreSplitReaders.contains(0));
        List<AmazonDocumentDBSourceSplit> saved = state.getPendingSplits().get(0);
        Assertions.assertEquals(1, saved.size());
        Assertions.assertEquals("{\"score\": 20}", saved.get(0).getMatchQuery());
        Assertions.assertEquals("{\"score\": 1}", saved.get(0).getProjection());
    }

    @Test
    public void testFailedReassignmentStaysPendingUntilRegistrationSucceeds() {
        RecordingContext context = new RecordingContext(1, Collections.singleton(0));
        AmazonDocumentDBSourceSplitEnumerator enumerator =
                new AmazonDocumentDBSourceSplitEnumerator(
                        context,
                        new AmazonDocumentDBSourceState(false, Collections.emptyMap()),
                        "{}",
                        null);
        AmazonDocumentDBSourceSplit split = new AmazonDocumentDBSourceSplit(0, "{}", null);
        context.assignmentFailure = new IllegalStateException("Split delivery failed");

        Assertions.assertSame(
                context.assignmentFailure,
                Assertions.assertThrows(
                        IllegalStateException.class,
                        () -> enumerator.addSplitsBack(Collections.singletonList(split), 0)));
        Assertions.assertSame(
                context.assignmentFailure,
                Assertions.assertThrows(
                        IllegalStateException.class, () -> enumerator.registerReader(0)));
        Assertions.assertEquals(1, enumerator.currentUnassignedSplitSize());
        Assertions.assertTrue(context.noMoreSplitReaders.isEmpty());

        context.assignmentFailure = null;
        enumerator.registerReader(0);

        Assertions.assertEquals(Collections.singletonList(split), context.assignedSplits.get(0));
        Assertions.assertTrue(context.noMoreSplitReaders.contains(0));
        Assertions.assertEquals(0, enumerator.currentUnassignedSplitSize());
    }

    @Test
    public void testRestoredReaderAndEnumeratorDoNotAssignTheSameSplitTwice() {
        AmazonDocumentDBSourceSplit split = new AmazonDocumentDBSourceSplit(0, "{}", null);
        AmazonDocumentDBSourceState state =
                new AmazonDocumentDBSourceState(
                        false, Collections.singletonMap(0, Collections.singletonList(split)));
        RecordingContext context = new RecordingContext(1, Collections.emptySet());
        AmazonDocumentDBSourceSplitEnumerator restored =
                new AmazonDocumentDBSourceSplitEnumerator(context, state, "{}", null);

        // When the acknowledgement is lost, both checkpoints can contain the same split.
        restored.addSplitsBack(Collections.singletonList(split.copy()), 0);
        context.registerReader(0);
        restored.registerReader(0);
        restored.run();

        Assertions.assertEquals(1, context.assignedSplits.get(0).size());
        Assertions.assertEquals("0", context.assignedSplits.get(0).get(0).splitId());
        Assertions.assertEquals(0, restored.currentUnassignedSplitSize());
    }

    @Test
    public void testRestoresWithoutCreatingAnotherSplit() {
        Map<Integer, List<AmazonDocumentDBSourceSplit>> pendingSplits = new HashMap<>();
        pendingSplits.put(
                0,
                Collections.singletonList(
                        new AmazonDocumentDBSourceSplit(0, "{\"restored\": true}", null)));
        AmazonDocumentDBSourceState state = new AmazonDocumentDBSourceState(false, pendingSplits);
        RecordingContext context = new RecordingContext(1, Collections.singleton(0));
        AmazonDocumentDBSourceSplitEnumerator enumerator =
                new AmazonDocumentDBSourceSplitEnumerator(context, state, "{}", null);

        enumerator.run();

        Assertions.assertEquals(1, context.assignedSplits.get(0).size());
        Assertions.assertEquals(
                "{\"restored\": true}", context.assignedSplits.get(0).get(0).getMatchQuery());
        Assertions.assertEquals(0, enumerator.currentUnassignedSplitSize());
    }

    @Test
    public void testReaderRegisteredBeforeRunIsNotSignaledEarly() {
        RecordingContext context = new RecordingContext(1, Collections.singleton(0));
        AmazonDocumentDBSourceSplitEnumerator enumerator =
                new AmazonDocumentDBSourceSplitEnumerator(context, null, "{}", null);

        enumerator.registerReader(0);

        Assertions.assertTrue(context.noMoreSplitReaders.isEmpty());
        Assertions.assertTrue(context.assignedSplits.isEmpty());

        enumerator.run();

        Assertions.assertEquals(1, context.assignedSplits.get(0).size());
        Assertions.assertTrue(context.noMoreSplitReaders.contains(0));
    }

    @Test
    public void testReaderRegisteredAfterRunIsSignaledImmediately() {
        RecordingContext context = new RecordingContext(2, Collections.singleton(0));
        AmazonDocumentDBSourceSplitEnumerator enumerator =
                new AmazonDocumentDBSourceSplitEnumerator(context, null, "{}", null);

        enumerator.run();
        context.registerReader(1);
        enumerator.registerReader(1);

        Assertions.assertTrue(context.noMoreSplitReaders.contains(1));
        Assertions.assertTrue(
                context.assignedSplits.getOrDefault(1, Collections.emptyList()).isEmpty());
    }

    @Test
    public void testReturnedSplitWaitsForReaderRegistration() {
        AmazonDocumentDBSourceState state =
                new AmazonDocumentDBSourceState(false, Collections.emptyMap());
        RecordingContext context = new RecordingContext(1, Collections.emptySet());
        AmazonDocumentDBSourceSplitEnumerator enumerator =
                new AmazonDocumentDBSourceSplitEnumerator(context, state, "{}", null);
        AmazonDocumentDBSourceSplit returnedSplit =
                new AmazonDocumentDBSourceSplit(0, "{\"retry\": true}", null);

        enumerator.addSplitsBack(Collections.singletonList(returnedSplit), 0);

        Assertions.assertEquals(1, enumerator.currentUnassignedSplitSize());
        Assertions.assertTrue(context.assignedSplits.isEmpty());
        Assertions.assertTrue(context.noMoreSplitReaders.isEmpty());

        context.registerReader(0);
        enumerator.registerReader(0);

        Assertions.assertEquals(
                "{\"retry\": true}", context.assignedSplits.get(0).get(0).getMatchQuery());
        Assertions.assertEquals(0, enumerator.currentUnassignedSplitSize());
        Assertions.assertTrue(context.noMoreSplitReaders.contains(0));
    }

    @Test
    public void testSplitOwnerRoutesSplitIdsByBucketIndex() {
        RecordingContext context = new RecordingContext(3, new HashSet<>(Arrays.asList(0, 1, 2)));
        AmazonDocumentDBSourceSplitEnumerator enumerator =
                new AmazonDocumentDBSourceSplitEnumerator(context, null, "{}", null);
        // bucketIndex(4, 3) is 1 and bucketIndex(5, 3) is 2, so two splits handed back together
        // are owned by different readers.
        enumerator.addSplitsBack(
                Arrays.asList(
                        new AmazonDocumentDBSourceSplit(4, "{}", null),
                        new AmazonDocumentDBSourceSplit(5, "{}", null)),
                0);

        enumerator.registerReader(1);
        enumerator.registerReader(2);

        Assertions.assertEquals(1, context.assignedSplits.get(1).size());
        Assertions.assertEquals("4", context.assignedSplits.get(1).get(0).splitId());
        Assertions.assertEquals(1, context.assignedSplits.get(2).size());
        Assertions.assertEquals("5", context.assignedSplits.get(2).get(0).splitId());
    }

    @Test
    public void testSplitOwnerKeepsIntegerMinValueSplitIdInRange() {
        RecordingContext context = new RecordingContext(3, new HashSet<>(Arrays.asList(0, 1, 2)));
        AmazonDocumentDBSourceSplitEnumerator enumerator =
                new AmazonDocumentDBSourceSplitEnumerator(context, null, "{}", null);
        // Clearing the sign bit is what keeps this in range. Math.abs(Integer.MIN_VALUE) is
        // itself negative, so routing by absolute value would yield a negative owner index.
        enumerator.addSplitsBack(
                Collections.singletonList(
                        new AmazonDocumentDBSourceSplit(Integer.MIN_VALUE, "{}", null)),
                0);

        enumerator.registerReader(0);

        Assertions.assertEquals(1, context.assignedSplits.get(0).size());
        Assertions.assertEquals(
                String.valueOf(Integer.MIN_VALUE), context.assignedSplits.get(0).get(0).splitId());
    }

    private static class RecordingContext
            implements SourceSplitEnumerator.Context<AmazonDocumentDBSourceSplit> {

        private final int parallelism;
        private final Set<Integer> registeredReaders;
        private final Map<Integer, List<AmazonDocumentDBSourceSplit>> assignedSplits =
                new HashMap<>();
        private final Set<Integer> noMoreSplitReaders = new HashSet<>();
        private RuntimeException assignmentFailure;

        private RecordingContext(int parallelism, Set<Integer> registeredReaders) {
            this.parallelism = parallelism;
            this.registeredReaders = new HashSet<>(registeredReaders);
        }

        private void registerReader(int subtaskId) {
            registeredReaders.add(subtaskId);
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
        public void assignSplit(int subtaskId, List<AmazonDocumentDBSourceSplit> splits) {
            if (assignmentFailure != null) {
                throw assignmentFailure;
            }
            assignedSplits.computeIfAbsent(subtaskId, ignored -> new ArrayList<>()).addAll(splits);
        }

        @Override
        public void signalNoMoreSplits(int subtask) {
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
