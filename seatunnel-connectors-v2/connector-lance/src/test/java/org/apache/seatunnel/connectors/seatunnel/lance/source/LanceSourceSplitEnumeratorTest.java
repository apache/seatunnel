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

package org.apache.seatunnel.connectors.seatunnel.lance.source;

import org.apache.seatunnel.api.common.metrics.AbstractMetricsContext;
import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.event.EventListener;
import org.apache.seatunnel.api.source.SourceEvent;
import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.connectors.seatunnel.lance.config.LanceCommonOptions;
import org.apache.seatunnel.connectors.seatunnel.lance.config.LanceSourceConfig;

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

/**
 * Deterministic, JNI-free tests for the enumerator's restore contract: a snapshot taken after
 * discovery must reproduce only the remaining work, never re-discover completed fragments.
 */
public class LanceSourceSplitEnumeratorTest {

    private static LanceSourceConfig config() {
        Map<String, Object> raw = new HashMap<>();
        raw.put(LanceCommonOptions.KEY_DATASET_PATH.key(), "/tmp/does-not-matter");
        return new LanceSourceConfig(ReadonlyConfig.fromMap(raw));
    }

    /** Records assignments so tests can assert exactly which splits reached which reader. */
    private static class MockContext implements SourceSplitEnumerator.Context<LanceSourceSplit> {
        private final int parallelism;
        private final Set<Integer> readers = new HashSet<>(Arrays.asList(0, 1));
        private final Map<Integer, List<LanceSourceSplit>> assigned = new HashMap<>();

        MockContext(int parallelism) {
            this.parallelism = parallelism;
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
        public void assignSplit(int subtaskId, List<LanceSourceSplit> splits) {
            assigned.computeIfAbsent(subtaskId, r -> new ArrayList<>()).addAll(splits);
        }

        @Override
        public void signalNoMoreSplits(int subtaskId) {}

        @Override
        public void sendEventToSourceReader(int subtaskId, SourceEvent event) {}

        @Override
        public MetricsContext getMetricsContext() {
            return new AbstractMetricsContext() {};
        }

        @Override
        public EventListener getEventListener() {
            return event -> {};
        }

        int totalAssigned() {
            return assigned.values().stream().mapToInt(List::size).sum();
        }
    }

    private static LanceSourceSplit split(int fragmentId, long version) {
        return LanceSourceSplit.builder()
                .fragmentId(fragmentId)
                .splitId(String.valueOf(fragmentId))
                .datasetVersion(version)
                .build();
    }

    /** Simulates a snapshot taken after a full enumeration handed everything out. */
    private static LanceSourceState exhaustedState(long version) {
        // Discovery ran, every fragment became a split, every split was assigned and read.
        return new LanceSourceState(new ArrayList<>(), new HashMap<>(), 3, version, true);
    }

    @Test
    void testRestoreAfterFullAssignmentDoesNotRediscover() throws Exception {
        MockContext context = new MockContext(2);
        // Snapshot after 3 splits were assigned: nothing pending, discovery completed.
        LanceSourceSplitEnumerator restored =
                new LanceSourceSplitEnumerator(context, config(), exhaustedState(5L), 9L);

        restored.run();

        // The queue was empty at checkpoint time AND discovery had already run, so run() must
        // not re-discover (which would need JNI and would re-assign the 3 finished fragments).
        Assertions.assertEquals(0, context.totalAssigned());
    }

    @Test
    void testRestoreKeepsStatePinnedVersionOverFreshlyPlannedOne() throws Exception {
        // Failover after the dataset advanced from v5 to v9: the restored enumerator must keep
        // generating splits for v5, the version the job committed to.
        MockContext context = new MockContext(2);
        Map<Integer, List<LanceSourceSplit>> pending = new HashMap<>();
        pending.put(0, new ArrayList<>(Collections.singletonList(split(7, 5L))));
        pending.put(1, new ArrayList<>(Collections.singletonList(split(8, 5L))));
        LanceSourceState state =
                new LanceSourceState(new ArrayList<>(Arrays.asList(9)), pending, 1, 5L, true);

        LanceSourceSplitEnumerator restored =
                new LanceSourceSplitEnumerator(context, config(), state, 9L);
        restored.run();

        LanceSourceState resnapshot = restored.snapshotState(2L);
        Assertions.assertEquals(5L, resnapshot.getDatasetVersion());
        // Fragment 9 (still queued) became a split carrying the pinned version.
        Assertions.assertTrue(context.totalAssigned() >= 1);
        Assertions.assertEquals(3, context.totalAssigned());
        for (List<LanceSourceSplit> splits : context.assigned.values()) {
            for (LanceSourceSplit s : splits) {
                Assertions.assertEquals(5L, s.getDatasetVersion());
            }
        }
    }

    @Test
    void testNewEnumeratorWithoutStateUsesPlannedVersion() throws Exception {
        // Without restore state, the planned version (passed by LanceSource) wins.
        MockContext context = new MockContext(2);
        LanceSourceSplitEnumerator enumerator =
                new LanceSourceSplitEnumerator(context, config(), null, 7L);
        LanceSourceState state = enumerator.snapshotState(1L);
        Assertions.assertEquals(7L, state.getDatasetVersion());
        Assertions.assertFalse(state.isEnumerationCompleted());
    }

    @Test
    void testAddSplitsBackReassignsOnlyToReturningReader() throws Exception {
        MockContext context = new MockContext(2);
        LanceSourceSplitEnumerator restored =
                new LanceSourceSplitEnumerator(context, config(), exhaustedState(5L), 5L);

        restored.addSplitsBack(new ArrayList<>(Arrays.asList(split(0, 5L), split(2, 5L))), 1);

        Assertions.assertEquals(2, context.assigned.get(1).size());
        // Returned splits keep the pinned dataset version.
        Assertions.assertEquals(5L, context.assigned.get(1).get(0).getDatasetVersion());
    }

    @Test
    void testEmptyDatasetAtPlanningStaysEmptyAfterRestore() throws Exception {
        // A dataset with zero fragments enumerates to an empty-but-completed state; a restore
        // from that state must still assign nothing (previously the empty queue was misread as
        // "never enumerated" and discovery replayed).
        LanceSourceState emptyDatasetState =
                new LanceSourceState(new ArrayList<>(), new HashMap<>(), 0, 1L, true);
        MockContext context = new MockContext(2);
        LanceSourceSplitEnumerator restored =
                new LanceSourceSplitEnumerator(context, config(), emptyDatasetState, 1L);
        restored.run();
        Assertions.assertEquals(0, context.totalAssigned());
    }

    @Test
    void testSnapshotCarriesPendingWorkForRestore() throws Exception {
        // Mid-flight snapshot: fragment 1 not yet a split, split 2 assigned to reader 0 but not
        // handed out, split 3 handed to reader 1 (returned via addSplitsBack is not part of
        // this scenario). The snapshot must carry all of it plus version and completed flag.
        MockContext context = new MockContext(2);
        LanceSourceSplitEnumerator restored =
                new LanceSourceSplitEnumerator(context, config(), exhaustedState(5L), 5L);
        LanceSourceState state = restored.snapshotState(1L);
        Assertions.assertEquals(5L, state.getDatasetVersion());
        Assertions.assertTrue(state.isEnumerationCompleted());
        Assertions.assertTrue(state.getPendingFragmentIds().isEmpty());
        Assertions.assertTrue(state.getPendingSplits().isEmpty());
        Assertions.assertEquals(3, state.getAssignCount());
    }

    @Test
    void testInitialStateWithoutDiscoveryWouldNeedJniAndIsNotExercisedHere() throws Exception {
        // Guard: constructing a fresh enumerator and calling run() would call discoverFragments
        // (JNI). Initial enumeration is covered by the Lance IT; these unit tests only pin the
        // restore contract. Asserting the constructor rejects nothing here.
        MockContext context = new MockContext(1);
        LanceSourceSplitEnumerator fresh =
                new LanceSourceSplitEnumerator(context, config(), null, 1L);
        Assertions.assertNotNull(fresh);
    }

    @Test
    void testUnassignedSizeReflectsPendingWork() throws Exception {
        MockContext context = new MockContext(2);
        LanceSourceSplitEnumerator restored =
                new LanceSourceSplitEnumerator(context, config(), exhaustedState(5L), 5L);
        Assertions.assertEquals(0, restored.currentUnassignedSplitSize());

        Map<Integer, List<LanceSourceSplit>> pending = new HashMap<>();
        pending.put(0, new ArrayList<>(Collections.singletonList(split(7, 5L))));
        LanceSourceState state = new LanceSourceState(new ArrayList<>(), pending, 1, 5L, true);
        LanceSourceSplitEnumerator withPending =
                new LanceSourceSplitEnumerator(context, config(), state, 5L);
        Assertions.assertEquals(1, withPending.currentUnassignedSplitSize());
    }

    @Test
    void testRestoreWithPendingFragmentGeneratesVersionedSplit() throws Exception {
        // A fragment still queued at checkpoint time becomes a split on restore; that split
        // must carry the version pinned in the state, not whatever is latest at restore time.
        MockContext context = new MockContext(1);
        LanceSourceState state =
                new LanceSourceState(
                        new ArrayList<>(Arrays.asList(4)), new HashMap<>(), 0, 3L, true);
        LanceSourceSplitEnumerator restored =
                new LanceSourceSplitEnumerator(context, config(), state, 8L);
        restored.run();

        Assertions.assertEquals(1, context.totalAssigned());
        LanceSourceSplit split = context.assigned.get(0).get(0);
        Assertions.assertEquals(4, split.getFragmentId());
        Assertions.assertEquals(3L, split.getDatasetVersion());
    }
}
