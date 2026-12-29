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

package org.apache.seatunnel.translation.flink.sink;

import org.apache.seatunnel.api.sink.SinkAggregatedCommitter;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.List;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class FlinkGlobalCommitterTest {
    @Test
    void testRecoveredTransactionsAreReconciledInsteadOfDiscarded() throws Exception {
        SinkAggregatedCommitter<String, String> delegate = mock(SinkAggregatedCommitter.class);
        List<String> restored = Collections.singletonList("prepared");
        List<String> pending = Collections.singletonList("retry");
        when(delegate.restoreCommit(restored)).thenReturn(pending);
        FlinkGlobalCommitter<String, String> committer = new FlinkGlobalCommitter<>(delegate);
        Assertions.assertThrows(
                java.io.IOException.class, () -> committer.filterRecoveredCommittables(restored));
        verify(delegate).restoreCommit(restored);
        committer.close();
    }

    @Test
    void testLiveCommitFailsWithoutAcknowledgingPendingRetries() throws Exception {
        SinkAggregatedCommitter<String, String> delegate = mock(SinkAggregatedCommitter.class);
        List<String> batch = Collections.singletonList("prepared");
        List<String> pending = Collections.singletonList("retry");
        when(delegate.commit(batch)).thenReturn(pending);
        FlinkGlobalCommitter<String, String> committer = new FlinkGlobalCommitter<>(delegate);
        Assertions.assertThrows(java.io.IOException.class, () -> committer.commit(batch));
        committer.close();
    }

    @Test
    void testRestoredRegularCommittableAndRecoveryRetry() throws Exception {
        SinkAggregatedCommitter<String, String> delegate = mock(SinkAggregatedCommitter.class);
        RecoveredCommitTracker tracker = new RecoveredCommitTracker();
        FlinkGlobalCommitter<String, String> committer =
                new FlinkGlobalCommitter<>(delegate, tracker);
        CommitWrapper<String> wrapper = new CommitWrapper<>("prepared");
        tracker.deserialized(wrapper);
        committer.filterRecoveredCommittables(Collections.emptyList());
        when(delegate.combine(Collections.singletonList("prepared"))).thenReturn("combined");
        String combined = committer.combine(Collections.singletonList(wrapper));
        when(delegate.restoreCommit(Collections.singletonList(combined)))
                .thenReturn(Collections.singletonList("retry"));
        Assertions.assertThrows(
                java.io.IOException.class,
                () -> committer.commit(Collections.singletonList(combined)));
        committer.commit(Collections.singletonList("retry"));
        verify(delegate).restoreCommit(Collections.singletonList("retry"));
        org.mockito.Mockito.verify(delegate, org.mockito.Mockito.never())
                .commit(org.mockito.ArgumentMatchers.anyList());
        committer.close();
    }

    @Test
    void testFreshTrafficAfterRecoveryRemainsStrict() throws Exception {
        SinkAggregatedCommitter<String, String> delegate = mock(SinkAggregatedCommitter.class);
        RecoveredCommitTracker tracker = new RecoveredCommitTracker();
        FlinkGlobalCommitter<String, String> committer =
                new FlinkGlobalCommitter<>(delegate, tracker);
        committer.filterRecoveredCommittables(Collections.emptyList());
        CommitWrapper<String> live = new CommitWrapper<>("prepared");
        tracker.deserialized(live);
        Assertions.assertFalse(live.isRecovered());
        when(delegate.combine(Collections.singletonList("prepared"))).thenReturn("combined");
        String combined = committer.combine(Collections.singletonList(live));
        org.mockito.Mockito.doThrow(new java.io.IOException("unknown live transaction"))
                .when(delegate)
                .commit(Collections.singletonList(combined));
        Assertions.assertThrows(
                java.io.IOException.class,
                () -> committer.commit(Collections.singletonList(combined)));
        committer.close();
    }

    @Test
    void testMixedAggregateKeepsWriterRecoverySeparateFromLiveCommit() throws Exception {
        SinkAggregatedCommitter<String, String> delegate = mock(SinkAggregatedCommitter.class);
        when(delegate.combine(org.mockito.ArgumentMatchers.anyList()))
                .thenAnswer(
                        invocation -> String.join("|", invocation.<List<String>>getArgument(0)));
        FlinkGlobalCommitter<String, String> committer = new FlinkGlobalCommitter<>(delegate);
        CommitWrapper<String> first = new CommitWrapper<>("prepared");
        CommitWrapper<String> second = new CommitWrapper<>("already-committed");
        first.markRecovered();
        second.markRecovered();
        CommitWrapper<String> live = new CommitWrapper<>("live");
        String mixed = committer.combine(java.util.Arrays.asList(first, live, second));
        committer.commit(Collections.singletonList(mixed));
        org.mockito.InOrder order = org.mockito.Mockito.inOrder(delegate);
        order.verify(delegate)
                .restoreCommit(java.util.Arrays.asList("prepared", "already-committed"));
        order.verify(delegate).commit(Collections.singletonList("live"));
        committer.close();
    }

    @Test
    void testRecombinedRecoveryRetriesEachWriterAndDoesNotCommitLiveOnFailure() throws Exception {
        SinkAggregatedCommitter<String, String> delegate = mock(SinkAggregatedCommitter.class);
        when(delegate.combine(org.mockito.ArgumentMatchers.anyList()))
                .thenAnswer(
                        invocation -> String.join("|", invocation.<List<String>>getArgument(0)));
        FlinkGlobalCommitter<String, String> committer = new FlinkGlobalCommitter<>(delegate);
        CommitWrapper<String> first = new CommitWrapper<>("first");
        CommitWrapper<String> second = new CommitWrapper<>("second");
        first.markRecovered();
        second.markRecovered();
        List<CommitWrapper<String>> writers =
                java.util.Arrays.asList(first, second, new CommitWrapper<>("live"));
        when(delegate.restoreCommit(java.util.Arrays.asList("first", "second")))
                .thenReturn(Collections.singletonList("second"), Collections.emptyList());
        String failed = committer.combine(writers);
        Assertions.assertThrows(
                java.io.IOException.class,
                () -> committer.commit(Collections.singletonList(failed)));
        org.mockito.Mockito.verify(delegate, org.mockito.Mockito.never())
                .commit(org.mockito.ArgumentMatchers.anyList());
        String recombined = committer.combine(writers);
        committer.commit(Collections.singletonList(recombined));
        verify(delegate, org.mockito.Mockito.times(2))
                .restoreCommit(java.util.Arrays.asList("first", "second"));
        verify(delegate).commit(Collections.singletonList("live"));
        committer.close();
    }

    @Test
    void testRecoveryRemainsMarkedWhenLaterLiveCommitThrows() throws Exception {
        SinkAggregatedCommitter<String, String> delegate = mock(SinkAggregatedCommitter.class);
        FlinkGlobalCommitter<String, String> committer = new FlinkGlobalCommitter<>(delegate);
        CommitWrapper<String> replay = new CommitWrapper<>("old");
        replay.markRecovered();
        when(delegate.combine(Collections.singletonList("old"))).thenReturn("old-combined");
        String old = committer.combine(Collections.singletonList(replay));
        org.mockito.Mockito.doThrow(new java.io.IOException("live failure"))
                .when(delegate)
                .commit(Collections.singletonList("live"));
        Assertions.assertThrows(
                java.io.IOException.class,
                () -> committer.commit(java.util.Arrays.asList(old, "live")));
        committer.commit(Collections.singletonList(old));
        verify(delegate, org.mockito.Mockito.times(2))
                .restoreCommit(Collections.singletonList(old));
        committer.close();
    }

    @Test
    void testLegacyRecoveryRetryRemainsRecoveryAndEqualLiveValueIsStrict() throws Exception {
        SinkAggregatedCommitter<String, String> delegate = mock(SinkAggregatedCommitter.class);
        FlinkGlobalCommitter<String, String> committer = new FlinkGlobalCommitter<>(delegate);
        String retry = new String("retry");
        when(delegate.restoreCommit(Collections.singletonList("saved")))
                .thenReturn(Collections.singletonList(retry));
        Assertions.assertThrows(
                java.io.IOException.class,
                () -> committer.filterRecoveredCommittables(Collections.singletonList("saved")));
        String equalLive = new String("retry");
        committer.commit(java.util.Arrays.asList(retry, equalLive));
        verify(delegate).restoreCommit(Collections.singletonList(retry));
        verify(delegate).commit(Collections.singletonList(equalLive));
        committer.close();
    }
}
