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

import org.apache.seatunnel.api.serialization.DefaultSerializer;
import org.apache.seatunnel.api.sink.SeaTunnelSink;
import org.apache.seatunnel.api.sink.SinkAggregatedCommitter;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import org.apache.flink.api.connector.sink.Committer;
import org.apache.flink.core.io.SimpleVersionedSerializer;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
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

    @ParameterizedTest
    @ValueSource(strings = {"Kafka", "Doris"})
    void testKafkaAndDorisCommitInTheLocalCommitter(String pluginName) throws Exception {
        SinkAggregatedCommitter<String, String> delegate = mock(SinkAggregatedCommitter.class);
        when(delegate.combine(Arrays.asList("txn-1", "txn-2"))).thenReturn("combined");
        FlinkSink<SeaTunnelRow, String, Void, String> sink = flinkSink(pluginName, delegate);

        Assertions.assertFalse(sink.createGlobalCommitter().isPresent());
        Assertions.assertFalse(sink.getGlobalCommittableSerializer().isPresent());
        Assertions.assertTrue(sink.getCommittableSerializer().isPresent());
        Committer<CommitWrapper<String>> committer = sink.createCommitter().get();

        committer.commit(Collections.emptyList());
        verify(delegate, never()).commit(any());

        List<CommitWrapper<String>> commits =
                Arrays.asList(new CommitWrapper<>("txn-1"), new CommitWrapper<>("txn-2"));
        Assertions.assertTrue(committer.commit(commits).isEmpty());
        verify(delegate).commit(Collections.singletonList("combined"));

        when(delegate.commit(Collections.singletonList("combined")))
                .thenReturn(Collections.singletonList("combined"));
        Assertions.assertThrows(IOException.class, () -> committer.commit(commits));

        committer.close();
        verify(delegate).close();
    }

    /**
     * Flink 1.13 to 1.18 restore the committables of a checkpoint into the local committer through
     * the committable serializer and commits them like new ones, so they reach the connector's
     * {@code commit} and never its {@code restoreCommit}. Kafka and Doris handle both the same way.
     */
    @ParameterizedTest
    @ValueSource(strings = {"Kafka", "Doris"})
    void testRestoredCommitsReachCommitInTheLocalCommitter(String pluginName) throws Exception {
        SinkAggregatedCommitter<String, String> delegate = mock(SinkAggregatedCommitter.class);
        when(delegate.combine(Collections.singletonList("txn-1"))).thenReturn("combined");
        FlinkSink<SeaTunnelRow, String, Void, String> sink = flinkSink(pluginName, delegate);
        SimpleVersionedSerializer<CommitWrapper<String>> serializer =
                sink.getCommittableSerializer().get();
        CommitWrapper<String> restored =
                serializer.deserialize(
                        serializer.getVersion(),
                        serializer.serialize(new CommitWrapper<>("txn-1")));

        sink.createCommitter().get().commit(Collections.singletonList(restored));

        verify(delegate).commit(Collections.singletonList("combined"));
        verify(delegate, never()).restoreCommit(any());
    }

    @Test
    void testOtherSinksKeepTheGlobalCommitter() throws Exception {
        FlinkSink<SeaTunnelRow, String, Void, String> sink =
                flinkSink("Jdbc", mock(SinkAggregatedCommitter.class));
        Assertions.assertFalse(sink.createCommitter().isPresent());
        Assertions.assertTrue(sink.createGlobalCommitter().isPresent());
        Assertions.assertTrue(sink.getGlobalCommittableSerializer().isPresent());
    }

    private static FlinkSink<SeaTunnelRow, String, Void, String> flinkSink(
            String pluginName, SinkAggregatedCommitter<String, String> committer)
            throws IOException {
        SeaTunnelSink<SeaTunnelRow, Void, String, String> sink = mock(SeaTunnelSink.class);
        when(sink.getPluginName()).thenReturn(pluginName);
        when(sink.createCommitter()).thenReturn(Optional.empty());
        when(sink.createAggregatedCommitter()).thenReturn(Optional.of(committer));
        when(sink.getCommitInfoSerializer()).thenReturn(Optional.of(new DefaultSerializer<>()));
        when(sink.getAggregatedCommitInfoSerializer())
                .thenReturn(Optional.of(new DefaultSerializer<>()));
        return new FlinkSink<>(sink, Collections.emptyList(), 1);
    }
}
