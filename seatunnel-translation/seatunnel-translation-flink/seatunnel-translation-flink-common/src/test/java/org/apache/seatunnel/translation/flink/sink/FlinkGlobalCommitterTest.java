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
import org.apache.seatunnel.translation.flink.serialization.CommitWrapperSerializer;

import org.apache.flink.core.io.SimpleVersionedSerializer;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.List;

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
    void testMixedAggregateOrdersRecoveryBeforeLiveAndReusedLiveAggregateFailsClosed()
            throws Exception {
        SinkAggregatedCommitter<String, String> delegate = mock(SinkAggregatedCommitter.class);
        FlinkGlobalCommitter<String, String> committer = new FlinkGlobalCommitter<>(delegate);
        CommitWrapper<String> restored = new CommitWrapper<>("restored");
        restored.markRecovered();
        CommitWrapper<String> live = new CommitWrapper<>("live");
        when(delegate.combine(java.util.Arrays.asList("restored", "live"))).thenReturn("mixed");
        String mixed = committer.combine(java.util.Arrays.asList(live, restored));
        committer.commit(Collections.singletonList(mixed));
        verify(delegate).restoreCommit(Collections.singletonList("mixed"));
        String reused = new String("combined");
        when(delegate.combine(org.mockito.ArgumentMatchers.anyList())).thenReturn(reused);
        committer.combine(Collections.singletonList(restored));
        Assertions.assertThrows(
                java.io.IOException.class,
                () -> committer.combine(Collections.singletonList(live)));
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

    @Test
    @SuppressWarnings("unchecked")
    void testGlobalCommittableSerializerReadsTheStateOfTheSinkCommitter() throws Exception {
        SinkAggregatedCommitter<String, String> delegate = mock(SinkAggregatedCommitter.class);
        when(delegate.combine(Collections.singletonList("txn-1"))).thenReturn("combined");
        SeaTunnelSink<SeaTunnelRow, Void, String, String> sink = mock(SeaTunnelSink.class);
        when(sink.createAggregatedCommitter()).thenReturn(java.util.Optional.of(delegate));
        when(sink.getCommitInfoSerializer())
                .thenReturn(java.util.Optional.of(new DefaultSerializer<>()));
        when(sink.getAggregatedCommitInfoSerializer())
                .thenReturn(java.util.Optional.of(new DefaultSerializer<>()));
        SimpleVersionedSerializer<String> serializer =
                new FlinkSink<SeaTunnelRow, String, Void, String>(sink, Collections.emptyList(), 1)
                        .getGlobalCommittableSerializer()
                        .get();

        // state written by the global committer is read as before
        Assertions.assertEquals(
                "aggregated", serializer.deserialize(0, serializer.serialize("aggregated")));
        verify(delegate, never()).combine(any());

        // state written by the sink committer of a release that had no aggregated committer
        byte[] committerState =
                new CommitWrapperSerializer<>(new DefaultSerializer<String>())
                        .serialize(new CommitWrapper<>("txn-1"));
        Assertions.assertEquals("combined", serializer.deserialize(0, committerState));

        // anything else still fails
        Assertions.assertThrows(
                RuntimeException.class,
                () -> serializer.deserialize(0, new byte[] {0, 0, 0, 9, 1}));
    }
}
