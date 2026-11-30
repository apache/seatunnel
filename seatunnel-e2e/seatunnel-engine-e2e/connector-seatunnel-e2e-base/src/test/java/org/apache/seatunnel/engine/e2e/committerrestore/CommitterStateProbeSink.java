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

package org.apache.seatunnel.engine.e2e.committerrestore;

import org.apache.seatunnel.api.serialization.DefaultSerializer;
import org.apache.seatunnel.api.serialization.Serializer;
import org.apache.seatunnel.api.sink.SeaTunnelSink;
import org.apache.seatunnel.api.sink.SinkAggregatedCommitter;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.locks.LockSupport;

/**
 * Test-only sink whose writers hand a checkpoint-scoped commit record to an aggregated committer.
 *
 * <p>Both sides of the two-phase-commit bookkeeping publish what the engine does to them:
 *
 * <ul>
 *   <li>the writer keeps a checkpoint-scoped {@link ProbeWriterState} (checkpoint id + accepted
 *       rows) and publishes a matching {@link ProbeCommitInfo} from {@code prepareCommit};
 *   <li>the aggregated committer combines those commit infos, commits them when the engine
 *       completes the checkpoint, and reports the restored aggregated state through {@code
 *       restoreCommit}.
 * </ul>
 *
 * <p>{@code CommitterStateRestoreIT} uses the two observation points to prove that a restored
 * pipeline hands the writer and the aggregated committer the state of the <em>same</em> completed
 * checkpoint. The writers deliberately apply a small amount of backpressure so an injected failure
 * always lands while the streaming source still has rows to replay.
 */
public class CommitterStateProbeSink
        implements SeaTunnelSink<
                SeaTunnelRow, ProbeWriterState, ProbeCommitInfo, ProbeAggregatedCommitInfo> {

    /** Backpressure applied by every accepted row, keeping the streaming source alive. */
    private static final long ROW_BACKPRESSURE_NANOS = 1_000_000L;

    @Override
    public String getPluginName() {
        return CommitterStateProbeSinkFactory.IDENTIFIER;
    }

    @Override
    public SinkWriter<SeaTunnelRow, ProbeCommitInfo, ProbeWriterState> createWriter(
            SinkWriter.Context context) {
        return new ProbeWriter(0L);
    }

    @Override
    public SinkWriter<SeaTunnelRow, ProbeCommitInfo, ProbeWriterState> restoreWriter(
            SinkWriter.Context context, List<ProbeWriterState> states) {
        ProbeWriterState restored = states == null || states.isEmpty() ? null : states.get(0);
        if (restored == null) {
            CommitterStateProbeRecords.recordWriterRestore(-1L, 0L);
            return new ProbeWriter(0L);
        }
        CommitterStateProbeRecords.recordWriterRestore(
                restored.getCheckpointId(), restored.getRows());
        return new ProbeWriter(restored.getRows());
    }

    @Override
    public Optional<Serializer<ProbeWriterState>> getWriterStateSerializer() {
        return Optional.of(new DefaultSerializer<>());
    }

    @Override
    public Optional<Serializer<ProbeCommitInfo>> getCommitInfoSerializer() {
        return Optional.of(new DefaultSerializer<>());
    }

    @Override
    public Optional<SinkAggregatedCommitter<ProbeCommitInfo, ProbeAggregatedCommitInfo>>
            createAggregatedCommitter() {
        return Optional.of(new ProbeAggregatedCommitter());
    }

    @Override
    public Optional<Serializer<ProbeAggregatedCommitInfo>> getAggregatedCommitInfoSerializer() {
        return Optional.of(new DefaultSerializer<>());
    }

    /**
     * Writer that accepts rows, snapshots a row counter and hands checkpoint-scoped commit info.
     */
    private static final class ProbeWriter
            implements SinkWriter<SeaTunnelRow, ProbeCommitInfo, ProbeWriterState> {

        private long rows;

        private ProbeWriter(long restoredRows) {
            this.rows = restoredRows;
        }

        @Override
        public void write(SeaTunnelRow element) throws IOException {
            if (CommitterStateProbeRecords.isArmed()
                    && CommitterStateProbeRecords.recordFailure()) {
                throw new IllegalStateException(
                        "injected sink failure: the pipeline must restore from the last completed checkpoint");
            }
            LockSupport.parkNanos(ROW_BACKPRESSURE_NANOS);
            rows++;
            CommitterStateProbeRecords.recordWrittenRow();
        }

        @Override
        public Optional<ProbeCommitInfo> prepareCommit() {
            // Zeta always uses the checkpoint-scoped overload below; commit info is never produced
            // without a checkpoint.
            return Optional.empty();
        }

        @Override
        public Optional<ProbeCommitInfo> prepareCommit(long checkpointId) {
            return Optional.of(new ProbeCommitInfo(checkpointId, rows));
        }

        @Override
        public List<ProbeWriterState> snapshotState(long checkpointId) {
            return Collections.singletonList(new ProbeWriterState(checkpointId, rows));
        }

        @Override
        public void abortPrepare() {}

        @Override
        public void close() {}
    }

    /**
     * Aggregated committer that records what the engine asks it to commit and what state it is
     * restored with.
     */
    private static final class ProbeAggregatedCommitter
            implements SinkAggregatedCommitter<ProbeCommitInfo, ProbeAggregatedCommitInfo> {

        @Override
        public ProbeAggregatedCommitInfo combine(List<ProbeCommitInfo> commitInfos) {
            return new ProbeAggregatedCommitInfo(new ArrayList<>(commitInfos));
        }

        @Override
        public List<ProbeAggregatedCommitInfo> commit(
                List<ProbeAggregatedCommitInfo> aggregatedCommitInfo) throws IOException {
            long completedCheckpointId = -1L;
            for (ProbeAggregatedCommitInfo aggregated : aggregatedCommitInfo) {
                if (aggregated == null) {
                    continue;
                }
                for (ProbeCommitInfo commitInfo : aggregated.getCommitInfos()) {
                    CommitterStateProbeRecords.recordCommit(
                            commitInfo.getCheckpointId(), commitInfo.getRows());
                    completedCheckpointId =
                            Math.max(completedCheckpointId, commitInfo.getCheckpointId());
                }
            }
            // The task only receives this notification after the coordinator installed the
            // checkpoint as the latest completed one. Parking here gives the test a completion
            // witness it can linearize the injected failure against.
            CommitterStateProbeRecords.awaitCommitHoldRelease(completedCheckpointId);
            return Collections.emptyList();
        }

        @Override
        public List<ProbeAggregatedCommitInfo> restoreCommit(
                List<ProbeAggregatedCommitInfo> aggregatedCommitInfo) throws IOException {
            List<Long> checkpointIds = new ArrayList<>();
            for (ProbeAggregatedCommitInfo aggregated : aggregatedCommitInfo) {
                if (aggregated == null) {
                    continue;
                }
                for (ProbeCommitInfo commitInfo : aggregated.getCommitInfos()) {
                    checkpointIds.add(commitInfo.getCheckpointId());
                }
            }
            CommitterStateProbeRecords.recordCommitterRestore(checkpointIds);
            return Collections.emptyList();
        }

        @Override
        public void abort(List<ProbeAggregatedCommitInfo> aggregatedCommitInfo) {}

        @Override
        public void close() {}
    }
}
