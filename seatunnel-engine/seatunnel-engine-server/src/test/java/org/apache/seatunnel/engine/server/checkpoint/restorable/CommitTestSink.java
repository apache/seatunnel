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

package org.apache.seatunnel.engine.server.checkpoint.restorable;

import org.apache.seatunnel.api.serialization.DefaultSerializer;
import org.apache.seatunnel.api.serialization.Serializer;
import org.apache.seatunnel.api.sink.RestorableSinkCommitter;
import org.apache.seatunnel.api.sink.SeaTunnelSink;
import org.apache.seatunnel.api.sink.SinkCommitter;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.sink.SupportRestorableCommit;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import java.io.IOException;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;

/**
 * A transactional test sink with writer state and a plain committer only, the shape of Kafka
 * EXACTLY_ONCE and Doris 2PC. Each checkpoint's rows form one transaction that becomes visible only
 * when committed. With {@code restorable} it declares {@link SupportRestorableCommit} and its
 * committer is a {@link RestorableSinkCommitter}.
 */
public class CommitTestSink
        implements SeaTunnelSink<
                        SeaTunnelRow, CommitTestSink.State, CommitTestSink.CommitInfo, Void>,
                SupportRestorableCommit {

    private final String pluginName;
    private final boolean restorable;

    CommitTestSink(String pluginName, boolean restorable) {
        this.pluginName = pluginName;
        this.restorable = restorable;
    }

    @Override
    public String getPluginName() {
        return pluginName;
    }

    @Override
    public SinkWriter<SeaTunnelRow, CommitInfo, State> createWriter(SinkWriter.Context context) {
        return new Writer(context.getIndexOfSubtask());
    }

    @Override
    public SinkWriter<SeaTunnelRow, CommitInfo, State> restoreWriter(
            SinkWriter.Context context, List<State> states) {
        states.forEach(
                state -> CommitTestStore.restoredWriterCheckpointIds.add(state.checkpointId));
        if (CommitTestStore.failFirstRestoredWriter
                && CommitTestStore.restoredWriterFailed.compareAndSet(false, true)) {
            throw new IllegalStateException("injected failure of the first restored writer");
        }
        return new Writer(context.getIndexOfSubtask());
    }

    @Override
    public Optional<Serializer<State>> getWriterStateSerializer() {
        return Optional.of(new DefaultSerializer<>());
    }

    @Override
    public boolean isCommitRestorable() {
        return restorable;
    }

    @Override
    public Optional<SinkCommitter<CommitInfo>> createCommitter() {
        return Optional.of(restorable ? new RestorableCommitter() : new PlainCommitter());
    }

    @Override
    public Optional<Serializer<CommitInfo>> getCommitInfoSerializer() {
        return Optional.of(new DefaultSerializer<>());
    }

    /** The rows of one checkpoint's transaction. */
    public static class CommitInfo implements Serializable {
        final long checkpointId;
        final int writer;
        final List<String> rows;

        CommitInfo(long checkpointId, int writer, List<String> rows) {
            this.checkpointId = checkpointId;
            this.writer = writer;
            this.rows = rows;
        }
    }

    /** Writer state: the checkpoint it was taken at. */
    public static class State implements Serializable {
        final long checkpointId;

        State(long checkpointId) {
            this.checkpointId = checkpointId;
        }
    }

    static class Writer implements SinkWriter<SeaTunnelRow, CommitInfo, State> {
        private final int index;
        private final List<String> txn = new ArrayList<>();

        Writer(int index) {
            this.index = index;
        }

        @Override
        public void write(SeaTunnelRow row) {
            txn.add(row.toString());
            CommitTestStore.writtenRows.incrementAndGet();
        }

        @Override
        public Optional<CommitInfo> prepareCommit() {
            return prepareCommit(-1);
        }

        @Override
        public Optional<CommitInfo> prepareCommit(long checkpointId) {
            CommitInfo info = new CommitInfo(checkpointId, index, new ArrayList<>(txn));
            txn.clear();
            return Optional.of(info);
        }

        @Override
        public List<State> snapshotState(long checkpointId) {
            return Collections.singletonList(new State(checkpointId));
        }

        @Override
        public void abortPrepare() {}

        @Override
        public void close() {}
    }

    static class PlainCommitter implements SinkCommitter<CommitInfo> {
        @Override
        public List<CommitInfo> commit(List<CommitInfo> commitInfos) throws IOException {
            CommitTestStore.commit(commitInfos);
            return Collections.emptyList();
        }

        @Override
        public void abort(List<CommitInfo> commitInfos) {}
    }

    static class RestorableCommitter extends PlainCommitter
            implements RestorableSinkCommitter<CommitInfo> {
        @Override
        public void restoreCommit(List<CommitInfo> commitInfos) throws IOException {
            CommitTestStore.restoreCommitCalls.incrementAndGet();
            commitInfos.forEach(
                    info -> CommitTestStore.restoreCommitCheckpointIds.add(info.checkpointId));
            int left = CommitTestStore.restoreCommitFailuresLeft.get();
            if (left != 0) {
                if (left > 0) {
                    CommitTestStore.restoreCommitFailuresLeft.decrementAndGet();
                }
                throw new IOException("injected restoreCommit failure");
            }
            commitInfos.forEach(CommitTestStore::apply);
        }
    }
}
