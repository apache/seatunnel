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

package org.apache.seatunnel.engine.e2e.commitfailure;

import org.apache.seatunnel.api.serialization.Serializer;
import org.apache.seatunnel.api.sink.SeaTunnelSink;
import org.apache.seatunnel.api.sink.SinkAggregatedCommitter;
import org.apache.seatunnel.api.sink.SinkCommitter;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Optional;

/**
 * Test-only sink of {@code CheckpointCommitFailureRestoreIT}.
 *
 * <p>It owns an aggregated committer, so the pipeline has a dedicated committer task group whose
 * checkpoint state is the aggregated commit info of the barrier, and whose {@code commit} runs only
 * after the checkpoint became durable. The writer carries the number of consumed rows as its
 * checkpoint state and as its commit info, which is what lets the test tell three things apart:
 * which checkpoint the restored writer resumed from, which commit info the restored committer was
 * asked to re-commit, and whether a later checkpoint committed data above the failure.
 *
 * <p>With {@code commit_in_writer_task} the sink commits through a {@link SinkCommitter} in the
 * writer's own task instead. The pipeline then has no committer task group, and the commit info of
 * a checkpoint can only come back after a restore if the engine kept it in the writer task's
 * checkpoint state.
 */
public class CommitFailureSink implements SeaTunnelSink<SeaTunnelRow, Long, String, String> {

    private final String probeKey;
    private final boolean commitInWriterTask;

    public CommitFailureSink(String probeKey, boolean commitInWriterTask) {
        this.probeKey = probeKey;
        this.commitInWriterTask = commitInWriterTask;
    }

    @Override
    public String getPluginName() {
        return CommitFailureSinkFactory.IDENTIFIER;
    }

    @Override
    public SinkWriter<SeaTunnelRow, String, Long> createWriter(SinkWriter.Context context) {
        CommitFailureProbe.Recorder recorder = CommitFailureProbe.recorder(probeKey);
        recorder.recordWriterCreation();
        return new CommitFailureSinkWriter(recorder, 0L);
    }

    /**
     * Recreates the writer from the checkpoint state. The fixture reports the decoded row counter,
     * which is how the test proves the restored pipeline resumed from the durable checkpoint
     * instead of replaying the split from scratch.
     */
    @Override
    public SinkWriter<SeaTunnelRow, String, Long> restoreWriter(
            SinkWriter.Context context, List<Long> states) {
        CommitFailureProbe.Recorder recorder = CommitFailureProbe.recorder(probeKey);
        long restoredRows = states == null || states.isEmpty() ? 0L : states.get(0);
        recorder.recordRestore(restoredRows);
        return new CommitFailureSinkWriter(recorder, restoredRows);
    }

    @Override
    public Optional<Serializer<Long>> getWriterStateSerializer() {
        return Optional.of(new RowCounterSerializer());
    }

    @Override
    public Optional<Serializer<String>> getCommitInfoSerializer() {
        return Optional.of(new RowCountSerializer());
    }

    @Override
    public Optional<SinkCommitter<String>> createCommitter() {
        return commitInWriterTask
                ? Optional.of(new CommitFailureCommitter(probeKey))
                : Optional.empty();
    }

    @Override
    public Optional<SinkAggregatedCommitter<String, String>> createAggregatedCommitter() {
        return commitInWriterTask
                ? Optional.empty()
                : Optional.of(new CommitFailureAggregatedCommitter(probeKey));
    }

    @Override
    public Optional<Serializer<String>> getAggregatedCommitInfoSerializer() {
        return Optional.of(new RowCountSerializer());
    }

    /** Serializes the writer's consumed-row counter as an 8 byte big-endian value. */
    private static final class RowCounterSerializer implements Serializer<Long> {

        @Override
        public byte[] serialize(Long obj) throws IOException {
            return ByteBuffer.allocate(Long.BYTES).putLong(obj).array();
        }

        @Override
        public Long deserialize(byte[] serialized) throws IOException {
            if (serialized == null || serialized.length != Long.BYTES) {
                throw new IOException(
                        "A restored row counter must be exactly "
                                + Long.BYTES
                                + " bytes, but got "
                                + (serialized == null ? "null" : serialized.length));
            }
            return ByteBuffer.wrap(serialized).getLong();
        }
    }

    /**
     * Serializes commit info as the decimal row counter.
     *
     * <p>The commit info has to survive the checkpoint storage round trip of the aggregated
     * committer task, and it has to be readable by the test, so a plain decimal string is enough
     * and keeps the fixture independent of Java serialization details.
     */
    static final class RowCountSerializer implements Serializer<String> {

        @Override
        public byte[] serialize(String obj) {
            return obj.getBytes(StandardCharsets.UTF_8);
        }

        @Override
        public String deserialize(byte[] serialized) throws IOException {
            if (serialized == null) {
                throw new IOException("A commit info must not be null");
            }
            return new String(serialized, StandardCharsets.UTF_8);
        }
    }
}
