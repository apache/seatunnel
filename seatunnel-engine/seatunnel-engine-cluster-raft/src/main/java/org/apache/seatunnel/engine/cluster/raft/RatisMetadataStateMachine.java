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

package org.apache.seatunnel.engine.cluster.raft;

import org.apache.seatunnel.api.annotation.Experimental;
import org.apache.seatunnel.engine.cluster.metadata.MetadataCodec;
import org.apache.seatunnel.engine.cluster.metadata.MetadataSnapshot;
import org.apache.seatunnel.engine.cluster.metadata.MetadataStateMachine;

import org.apache.ratis.io.MD5Hash;
import org.apache.ratis.proto.RaftProtos.LogEntryProto;
import org.apache.ratis.protocol.Message;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.server.RaftServer;
import org.apache.ratis.server.protocol.TermIndex;
import org.apache.ratis.server.storage.FileInfo;
import org.apache.ratis.server.storage.RaftStorage;
import org.apache.ratis.statemachine.SnapshotInfo;
import org.apache.ratis.statemachine.StateMachineStorage;
import org.apache.ratis.statemachine.TransactionContext;
import org.apache.ratis.statemachine.impl.BaseStateMachine;
import org.apache.ratis.statemachine.impl.SimpleStateMachineStorage;
import org.apache.ratis.statemachine.impl.SingleFileSnapshotInfo;
import org.apache.ratis.thirdparty.com.google.protobuf.ByteString;
import org.apache.ratis.util.JavaUtils;
import org.apache.ratis.util.MD5FileUtil;

import java.io.File;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Files;
import java.util.List;
import java.util.Objects;

/**
 * Ratis state machine that owns the authoritative metadata on every controller.
 *
 * <p>Ratis supplies ordering and durability; all business semantics live in {@link
 * MetadataStateMachine}. Each log entry carries one encoded record batch, so a submit of several
 * related records is applied atomically and a rejected batch leaves no partial state.
 *
 * <p>Snapshots are streaming-friendly: the whole metadata image is encoded with {@link
 * MetadataCodec}, which starts with a format version so a rolling upgrade can reject or migrate an
 * image it does not understand.
 */
@Experimental
public class RatisMetadataStateMachine extends BaseStateMachine {

    private final MetadataStateMachine metadata;
    private final SimpleStateMachineStorage storage = new SimpleStateMachineStorage();

    /** @param metadata domain state machine to drive; it is owned by this instance */
    public RatisMetadataStateMachine(MetadataStateMachine metadata) {
        this.metadata = Objects.requireNonNull(metadata, "metadata");
    }

    /** @return the domain state machine, for local coordinator reads */
    public MetadataStateMachine getMetadata() {
        return metadata;
    }

    @Override
    public void initialize(RaftServer server, RaftGroupId groupId, RaftStorage raftStorage)
            throws IOException {
        super.initialize(server, groupId, raftStorage);
        storage.init(raftStorage);
        SingleFileSnapshotInfo latest = storage.loadLatestSnapshot();
        if (latest != null) {
            byte[] payload = Files.readAllBytes(latest.getFile().getPath());
            metadata.restore(MetadataCodec.decodeSnapshot(payload));
            setLastAppliedTermIndex(latest.getTermIndex());
        }
    }

    @Override
    public java.util.concurrent.CompletableFuture<Message> applyTransaction(
            TransactionContext trx) {
        try {
            LogEntryProto entry = Objects.requireNonNull(trx.getLogEntry(), "log entry");
            byte[] payload = entry.getStateMachineLogEntry().getLogData().toByteArray();
            List<org.apache.seatunnel.engine.cluster.metadata.MetadataRecord> records =
                    MetadataCodec.decodeBatch(payload);
            metadata.applyBatch(records);
            updateLastAppliedTermIndex(entry.getTerm(), entry.getIndex());
            return java.util.concurrent.CompletableFuture.completedFuture(
                    Message.valueOf(ByteString.copyFromUtf8(Long.toString(entry.getIndex()))));
        } catch (RuntimeException e) {
            return JavaUtils.completeExceptionally(e);
        }
    }

    @Override
    public long takeSnapshot() throws IOException {
        TermIndex lastApplied = getLastAppliedTermIndex();
        if (lastApplied == null) {
            throw new IOException("Cannot snapshot metadata before the first applied entry");
        }
        File file = storage.getSnapshotFile(lastApplied.getTerm(), lastApplied.getIndex());
        byte[] payload = MetadataCodec.encodeSnapshot(metadata.snapshot());
        try (OutputStream out = Files.newOutputStream(file.toPath())) {
            out.write(payload);
            out.flush();
        }
        MD5Hash md5 = MD5FileUtil.computeAndSaveMd5ForFile(file);
        storage.updateLatestSnapshot(
                new SingleFileSnapshotInfo(
                        new FileInfo(file.toPath(), md5),
                        lastApplied.getTerm(),
                        lastApplied.getIndex()));
        return lastApplied.getIndex();
    }

    @Override
    public StateMachineStorage getStateMachineStorage() {
        return storage;
    }

    @Override
    public SnapshotInfo getLatestSnapshot() {
        return storage.getLatestSnapshot();
    }

    /**
     * Linearizable reads are not served through this state machine.
     *
     * <p>The coordinator reads its local, already-applied mirror; a read that must be linearizable
     * (for example before an irreversible external side effect) uses a Raft {@code ReadIndex}
     * decision instead of this method.
     */
    @Override
    public java.util.concurrent.CompletableFuture<Message> query(Message request) {
        return JavaUtils.completeExceptionally(
                new UnsupportedOperationException(
                        "Metadata queries are served from the coordinator's local mirror"));
    }

    @Override
    public java.util.concurrent.CompletableFuture<Message> queryStale(
            Message request, long minIndex) {
        return query(request);
    }

    /** @return the metadata image currently visible to readers */
    public MetadataSnapshot snapshot() {
        return metadata.snapshot();
    }

    /**
     * Waits until this replica has applied the given log index.
     *
     * <p>A coordinator must not answer a submission or read the just-committed state before its
     * local mirror contains it, otherwise a read-before-write transition could miss an entry that
     * is already durable.
     *
     * @param logIndex committed log index
     * @param timeoutMillis maximum time to wait
     * @return true when the local state machine caught up in time
     * @throws InterruptedException when interrupted while waiting
     */
    public boolean awaitApplied(long logIndex, long timeoutMillis) throws InterruptedException {
        long deadline = System.nanoTime() + timeoutMillis * 1_000_000L;
        while (System.nanoTime() < deadline) {
            TermIndex lastApplied = getLastAppliedTermIndex();
            if (lastApplied != null && lastApplied.getIndex() >= logIndex) {
                return true;
            }
            Thread.sleep(2L);
        }
        TermIndex lastApplied = getLastAppliedTermIndex();
        return lastApplied != null && lastApplied.getIndex() >= logIndex;
    }
}
