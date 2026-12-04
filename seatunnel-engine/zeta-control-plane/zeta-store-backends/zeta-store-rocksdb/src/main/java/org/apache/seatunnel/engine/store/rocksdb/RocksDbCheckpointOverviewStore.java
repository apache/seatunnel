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

package org.apache.seatunnel.engine.store.rocksdb;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.UUID;
import java.util.function.Consumer;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointOverview;
import org.apache.seatunnel.engine.core.checkpoint.PipelineCheckpointOverview;
import org.apache.seatunnel.engine.serializer.protobuf.ProtoStuffSerializer;
import org.apache.seatunnel.engine.server.common.statestore.checkpoint.CheckpointOverviewStateStore;
import org.apache.seatunnel.engine.store.LocalStoreStatistics;
import org.rocksdb.Options;
import org.rocksdb.RocksDB;
import org.rocksdb.RocksDBException;
import org.rocksdb.RocksIterator;
import org.rocksdb.WriteBatch;
import org.rocksdb.WriteOptions;

/**
 * Member-local checkpoint monitoring overviews for one coordinator term.
 *
 * <p>Each key combines the overview namespace and a job id. Its value is the latest overview for
 * all pipelines of that job. Pipeline updates are serialized with job removal; job cleanup deletes
 * the entry and updates the counters. The monitor chooses the per-pipeline history limit. Reads
 * return independent snapshots. Neither checkpoint payloads nor recovery metadata are stored here.
 *
 * <p>The coordinator owns the native handle and must close it before another term opens the same
 * directory. A stale handle rejects reads and writes after close. Native I/O errors surface as
 * {@link IllegalStateException} with the affected job id or database path.
 */
public final class RocksDbCheckpointOverviewStore
        implements CheckpointOverviewStateStore, AutoCloseable {
    private static final byte[] COORDINATOR_TERM = {0};
    private static final byte OVERVIEW = 1;

    private final RocksDB database;
    private final ProtoStuffSerializer serializer = new ProtoStuffSerializer();
    private boolean closed;
    private int jobs;
    private long inProgress;
    private long history;

    private RocksDbCheckpointOverviewStore(RocksDB database) {
        this.database = database;
    }

    /**
     * Opens the member-local database for a coordinator term. Reopening the same term preserves its
     * monitoring history. A different term begins with an empty view because another coordinator
     * may have completed jobs on a different member. Checkpoint data and recovery metadata live in
     * separate stores.
     *
     * @param directory dedicated local path for this member and cluster
     * @param term identifier supplied by the owner of this coordinator term
     * @return the open store, owned exclusively by the calling coordinator
     * @throws IllegalStateException if the directory cannot be opened or the term initialized
     */
    public static RocksDbCheckpointOverviewStore openForCoordinatorTerm(Path directory, UUID term) {
        RocksDB.loadLibrary();
        try (Options options = new Options().setCreateIfMissing(true)) {
            Files.createDirectories(directory);
            RocksDB database = RocksDB.open(options, directory.toString());
            try {
                RocksDbCheckpointOverviewStore store = new RocksDbCheckpointOverviewStore(database);
                store.initializeTerm(term);
                return store;
            } catch (RocksDBException | RuntimeException e) {
                database.close();
                throw e;
            }
        } catch (IOException | RocksDBException e) {
            throw new IllegalStateException(
                    "Cannot open checkpoint overview store at " + directory, e);
        }
    }

    private void initializeTerm(UUID term) throws RocksDBException {
        byte[] encoded =
                ByteBuffer.allocate(2 * Long.BYTES)
                        .putLong(term.getMostSignificantBits())
                        .putLong(term.getLeastSignificantBits())
                        .array();
        if (Arrays.equals(database.get(COORDINATOR_TERM), encoded)) {
            try (RocksIterator iterator = database.newIterator()) {
                for (iterator.seek(new byte[] {OVERVIEW});
                        iterator.isValid() && iterator.key()[0] == OVERVIEW;
                        iterator.next()) {
                    updateCounts(
                            serializer.deserialize(iterator.value(), CheckpointOverview.class), 1);
                }
                iterator.status();
            }
        } else {
            // The new owner and the removal of previous-term rows must survive a restart together.
            try (WriteBatch batch = new WriteBatch();
                    WriteOptions options = new WriteOptions()) {
                batch.deleteRange(new byte[] {OVERVIEW}, new byte[] {OVERVIEW + 1});
                batch.put(COORDINATOR_TERM, encoded);
                database.write(options, batch);
            }
        }
    }

    @Override
    public synchronized CheckpointOverview get(Long jobId) {
        ensureOpen();
        try {
            byte[] value = database.get(key(jobId));
            return value == null ? null : serializer.deserialize(value, CheckpointOverview.class);
        } catch (RocksDBException e) {
            throw new IllegalStateException("Cannot read checkpoint overview for job " + jobId, e);
        }
    }

    @Override
    public synchronized void put(Long jobId, CheckpointOverview value) {
        CheckpointOverview previous = get(jobId);
        write(jobId, value);
        updateCounts(previous, -1);
        updateCounts(value, 1);
    }

    @Override
    public synchronized CheckpointOverview putIfAbsent(Long jobId, CheckpointOverview value) {
        CheckpointOverview previous = get(jobId);
        if (previous == null) {
            write(jobId, value);
            updateCounts(value, 1);
        }
        return previous;
    }

    @Override
    public synchronized void remove(Long jobId) {
        CheckpointOverview previous = get(jobId);
        if (previous != null) {
            try {
                database.delete(key(jobId));
            } catch (RocksDBException e) {
                throw new IllegalStateException(
                        "Cannot delete checkpoint overview for job " + jobId, e);
            }
            updateCounts(previous, -1);
        }
    }

    @Override
    public synchronized void updateOverview(
            long jobId, int pipelineId, Consumer<PipelineCheckpointOverview> updater) {
        CheckpointOverview overview = get(jobId);
        boolean newJob = overview == null;
        if (newJob) {
            overview = new CheckpointOverview(jobId);
        }
        PipelineCheckpointOverview pipeline = overview.getOrCreatePipeline(pipelineId);
        int previousInProgress = pipeline.getInProgress().size();
        int previousHistory = pipeline.getHistory().size();
        updater.accept(pipeline);
        overview.setUpdatedAt(System.currentTimeMillis());
        write(jobId, overview);
        if (newJob) {
            jobs++;
        }
        inProgress += pipeline.getInProgress().size() - previousInProgress;
        history += pipeline.getHistory().size() - previousHistory;
    }

    private void write(long jobId, CheckpointOverview value) {
        try {
            database.put(key(jobId), serializer.serialize(value));
        } catch (RocksDBException e) {
            throw new IllegalStateException("Cannot write checkpoint overview for job " + jobId, e);
        }
    }

    private void updateCounts(CheckpointOverview overview, int direction) {
        if (overview != null) {
            jobs += direction;
            for (PipelineCheckpointOverview pipeline : overview.getPipelines().values()) {
                inProgress += (long) direction * pipeline.getInProgress().size();
                history += (long) direction * pipeline.getHistory().size();
            }
        }
    }

    private static byte[] key(long jobId) {
        return ByteBuffer.allocate(1 + Long.BYTES).put(OVERVIEW).putLong(jobId).array();
    }

    @Override
    public boolean containsKey(Long jobId) {
        return get(jobId) != null;
    }

    @Override
    public synchronized boolean isEmpty() {
        return jobs == 0;
    }

    @Override
    public synchronized int size() {
        return jobs;
    }

    @Override
    public synchronized long getOverviewJobCount() {
        return jobs;
    }

    @Override
    public synchronized long getInProgressCheckpointCount() {
        return inProgress;
    }

    @Override
    public synchronized long getRetainedHistoryCount() {
        return history;
    }

    private void ensureOpen() {
        if (closed) {
            throw new IllegalStateException(
                    "Checkpoint overview store belongs to a closed coordinator term");
        }
    }

    @Override
    public synchronized Optional<LocalStoreStatistics> localStatistics() {
        return closed
                ? Optional.empty()
                : Optional.of(
                        new LocalStoreStatistics(
                                "rocksdb", jobs, OptionalLong.empty(), OptionalLong.empty()));
    }

    @Override
    public synchronized void close() {
        if (!closed) {
            closed = true;
            database.close();
        }
    }
}
