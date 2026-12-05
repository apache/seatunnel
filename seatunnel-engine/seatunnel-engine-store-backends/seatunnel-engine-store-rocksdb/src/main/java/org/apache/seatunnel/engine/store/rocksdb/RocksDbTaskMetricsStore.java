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

import org.apache.seatunnel.common.utils.SerializationUtils;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.store.LocalStoreStatistics;
import org.apache.seatunnel.engine.store.TaskMetricsStore;
import org.apache.seatunnel.engine.store.TaskMetricsStoreProvider;

import org.rocksdb.RocksDB;
import org.rocksdb.RocksDBException;
import org.rocksdb.RocksIterator;
import org.rocksdb.WriteBatch;
import org.rocksdb.WriteOptions;

import java.io.Serializable;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.UUID;
import java.util.function.Function;
import java.util.function.ToLongFunction;

/** Stores independently replaceable task reports under a job and pipeline prefix. */
final class RocksDbTaskMetricsStore<T, V extends Serializable> implements TaskMetricsStore<T, V> {
    private static final byte[] ROWS = {CoordinatorTermDatabase.ROW};
    private static final byte[] EMPTY = {};
    private final RocksDB database;
    private final Function<T, TaskGroupLocation> group;
    private final ToLongFunction<T> taskId;
    private int tasks;
    private boolean closed;

    public static final class Provider implements TaskMetricsStoreProvider {
        @Override
        public String identifier() {
            return RocksDbBackendOptions.IDENTIFIER;
        }

        @Override
        public <T, V extends Serializable> TaskMetricsStore<T, V> open(
                Path directory,
                UUID term,
                Function<T, TaskGroupLocation> group,
                ToLongFunction<T> taskId) {
            RocksDB db = CoordinatorTermDatabase.open(directory, term);
            try {
                return new RocksDbTaskMetricsStore<>(db, group, taskId);
            } catch (RuntimeException e) {
                db.close();
                throw e;
            }
        }
    }

    private RocksDbTaskMetricsStore(
            RocksDB database, Function<T, TaskGroupLocation> group, ToLongFunction<T> taskId) {
        this.database = database;
        this.group = group;
        this.taskId = taskId;
        try (RocksIterator it = database.newIterator()) {
            for (it.seek(ROWS); it.isValid() && it.key()[0] == ROWS[0]; it.next()) {
                tasks++;
            }
            it.status();
        } catch (RocksDBException e) {
            throw new IllegalStateException("Cannot count stored task metrics", e);
        }
    }

    @Override
    public synchronized void merge(Map<T, V> snapshots) {
        checkOpen();
        if (snapshots == null || snapshots.isEmpty()) {
            return;
        }
        try (WriteBatch batch = new WriteBatch();
                WriteOptions options = new WriteOptions()) {
            int added = 0;
            for (Map.Entry<T, V> snapshot : snapshots.entrySet()) {
                byte[] key = key(snapshot.getKey());
                if (database.get(key, EMPTY) == RocksDB.NOT_FOUND) {
                    added++;
                }
                batch.put(key, SerializationUtils.serialize(snapshot.getValue()));
            }
            database.write(options, batch);
            tasks += added;
        } catch (RocksDBException e) {
            throw new IllegalStateException("Cannot store task metrics", e);
        }
    }

    @Override
    public synchronized V get(T task) {
        checkOpen();
        try {
            byte[] bytes = database.get(key(task));
            return bytes == null ? null : SerializationUtils.deserialize(bytes);
        } catch (RocksDBException e) {
            throw new IllegalStateException("Cannot read task metrics", e);
        }
    }

    @Override
    public synchronized void remove(T task) {
        checkOpen();
        byte[] key = key(task);
        try {
            if (database.get(key, EMPTY) != RocksDB.NOT_FOUND) {
                database.delete(key);
                tasks--;
            }
        } catch (RocksDBException e) {
            throw new IllegalStateException("Cannot remove task metrics", e);
        }
    }

    @Override
    public synchronized void removePipeline(PipelineLocation pipeline) {
        checkOpen();
        byte[] prefix = prefix(pipeline);
        try (RocksIterator it = database.newIterator();
                WriteBatch batch = new WriteBatch();
                WriteOptions options = new WriteOptions()) {
            int removed = 0;
            for (it.seek(prefix); matches(it, prefix); it.next()) {
                batch.delete(it.key());
                removed++;
            }
            it.status();
            database.write(options, batch);
            tasks -= removed;
        } catch (RocksDBException e) {
            throw new IllegalStateException("Cannot remove metrics for pipeline " + pipeline, e);
        }
    }

    @Override
    public synchronized boolean containsPipeline(PipelineLocation pipeline) {
        checkOpen();
        byte[] prefix = prefix(pipeline);
        try (RocksIterator it = database.newIterator()) {
            it.seek(prefix);
            boolean found = matches(it, prefix);
            it.status();
            return found;
        } catch (RocksDBException e) {
            throw new IllegalStateException("Cannot read metrics for pipeline " + pipeline, e);
        }
    }

    private static boolean matches(RocksIterator it, byte[] prefix) {
        return it.isValid() && Arrays.mismatch(prefix, it.key()) == prefix.length;
    }

    private byte[] key(T task) {
        return key(ROWS[0], group.apply(task), taskId.applyAsLong(task));
    }

    static byte[] key(byte family, TaskGroupLocation location, long taskId) {
        return ByteBuffer.allocate(1 + 3 * Long.BYTES + Integer.BYTES)
                .put(family)
                .putLong(location.getJobId())
                .putInt(location.getPipelineId())
                .putLong(location.getTaskGroupId())
                .putLong(taskId)
                .array();
    }

    private static byte[] prefix(PipelineLocation pipeline) {
        return prefix(ROWS[0], pipeline);
    }

    static byte[] prefix(byte family, PipelineLocation pipeline) {
        return ByteBuffer.allocate(1 + Long.BYTES + Integer.BYTES)
                .put(family)
                .putLong(pipeline.getJobId())
                .putInt(pipeline.getPipelineId())
                .array();
    }

    @Override
    public synchronized int size() {
        checkOpen();
        return tasks;
    }

    @Override
    public int activePartitionKeyCount() {
        return isEmpty() ? 0 : 1;
    }

    @Override
    public synchronized Optional<LocalStoreStatistics> localStatistics() {
        return closed
                ? Optional.empty()
                : Optional.of(
                        new LocalStoreStatistics(
                                RocksDbBackendOptions.IDENTIFIER,
                                tasks,
                                OptionalLong.empty(),
                                OptionalLong.empty()));
    }

    private void checkOpen() {
        if (closed) {
            throw new IllegalStateException("The coordinator's task metrics store is closed");
        }
    }

    @Override
    public synchronized void close() {
        if (!closed) {
            closed = true;
            database.close();
        }
    }
}
