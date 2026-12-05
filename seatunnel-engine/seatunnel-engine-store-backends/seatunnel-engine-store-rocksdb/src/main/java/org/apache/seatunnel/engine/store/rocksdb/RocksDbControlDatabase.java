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

import org.rocksdb.Options;
import org.rocksdb.RocksDB;
import org.rocksdb.RocksDBException;
import org.rocksdb.RocksIterator;
import org.rocksdb.WriteBatch;
import org.rocksdb.WriteOptions;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Objects;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;
import java.util.function.BiPredicate;
import java.util.function.BooleanSupplier;
import java.util.function.Predicate;

/**
 * The coordinator's durable control records on a single POSIX filesystem. Each acknowledged change
 * is synced to the RocksDB WAL. A successor opens the same directory after the former writer
 * releases its native file lock, or the operating system releases it on process exit.
 *
 * <p>The filesystem must honor exclusive locks and synchronous writes across every candidate that
 * can mount it. An independent local volume has its own lock and records. Only the elected member
 * opens the database. An idle writer also watches the election so that it can release the lock
 * without waiting for another request.
 *
 * <p>Key zero identifies the control-state format. An empty database acquires its version on the
 * first open. The version must match before the store can access existing control records.
 */
final class RocksDbControlDatabase implements AutoCloseable {
    // The 0 prefix is reserved for the format. Control tables start at 1.
    private static final byte[] FORMAT_KEY = {0};
    private static final byte[] FORMAT_V1 =
            "seatunnel-engine-control-state/v1".getBytes(StandardCharsets.US_ASCII);
    private static final byte[] EMPTY = {};
    private static final Logger LOG = LoggerFactory.getLogger(RocksDbControlDatabase.class);

    private final Path directory;
    private final BooleanSupplier localCoordinator;
    private RocksDB db;
    private WriteOptions writes;
    private ScheduledExecutorService ownershipWatch;
    private boolean closed;
    private boolean releasing;
    private int activeIterators;

    RocksDbControlDatabase(Path directory, BooleanSupplier localCoordinator) {
        this.directory = Objects.requireNonNull(directory);
        this.localCoordinator = Objects.requireNonNull(localCoordinator);
    }

    synchronized byte[] get(byte[] key) {
        try {
            return database().get(key);
        } catch (RocksDBException failure) {
            throw storageFailure(failure);
        }
    }

    synchronized boolean contains(byte[] key) {
        try {
            return database().get(key, EMPTY) != RocksDB.NOT_FOUND;
        } catch (RocksDBException failure) {
            throw storageFailure(failure);
        }
    }

    synchronized void put(byte[] key, byte[] value) {
        try {
            database().put(writes, key, value);
        } catch (RocksDBException failure) {
            throw storageFailure(failure);
        }
    }

    synchronized void delete(byte[] key) {
        try {
            database().delete(writes, key);
        } catch (RocksDBException failure) {
            throw storageFailure(failure);
        }
    }

    /** Commits a control record and its optional previous and next expiry keys in one WAL batch. */
    synchronized void update(byte[] row, byte[] value, byte[] removeIndex, byte[] addIndex) {
        RocksDB database = database();
        try (WriteBatch batch = new WriteBatch()) {
            if (value == null) {
                batch.delete(row);
            } else {
                batch.put(row, value);
            }
            if (removeIndex != null) {
                batch.delete(removeIndex);
            }
            if (addIndex != null) {
                batch.put(addIndex, EMPTY);
            }
            database.write(writes, batch);
        } catch (RocksDBException failure) {
            throw storageFailure(failure);
        }
    }

    void scan(byte[] prefix, BiConsumer<byte[], byte[]> visitor) {
        scanWhile(
                prefix,
                (key, value) -> {
                    visitor.accept(key, value);
                    return true;
                });
    }

    /** Visits a consistent iterator view in unsigned key order until the visitor returns false. */
    void scanWhile(byte[] prefix, BiPredicate<byte[], byte[]> visitor) {
        visit(prefix, (key, iterator) -> visitor.test(key, iterator.value()));
    }

    /**
     * Visits keys without copying their values from RocksDB, stopping when the visitor returns
     * false.
     */
    void scanKeys(byte[] prefix, Predicate<byte[]> visitor) {
        visit(prefix, (key, iterator) -> visitor.test(key));
    }

    private synchronized void visit(byte[] prefix, BiPredicate<byte[], RocksIterator> visitor) {
        RocksDB database = database();
        activeIterators++;
        try (RocksIterator iterator = database.newIterator()) {
            for (iterator.seek(prefix); iterator.isValid(); iterator.next()) {
                byte[] key = iterator.key();
                if (key.length < prefix.length
                        || !Arrays.equals(prefix, 0, prefix.length, key, 0, prefix.length)) {
                    break;
                }
                requireOwner();
                if (!visitor.test(key, iterator)) {
                    break;
                }
            }
            iterator.status();
            requireOwner();
        } catch (RocksDBException failure) {
            throw storageFailure(failure);
        } finally {
            activeIterators--;
            if (releasing) {
                release();
            }
        }
    }

    private RocksDB database() {
        requireOwner();
        if (db == null) {
            RocksDB.loadLibrary();
            try (Options options = new Options().setCreateIfMissing(true)) {
                Files.createDirectories(directory);
                if (!Files.exists(directory.resolve("CURRENT"))) {
                    // A foreign or damaged directory must not become a newly created empty store.
                    try (DirectoryStream<Path> entries = Files.newDirectoryStream(directory)) {
                        if (entries.iterator().hasNext()) {
                            throw new IllegalStateException(
                                    "Expected an empty directory or existing RocksDB control state at "
                                            + directory);
                        }
                    }
                }
                db = RocksDB.open(options, directory.toString());
            } catch (IOException | RocksDBException failure) {
                // The previous writer may still be releasing this directory.
                throw new IllegalStateException(
                        "Cannot open RocksDB control state at " + directory, failure);
            }
            try {
                writes = new WriteOptions().setSync(true);
                requireOwner();
                checkFormat();
                ownershipWatch =
                        Executors.newSingleThreadScheduledExecutor(
                                runnable -> {
                                    Thread thread =
                                            new Thread(runnable, "seatunnel-rocksdb-ownership");
                                    thread.setDaemon(true);
                                    return thread;
                                });
                ownershipWatch.scheduleWithFixedDelay(this::checkIdleOwner, 1, 1, TimeUnit.SECONDS);
                requireOwner();
            } catch (RocksDBException failure) {
                throw storageFailure(failure);
            } catch (RuntimeException | Error failure) {
                release();
                throw failure;
            }
        }
        return db;
    }

    private void checkFormat() throws RocksDBException {
        byte[] marker = new byte[FORMAT_V1.length];
        int length = db.get(FORMAT_KEY, marker);
        if (length == FORMAT_V1.length && Arrays.equals(marker, FORMAT_V1)) {
            return;
        }
        if (length == RocksDB.NOT_FOUND) {
            boolean empty;
            try (RocksIterator iterator = db.newIterator()) {
                iterator.seekToFirst();
                empty = !iterator.isValid();
                iterator.status();
            }
            if (empty) {
                requireOwner();
                db.put(writes, FORMAT_KEY, FORMAT_V1);
                return;
            }
        }
        throw new IllegalStateException(
                "Incompatible RocksDB control-state format at "
                        + directory
                        + "; expected "
                        + new String(FORMAT_V1, StandardCharsets.US_ASCII));
    }

    private void requireOwner() {
        if (closed) {
            throw new IllegalStateException("RocksDB control state is closed");
        }
        if (releasing || !elected()) {
            release();
            throw new IllegalStateException("This member does not own the RocksDB control state");
        }
    }

    private boolean elected() {
        try {
            return localCoordinator.getAsBoolean();
        } catch (RuntimeException | Error failure) {
            release();
            throw failure;
        }
    }

    private synchronized void checkIdleOwner() {
        if (db != null) {
            try {
                if (!elected()) {
                    release();
                }
            } catch (RuntimeException failure) {
                LOG.warn("Released RocksDB control state after the election view failed", failure);
            }
        }
    }

    private IllegalStateException storageFailure(RocksDBException failure) {
        close();
        return new IllegalStateException(
                "Cannot access RocksDB control state at " + directory, failure);
    }

    private void release() {
        // A visitor may itself access the database. Close every cursor before closing its owner.
        releasing = activeIterators != 0;
        if (releasing) {
            return;
        }
        if (ownershipWatch != null) {
            ownershipWatch.shutdown();
            ownershipWatch = null;
        }
        if (writes != null) {
            writes.close();
            writes = null;
        }
        if (db != null) {
            db.close();
            db = null;
        }
    }

    @Override
    public synchronized void close() {
        closed = true;
        release();
    }
}
