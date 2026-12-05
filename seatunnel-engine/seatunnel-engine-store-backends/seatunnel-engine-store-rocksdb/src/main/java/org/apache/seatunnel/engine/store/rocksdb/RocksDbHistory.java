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

import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.store.FinishedJobStateStore;
import org.apache.seatunnel.engine.store.FinishedJobStore;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.ByteBuffer;
import java.time.Clock;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;
import java.util.function.Function;
import java.util.function.ToLongFunction;

/**
 * Retained history. The deadline travels with the value. A second, deadline-ordered key lets a new
 * coordinator resume expiration without scanning or deserializing every retained graph.
 */
class RocksDbHistory<V> extends RocksDbRows<Long, V> implements FinishedJobStore<V> {
    private static final Logger LOG = LoggerFactory.getLogger(RocksDbHistory.class);
    private final Clock clock;
    private final Executor notifications;
    private final byte expiryFamily;
    private final Map<UUID, BiConsumer<Long, V>> listeners = new LinkedHashMap<>();

    RocksDbHistory(
            RocksDbControlDatabase db,
            RocksDbFamily family,
            Class<? extends V> type,
            Clock clock,
            Executor notifications) {
        super(db, family, Long.class, type);
        this.clock = clock;
        this.notifications = notifications;
        this.expiryFamily = family.expiryPrefix();
    }

    private byte[] index(long deadline, long jobId) {
        if (deadline == 0) {
            return null;
        }
        return ByteBuffer.allocate(1 + 2 * Long.BYTES)
                .put(expiryFamily)
                .putLong(deadline)
                .putLong(jobId)
                .array();
    }

    @Override
    V readValue(byte[] stored) {
        return super.readValue(Arrays.copyOfRange(stored, Long.BYTES, stored.length));
    }

    @Override
    public void put(Long key, V value) {
        putWithExpiry(key, value, 0);
    }

    @Override
    public void putWithExpiry(Long key, V value, int minutes) {
        if (minutes < 0) {
            throw new IllegalArgumentException("History retention must be nonnegative");
        }
        long deadline =
                minutes == 0
                        ? 0
                        : Math.addExact(clock.millis(), TimeUnit.MINUTES.toMillis(minutes));
        byte[] record = value(value);
        byte[] stored =
                ByteBuffer.allocate(Long.BYTES + record.length)
                        .putLong(deadline)
                        .put(record)
                        .array();
        synchronized (database) {
            byte[] row = row(key);
            byte[] previous = database.get(row);
            database.update(
                    row,
                    stored,
                    previous == null ? null : index(ByteBuffer.wrap(previous).getLong(), key),
                    index(deadline, key));
        }
    }

    @Override
    public void remove(Long key) {
        synchronized (database) {
            byte[] row = row(key);
            byte[] stored = database.get(row);
            if (stored != null) {
                database.update(row, null, index(ByteBuffer.wrap(stored).getLong(), key), null);
            }
        }
    }

    @Override
    public V get(Long key) {
        synchronized (database) {
            byte[] stored = database.get(row(key));
            if (stored == null) {
                return null;
            }
            long deadline = ByteBuffer.wrap(stored).getLong();
            if (deadline != 0 && clock.millis() >= deadline) {
                expire(key, stored, deadline);
                return null;
            }
            return readValue(stored);
        }
    }

    @Override
    public boolean containsKey(Long key) {
        synchronized (database) {
            expireDue();
            return super.containsKey(key);
        }
    }

    @Override
    public V computeIfAbsent(Long key, Function<Long, V> mapping) {
        synchronized (database) {
            V current = get(key);
            if (current == null) {
                current = mapping.apply(key);
                if (current != null) {
                    put(key, current);
                }
            }
            return current;
        }
    }

    void expireDue() {
        synchronized (database) {
            long now = clock.millis();
            database.scanKeys(
                    new byte[] {expiryFamily},
                    key -> {
                        ByteBuffer fields = ByteBuffer.wrap(key, 1, 2 * Long.BYTES);
                        long deadline = fields.getLong();
                        if (deadline > now) {
                            return false;
                        }
                        long jobId = fields.getLong();
                        byte[] stored = database.get(row(jobId));
                        if (stored != null && ByteBuffer.wrap(stored).getLong() == deadline) {
                            expire(jobId, stored, deadline);
                        }
                        return true;
                    });
        }
    }

    private void expire(long key, byte[] stored, long deadline) {
        database.update(row(key), null, index(deadline, key), null);
        if (!listeners.isEmpty()) {
            V oldValue = readValue(stored);
            Collection<BiConsumer<Long, V>> recipients = new ArrayList<>(listeners.values());
            // Expiry can clean up logs on remote workers. Run callbacks outside the database lock.
            notifications.execute(
                    () -> {
                        for (BiConsumer<Long, V> listener : recipients) {
                            try {
                                listener.accept(key, oldValue);
                            } catch (RuntimeException e) {
                                LOG.warn(
                                        "Error notifying the history expiry listener for job {}",
                                        key,
                                        e);
                            }
                        }
                    });
        }
    }

    @Override
    public UUID addExpiryListener(BiConsumer<Long, V> listener) {
        synchronized (database) {
            UUID id = UUID.randomUUID();
            listeners.put(id, Objects.requireNonNull(listener));
            return id;
        }
    }

    @Override
    public void removeExpiryListener(UUID id) {
        synchronized (database) {
            listeners.remove(id);
        }
    }

    @Override
    public boolean isEmpty() {
        synchronized (database) {
            expireDue();
            return super.isEmpty();
        }
    }

    @Override
    public int size() {
        synchronized (database) {
            expireDue();
            return super.size();
        }
    }

    @Override
    public Collection<V> values() {
        synchronized (database) {
            expireDue();
            return super.values();
        }
    }

    static final class Status<S> extends RocksDbHistory<S>
            implements FinishedJobStateStore<S, JobStatus> {
        private final ToLongFunction<S> jobId;
        private final Function<S, JobStatus> status;

        Status(
                RocksDbControlDatabase db,
                Class<? extends S> type,
                Clock clock,
                Executor notifications,
                ToLongFunction<S> jobId,
                Function<S, JobStatus> status) {
            super(db, RocksDbFamily.FINISHED_STATES, type, clock, notifications);
            this.jobId = jobId;
            this.status = status;
        }

        @Override
        public Map<JobStatus, Long> countByStatus(Set<Long> activeJobIds) {
            Map<JobStatus, Long> counts = new EnumMap<>(JobStatus.class);
            synchronized (database) {
                expireDue();
                database.scan(
                        new byte[] {family},
                        (ignored, bytes) -> {
                            S record = readValue(bytes);
                            if (!activeJobIds.contains(jobId.applyAsLong(record))) {
                                counts.merge(status.apply(record), 1L, Long::sum);
                            }
                        });
            }
            return counts;
        }
    }
}
