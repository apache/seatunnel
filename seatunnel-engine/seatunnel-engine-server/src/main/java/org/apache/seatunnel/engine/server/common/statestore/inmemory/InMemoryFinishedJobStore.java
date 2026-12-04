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

package org.apache.seatunnel.engine.server.common.statestore.inmemory;

import org.apache.seatunnel.api.annotation.Experimental;
import org.apache.seatunnel.engine.server.common.statestore.finished.FinishedJobStore;

import java.util.ArrayList;
import java.util.Collection;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;
import java.util.function.Function;

/**
 * Finished job history held in process memory with the same time to live.
 *
 * <p>Every timer removes the entry only when it still holds the value it was scheduled for, so a
 * record rewritten after the timer was armed survives. Expiry then notifies the registered
 * listeners, which is how the engine releases job logs and accounts for cleanup.
 *
 * @param <V> record type
 */
@Experimental
public class InMemoryFinishedJobStore<V> implements FinishedJobStore<V> {

    private static final AtomicInteger THREAD_COUNTER = new AtomicInteger();

    private static final ScheduledExecutorService EXPIRER =
            Executors.newSingleThreadScheduledExecutor(
                    runnable -> {
                        Thread thread =
                                new Thread(
                                        runnable,
                                        "seatunnel-finished-job-expiry-"
                                                + THREAD_COUNTER.incrementAndGet());
                        thread.setDaemon(true);
                        return thread;
                    });

    private final ConcurrentHashMap<Long, V> values = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<Long, ScheduledFuture<?>> expirations =
            new ConcurrentHashMap<>();
    private final ConcurrentHashMap<UUID, BiConsumer<Long, V>> listeners =
            new ConcurrentHashMap<>();

    @Override
    public V get(Long key) {
        return values.get(key);
    }

    @Override
    public void put(Long key, V value) {
        values.put(key, value);
    }

    @Override
    public V putIfAbsent(Long key, V value) {
        return values.putIfAbsent(key, value);
    }

    @Override
    public void remove(Long key) {
        values.remove(key);
        cancelExpiration(key);
    }

    @Override
    public boolean containsKey(Long key) {
        return values.containsKey(key);
    }

    @Override
    public boolean isEmpty() {
        return values.isEmpty();
    }

    @Override
    public int size() {
        return values.size();
    }

    @Override
    public void putWithExpiry(Long key, V value, int expireMinutes) {
        values.put(key, value);
        cancelExpiration(key);
        ScheduledFuture<?> expiration =
                EXPIRER.schedule(() -> expire(key, value), expireMinutes, TimeUnit.MINUTES);
        expirations.put(key, expiration);
    }

    @Override
    public V computeIfAbsent(Long key, Function<Long, V> mappingFunction) {
        return values.computeIfAbsent(key, mappingFunction);
    }

    @Override
    public Collection<V> values() {
        return new ArrayList<>(values.values());
    }

    @Override
    public UUID addExpiryListener(BiConsumer<Long, V> listener) {
        UUID id = UUID.randomUUID();
        listeners.put(id, listener);
        return id;
    }

    @Override
    public void removeExpiryListener(UUID listenerId) {
        if (listenerId != null) {
            listeners.remove(listenerId);
        }
    }

    private void expire(Long key, V expected) {
        if (!values.remove(key, expected)) {
            return;
        }
        expirations.remove(key);
        listeners.values().forEach(listener -> listener.accept(key, expected));
    }

    private void cancelExpiration(Long key) {
        ScheduledFuture<?> expiration = expirations.remove(key);
        if (expiration != null) {
            expiration.cancel(false);
        }
    }
}
