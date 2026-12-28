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
import org.apache.seatunnel.engine.server.common.statestore.cleanup.CleanupStateStore;

import java.util.concurrent.locks.ReentrantLock;

/**
 * Deferred cleanup records held in process memory.
 *
 * <p>Conditional removal and replacement are map compare-and-set operations. The per-key lock is a
 * fixed stripe lock: a key always maps to the same lock, so two cleanups of one pipeline exclude
 * each other, at the price of unrelated keys occasionally sharing a lock. A fixed stripe keeps the
 * lock table bounded; keying a lock map by record would grow with churn and hit the usual
 * remove-while-acquiring race.
 *
 * @param <K> key type
 * @param <V> record type
 */
@Experimental
public class InMemoryCleanupStateStore<K, V> extends InMemoryStateStore<K, V>
        implements CleanupStateStore<K, V> {

    private static final int LOCK_STRIPES = 64;

    private final ReentrantLock[] locks = new ReentrantLock[LOCK_STRIPES];

    public InMemoryCleanupStateStore() {
        for (int i = 0; i < LOCK_STRIPES; i++) {
            locks[i] = new ReentrantLock();
        }
    }

    @Override
    public boolean remove(K key, V value) {
        return values.remove(key, value);
    }

    @Override
    public boolean replace(K key, V oldValue, V newValue) {
        return values.replace(key, oldValue, newValue);
    }

    @Override
    public void lock(K key) {
        lockOf(key).lock();
    }

    @Override
    public void unlock(K key) {
        lockOf(key).unlock();
    }

    private ReentrantLock lockOf(K key) {
        return locks[Math.floorMod(key.hashCode(), LOCK_STRIPES)];
    }
}
