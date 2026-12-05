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
import org.apache.seatunnel.engine.server.common.statestore.counter.CounterStateStore;

import java.util.concurrent.ConcurrentHashMap;

/**
 * Counters held in process memory with atomic increments.
 *
 * <p>Absent keys stay absent on increment and add, as the checkpoint counter contract requires:
 * only {@link #initializeIfAbsent} creates a counter.
 *
 * @param <K> key type
 */
@Experimental
public class InMemoryCounterStateStore<K> implements CounterStateStore<K> {

    private final ConcurrentHashMap<K, Long> counters = new ConcurrentHashMap<>();

    @Override
    public boolean initializeIfAbsent(K key, long initialValue) {
        return counters.putIfAbsent(key, initialValue) == null;
    }

    @Override
    public Long get(K key) {
        return counters.get(key);
    }

    @Override
    public Long incrementAndGet(K key) {
        return counters.computeIfPresent(key, (ignored, current) -> current + 1L);
    }

    @Override
    public Long addAndGet(K key, long delta) {
        return counters.computeIfPresent(key, (ignored, current) -> current + delta);
    }

    @Override
    public void set(K key, long value) {
        counters.put(key, value);
    }

    @Override
    public void remove(K key) {
        counters.remove(key);
    }
}
