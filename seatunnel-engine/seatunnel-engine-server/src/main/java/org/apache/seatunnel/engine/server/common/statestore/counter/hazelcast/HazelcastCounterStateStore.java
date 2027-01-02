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

package org.apache.seatunnel.engine.server.common.statestore.counter.hazelcast;

import org.apache.seatunnel.engine.server.common.statestore.counter.CounterStateStore;

import com.hazelcast.map.IMap;
import com.hazelcast.query.Predicate;
import com.hazelcast.query.Predicates;

/**
 * Counter-store implementation backed by Hazelcast {@link IMap}.
 *
 * @param <K> key type
 */
public class HazelcastCounterStateStore<K> implements CounterStateStore<K> {

    /**
     * Hazelcast's reserved attribute name for the entry key, which makes a predicate select by key
     * instead of by value.
     */
    private static final String KEY_ATTRIBUTE = "__key";

    private final IMap<K, Long> iMap;

    public HazelcastCounterStateStore(IMap<K, Long> iMap) {
        this.iMap = iMap;
    }

    @Override
    public boolean initializeIfAbsent(K key, long initialValue) {
        return iMap.putIfAbsent(key, initialValue) == null;
    }

    @Override
    public Long get(K key) {
        return iMap.get(key);
    }

    @Override
    public Long incrementAndGet(K key) {
        return iMap.compute(key, (ignored, current) -> current == null ? null : current + 1L);
    }

    @Override
    public Long addAndGet(K key, long delta) {
        return iMap.compute(key, (ignored, current) -> current == null ? null : current + delta);
    }

    @Override
    public void set(K key, long value) {
        iMap.put(key, value);
    }

    @Override
    public void remove(K key) {
        iMap.remove(key);
    }

    @Override
    public void removeByKeyPrefix(String prefix) {
        // The matching keys are collected before anything is removed: the lookup runs once, on
        // the partition owners, and the removal of one key cannot influence the other keys.
        for (K key : iMap.keySet(keysWithPrefix(prefix))) {
            iMap.remove(key);
        }
    }

    /**
     * Builds a predicate that selects exactly the string keys starting with {@code prefix}.
     *
     * <p>It is expressed as a range on the key instead of a {@code LIKE} pattern: in the natural
     * string order every string with the prefix lies in {@code [prefix, exclusiveUpperBound)}, and
     * a range needs no pattern characters, so a prefix that happens to contain {@code '%'} or
     * {@code '_'} matches literally. The query evaluates on the partition owners and returns only
     * the matching keys, whatever else the map holds.
     */
    private static <K> Predicate<K, Long> keysWithPrefix(String prefix) {
        Predicate<K, Long> atOrAbovePrefix = Predicates.greaterEqual(KEY_ATTRIBUTE, prefix);
        String exclusiveUpperBound = exclusiveUpperBound(prefix);
        if (exclusiveUpperBound == null) {
            return atOrAbovePrefix;
        }
        return Predicates.and(
                atOrAbovePrefix, Predicates.lessThan(KEY_ATTRIBUTE, exclusiveUpperBound));
    }

    /**
     * Returns the smallest string that is greater than every string starting with {@code prefix},
     * or {@code null} when there is none.
     *
     * <p>The bound is the prefix with its last code unit that is not {@code Character.MAX_VALUE}
     * incremented and everything after it dropped. When every code unit is maximal no string can
     * follow the prefixed strings, so the range is open upwards.
     */
    static String exclusiveUpperBound(String prefix) {
        char[] bound = prefix.toCharArray();
        int last = bound.length - 1;
        while (last >= 0 && bound[last] == Character.MAX_VALUE) {
            last--;
        }
        if (last < 0) {
            return null;
        }
        bound[last]++;
        return new String(bound, 0, last + 1);
    }
}
