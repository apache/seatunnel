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

import org.apache.seatunnel.engine.server.common.statestore.IterableStateStore;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.BiFunction;

/** A typed table in the coordinator database. Each compound operation holds its owner lock. */
class RocksDbRows<K, V> implements IterableStateStore<K, V> {

    final RocksDbControlDatabase database;
    final byte family;
    private final Class<K> keyType;
    private final Class<? extends V> valueType;

    RocksDbRows(
            RocksDbControlDatabase database,
            RocksDbFamily family,
            Class<K> keyType,
            Class<? extends V> valueType) {
        this.database = database;
        this.family = family.prefix;
        this.keyType = keyType;
        this.valueType = valueType;
    }

    byte[] row(K key) {
        byte[] bytes = RocksDbRecordCodec.encode(key, keyType);
        return ByteBuffer.allocate(1 + bytes.length).put(family).put(bytes).array();
    }

    K readKey(byte[] row) {
        return RocksDbRecordCodec.decode(Arrays.copyOfRange(row, 1, row.length), keyType);
    }

    byte[] value(V value) {
        return RocksDbRecordCodec.encode(value, valueType);
    }

    V readValue(byte[] bytes) {
        return RocksDbRecordCodec.decode(bytes, valueType);
    }

    @Override
    public V get(K key) {
        byte[] bytes = database.get(row(key));
        return bytes == null ? null : readValue(bytes);
    }

    @Override
    public void put(K key, V value) {
        database.put(row(key), value(value));
    }

    @Override
    public V putIfAbsent(K key, V value) {
        synchronized (database) {
            V previous = get(key);
            if (previous == null) {
                put(key, value);
            }
            return previous;
        }
    }

    @Override
    public void remove(K key) {
        database.delete(row(key));
    }

    public boolean remove(K key, V expected) {
        synchronized (database) {
            if (!matches(key, expected)) {
                return false;
            }
            remove(key);
            return true;
        }
    }

    public boolean replace(K key, V expected, V next) {
        synchronized (database) {
            if (!matches(key, expected)) {
                return false;
            }
            put(key, next);
            return true;
        }
    }

    private boolean matches(K key, V expected) {
        byte[] raw = database.get(row(key));
        return raw != null
                && (Objects.deepEquals(readValue(raw), expected)
                        || Arrays.equals(raw, value(expected)));
    }

    public V compute(K key, BiFunction<K, V, V> function) {
        synchronized (database) {
            V value = function.apply(key, get(key));
            if (value == null) {
                remove(key);
            } else {
                put(key, value);
            }
            return value;
        }
    }

    @Override
    public boolean containsKey(K key) {
        return database.contains(row(key));
    }

    @Override
    public boolean isEmpty() {
        boolean[] empty = {true};
        database.scanKeys(
                new byte[] {family},
                key -> {
                    empty[0] = false;
                    return false;
                });
        return empty[0];
    }

    @Override
    public int size() {
        int[] count = {0};
        database.scanKeys(
                new byte[] {family},
                key -> {
                    count[0]++;
                    return true;
                });
        return count[0];
    }

    public Set<K> keys() {
        Set<K> result = new LinkedHashSet<>();
        database.scanKeys(
                new byte[] {family},
                key -> {
                    result.add(readKey(key));
                    return true;
                });
        return result;
    }

    @Override
    public Collection<V> values() {
        Collection<V> values = new ArrayList<>();
        database.scan(new byte[] {family}, (key, value) -> values.add(readValue(value)));
        return values;
    }

    @Override
    public Set<Map.Entry<K, V>> entrySet() {
        Set<Map.Entry<K, V>> result = new LinkedHashSet<>();
        database.scan(
                new byte[] {family},
                (key, value) -> result.add(Map.entry(readKey(key), readValue(value))));
        return result;
    }
}
