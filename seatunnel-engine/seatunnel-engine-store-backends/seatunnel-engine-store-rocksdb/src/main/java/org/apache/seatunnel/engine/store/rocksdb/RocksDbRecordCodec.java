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

import io.protostuff.CollectionSchema;
import io.protostuff.LinkedBuffer;
import io.protostuff.MapSchema;
import io.protostuff.ProtostuffIOUtil;
import io.protostuff.Schema;
import io.protostuff.runtime.DefaultIdStrategy;
import io.protostuff.runtime.IdStrategy;
import io.protostuff.runtime.RuntimeSchema;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Local control records. The store supplies each table's root type. Collections inside an engine
 * record are restored by value, including immutable lists in job graph options and measurements.
 * The private schema registry leaves the released checkpoint and MapStore codecs untouched.
 */
final class RocksDbRecordCodec {
    private static final DefaultIdStrategy TYPES = types();

    private RocksDbRecordCodec() {}

    static <T> byte[] encode(T value, Class<? extends T> type) {
        Objects.requireNonNull(value);
        type.cast(value);
        if (enveloped(type)) {
            return write(new Value(value), Value.class);
        }
        return write(type.cast(value), type);
    }

    private static <T> byte[] write(T value, Class<? extends T> type) {
        @SuppressWarnings("unchecked")
        Schema<T> schema = (Schema<T>) RuntimeSchema.getSchema(type, TYPES);
        return ProtostuffIOUtil.toByteArray(value, schema, LinkedBuffer.allocate());
    }

    static <T> T decode(byte[] bytes, Class<? extends T> type) {
        if (enveloped(type)) {
            return type.cast(read(bytes, Value.class).value);
        }
        return read(bytes, type);
    }

    private static <T> T read(byte[] bytes, Class<T> type) {
        Schema<T> schema = RuntimeSchema.getSchema(type, TYPES);
        T value = schema.newMessage();
        ProtostuffIOUtil.mergeFrom(bytes, value, schema);
        return value;
    }

    private static boolean enveloped(Class<?> type) {
        return type == Object.class
                || type.isArray()
                || type.isEnum()
                || type.getName().startsWith("java.");
    }

    private static DefaultIdStrategy types() {
        DefaultIdStrategy types =
                new DefaultIdStrategy(
                        IdStrategy.DEFAULT_FLAGS
                                | IdStrategy.PRESERVE_NULL_ELEMENTS
                                | IdStrategy.ENUMS_BY_NAME);
        // Discover JDK collection implementation types from their public factories. Protostuff
        // normally tries to instantiate those exact classes, then add elements to them.
        for (Collection<?> sample :
                List.of(
                        List.of(),
                        List.of(1),
                        List.of(1, 2, 3),
                        Set.of(),
                        Set.of(1),
                        Set.of(1, 2, 3),
                        Arrays.asList(1))) {
            types.registerCollection(
                    new CollectionSchema.MessageFactory() {
                        @Override
                        public <E> Collection<E> newMessage() {
                            return sample instanceof Set
                                    ? new LinkedHashSet<>()
                                    : new ArrayList<>();
                        }

                        @Override
                        public Class<?> typeClass() {
                            return sample.getClass();
                        }
                    });
        }
        for (Map<?, ?> sample : List.of(Map.of(), Map.of(1, 1), Map.of(1, 1, 2, 2))) {
            types.registerMap(
                    new MapSchema.MessageFactory() {
                        @Override
                        public <K, V> Map<K, V> newMessage() {
                            return new HashMap<>();
                        }

                        @Override
                        public Class<?> typeClass() {
                            return sample.getClass();
                        }
                    });
        }
        return types;
    }

    private static final class Value {
        private Object value;

        private Value() {}

        private Value(Object value) {
            this.value = value;
        }
    }
}
