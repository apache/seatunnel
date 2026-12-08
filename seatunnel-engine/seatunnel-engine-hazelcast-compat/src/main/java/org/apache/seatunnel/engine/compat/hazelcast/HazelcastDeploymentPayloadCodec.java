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

package org.apache.seatunnel.engine.compat.hazelcast;

import org.apache.seatunnel.engine.serializer.api.DeploymentPayloadCodec;
import org.apache.seatunnel.engine.server.task.TaskGroupDeployment;
import org.apache.seatunnel.engine.server.task.TaskGroupImmutableInformation;

import com.hazelcast.internal.serialization.Data;
import com.hazelcast.internal.serialization.SerializationService;
import com.hazelcast.internal.serialization.impl.HeapData;
import com.hazelcast.jet.impl.execution.init.CustomClassLoadedObject;

import java.util.AbstractList;
import java.util.List;
import java.util.Objects;
import java.util.function.Function;

/** Adapts the original 3.1 nested Hazelcast Data encoding for job descriptions and worker tasks. */
public final class HazelcastDeploymentPayloadCodec implements DeploymentPayloadCodec {
    private final SerializationService service;

    public HazelcastDeploymentPayloadCodec(SerializationService service) {
        this.service = Objects.requireNonNull(service, "service");
    }

    @Override
    public byte[] encode(Object value) {
        return bytes(service.toData(LegacyJobPayloads.wireValue(value)));
    }

    @Override
    public <T> T decode(byte[] payload, Class<T> type, ClassLoader classLoader) {
        Data data = data(payload);
        Object value =
                classLoader == null
                        ? service.toObject(data)
                        : CustomClassLoadedObject.deserializeWithCustomClassLoader(
                                service, classLoader, data);
        if (type == TaskGroupDeployment.class && value instanceof TaskGroupImmutableInformation) {
            return type.cast(((TaskGroupImmutableInformation) value).deployment());
        }
        return type.cast(value);
    }

    /** Recreates the Data container expected by the 3.1 reader, including its null marker. */
    public static Data data(byte[] payload) {
        return payload == null ? null : new HeapData(payload);
    }

    /** Extracts the complete envelope, including the serializer type and partition hash. */
    public static byte[] bytes(Data data) {
        return data == null ? null : data.toByteArray();
    }

    /**
     * The 3.1 descriptor accessors returned live mutable lists. Retain that behavior when
     * presenting an encoded deployment through the old API, without retaining two copies.
     */
    public static List<Data> asDataList(List<byte[]> payloads) {
        return payloads == null
                ? null
                : view(
                        payloads,
                        HazelcastDeploymentPayloadCodec::data,
                        HazelcastDeploymentPayloadCodec::bytes);
    }

    /** Presents the caller's legacy list as payloads, including subsequent edits to that list. */
    public static List<byte[]> asPayloadList(List<Data> values) {
        return values == null
                ? null
                : view(
                        values,
                        HazelcastDeploymentPayloadCodec::bytes,
                        HazelcastDeploymentPayloadCodec::data);
    }

    private static <S, T> List<T> view(List<S> source, Function<S, T> read, Function<T, S> write) {
        return new AbstractList<T>() {
            @Override
            public T get(int index) {
                return read.apply(source.get(index));
            }

            @Override
            public int size() {
                return source.size();
            }

            @Override
            public T set(int index, T value) {
                return read.apply(source.set(index, write.apply(value)));
            }

            @Override
            public void add(int index, T value) {
                source.add(index, write.apply(value));
                modCount++;
            }

            @Override
            public T remove(int index) {
                T value = read.apply(source.remove(index));
                modCount++;
                return value;
            }
        };
    }
}
