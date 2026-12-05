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

package org.apache.seatunnel.engine.server.rpc;

import org.apache.seatunnel.api.source.SourceEvent;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InvalidClassException;
import java.io.ObjectInputFilter;
import java.io.ObjectInputStream;
import java.io.ObjectStreamClass;
import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Proxy;
import java.lang.reflect.Type;
import java.net.ProtocolException;
import java.time.temporal.TemporalAccessor;
import java.time.temporal.TemporalAmount;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Set;

/** Reads a connector event in the receiving task's class loader after member authentication. */
final class SourceEventPayload {
    private static final int MAX_GRAPH_DEPTH = 128;
    private static final int MAX_REFERENCES = 1_000_000;
    private static final Set<Class<?>> VALUES =
            new HashSet<>(
                    Arrays.asList(
                            Boolean.class,
                            Byte.class,
                            Short.class,
                            Integer.class,
                            Long.class,
                            Float.class,
                            Double.class,
                            Character.class,
                            Number.class,
                            String.class,
                            Object.class,
                            Enum.class,
                            java.math.BigInteger.class,
                            java.math.BigDecimal.class,
                            java.util.UUID.class,
                            java.util.Date.class,
                            java.util.ArrayList.class,
                            java.util.LinkedList.class,
                            java.util.HashSet.class,
                            java.util.LinkedHashSet.class,
                            java.util.HashMap.class,
                            java.util.LinkedHashMap.class,
                            java.util.Map.Entry.class));

    private SourceEventPayload() {}

    static SourceEvent read(String name, byte[] bytes, ClassLoader loader)
            throws IOException, ClassNotFoundException {
        Class<?> declared = Class.forName(name, false, loader);
        if (!SourceEvent.class.isAssignableFrom(declared) || Proxy.isProxyClass(declared)) {
            throw new InvalidClassException(name, "Expected a connector SourceEvent");
        }
        try (ObjectInputStream in =
                new ObjectInputStream(new ByteArrayInputStream(bytes)) {
                    @Override
                    protected Class<?> resolveClass(ObjectStreamClass desc)
                            throws ClassNotFoundException {
                        return Class.forName(desc.getName(), false, loader);
                    }

                    @Override
                    protected Class<?> resolveProxyClass(String[] interfaces)
                            throws InvalidClassException {
                        throw new InvalidClassException("Serialized RPC proxies are unsupported");
                    }
                }) {
            Set<Class<?>> declaredTypes = new HashSet<>();
            declaredTypes.add(declared);
            Set<Class<?>> examined = new HashSet<>();
            ObjectInputFilter processFilter = ObjectInputFilter.Config.getSerialFilter();
            in.setObjectInputFilter(
                    info -> {
                        if ((processFilter != null
                                        && processFilter.checkInput(info)
                                                == ObjectInputFilter.Status.REJECTED)
                                || info.depth() > MAX_GRAPH_DEPTH
                                || info.references() > MAX_REFERENCES
                                || info.arrayLength() > bytes.length) {
                            return ObjectInputFilter.Status.REJECTED;
                        }
                        Class<?> type = info.serialClass();
                        if (type == null) {
                            return ObjectInputFilter.Status.UNDECIDED;
                        }
                        if (info.depth() == 1 && type != declared) {
                            return ObjectInputFilter.Status.REJECTED;
                        }
                        while (type.isArray()) {
                            type = type.getComponentType();
                        }
                        if (!permitted(type, declared, declaredTypes)) {
                            return ObjectInputFilter.Status.REJECTED;
                        }
                        if (type.getClassLoader() != null && examined.add(type)) {
                            addFieldTypes(type, declaredTypes);
                        }
                        return ObjectInputFilter.Status.ALLOWED;
                    });
            Object value = in.readObject();
            if (value == null || value.getClass() != declared) {
                throw new ProtocolException("Unexpected connector event type");
            }
            return (SourceEvent) value;
        }
    }

    private static boolean permitted(
            Class<?> type, Class<?> eventType, Set<Class<?>> declaredTypes) {
        if (type.isPrimitive() || VALUES.contains(type)) {
            return true;
        }
        if (type.getClassLoader() == null) {
            String name = type.getName();
            return name.equals("java.time.Ser")
                    || TemporalAccessor.class.isAssignableFrom(type)
                    || TemporalAmount.class.isAssignableFrom(type)
                    || name.equals("java.util.Arrays$ArrayList")
                    || name.equals("java.util.CollSer")
                    || name.startsWith("java.util.Collections$")
                    || name.startsWith("java.util.ImmutableCollections$");
        }
        // A connector may include its own split, offset and table identity types. Do not resolve
        // unrelated application/server classes just because they are visible to the child loader.
        // A dependency JAR can define a connector field type, such as Debezium's TableId. Its
        // declaration on the event (or a nested value) is the trust boundary for that dependency.
        for (Class<?> field : declaredTypes) {
            if (field.isAssignableFrom(type)) {
                return true;
            }
        }
        return type.getClassLoader() == eventType.getClassLoader()
                && eventType.getProtectionDomain().getCodeSource() != null
                && eventType
                        .getProtectionDomain()
                        .getCodeSource()
                        .equals(type.getProtectionDomain().getCodeSource());
    }

    private static void addFieldTypes(Class<?> owner, Set<Class<?>> result) {
        for (Class<?> type = owner;
                type != null && type.getClassLoader() != null;
                type = type.getSuperclass()) {
            result.add(type);
            for (Field field : type.getDeclaredFields()) {
                int modifiers = field.getModifiers();
                if (!Modifier.isStatic(modifiers) && !Modifier.isTransient(modifiers)) {
                    addType(field.getGenericType(), result);
                }
            }
        }
    }

    private static void addType(Type type, Set<Class<?>> result) {
        if (type instanceof Class<?>) {
            Class<?> declared = (Class<?>) type;
            while (declared.isArray()) {
                declared = declared.getComponentType();
            }
            // Broad platform interfaces (Object, Serializable, List, etc.) cannot authorize
            // arbitrary implementation classes. Platform value types are checked explicitly.
            if (declared.getClassLoader() != null) {
                result.add(declared);
            }
        } else if (type instanceof ParameterizedType) {
            ParameterizedType parameterized = (ParameterizedType) type;
            addType(parameterized.getRawType(), result);
            for (Type argument : parameterized.getActualTypeArguments()) {
                addType(argument, result);
            }
        }
    }
}
