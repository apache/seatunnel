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

package org.apache.seatunnel.architecture.rules;

import java.lang.reflect.Method;
import java.util.Collection;
import java.util.Optional;

/** Checks connector contracts on the registered Factory's module classpath. */
public final class ConnectorSpecificationRules {
    private static final String FACTORY_PACKAGE = "org.apache.seatunnel.api.table.factory.";
    private static final String CATALOG_OPTIONS =
            "org.apache.seatunnel.api.options.SinkConnectorCommonOptions";
    private static final String SINK = "org.apache.seatunnel.api.sink.SeaTunnelSink";
    private static final String MULTI_TABLE_SINK =
            "org.apache.seatunnel.api.sink.SupportMultiTableSink";

    private ConnectorSpecificationRules() {}

    /**
     * Hive still requires separate validation of these methods because of its external
     * dependencies.
     */
    public static boolean isCheckedFactory(String simpleName) {
        return !"HiveSourceFactory".equals(simpleName) && !"HiveSinkFactory".equals(simpleName);
    }

    /** Resolves the sink class by the same naming convention as the distribution check. */
    public static String sinkClassName(String factoryName, String simpleName) {
        return factoryName.replace(simpleName, simpleName.replace("Factory", ""));
    }

    /** Checks a source with a Factory implementation and signals when it supersedes the old SPI. */
    public static boolean checkSource(Object factory, Class<?> sourceFactory)
            throws ReflectiveOperationException {
        Class<?> factoryClass = factory.getClass();
        if (!isCheckedFactory(factoryClass.getSimpleName())
                || !declaredMethod(
                                factoryClass,
                                "createSource",
                                Class.forName(FACTORY_PACKAGE + "TableSourceFactoryContext"))
                        .isPresent()) {
            return false;
        }

        Class<?> source = (Class<?>) sourceFactory.getMethod("getSourceClass").invoke(factory);
        requireAbsent(source, "prepare");
        requireAbsent(source, "getProducedType");
        if (!declaredMethod(source, "getProducedCatalogTables").isPresent()) {
            throw new IllegalStateException(
                    source.getName() + " must implement getProducedCatalogTables()");
        }
        return true;
    }

    /** Checks a sink with a Factory implementation and signals when it supersedes the old SPI. */
    public static boolean checkSink(Object factory) throws ReflectiveOperationException {
        Class<?> factoryClass = factory.getClass();
        String factoryName = factoryClass.getSimpleName();
        if (!isCheckedFactory(factoryName)
                || !declaredMethod(
                                factoryClass,
                                "createSink",
                                Class.forName(FACTORY_PACKAGE + "TableSinkFactoryContext"))
                        .isPresent()) {
            return false;
        }

        Class<?> sink =
                Class.forName(
                                sinkClassName(factoryClass.getName(), factoryName),
                                false,
                                factoryClass.getClassLoader())
                        .asSubclass(Class.forName(SINK));
        requireAbsent(sink, "prepare");
        requireAbsent(
                sink,
                "setTypeInfo",
                Class.forName("org.apache.seatunnel.api.table.type.SeaTunnelRowType"));
        requireAbsent(sink, "getConsumedType");
        boolean returnsOptional =
                declaredMethod(sink, "getWriteCatalogTable")
                        .map(method -> method.getReturnType().equals(Optional.class))
                        .orElse(false);
        if (!returnsOptional) {
            throw new IllegalStateException(
                    sink.getName()
                            + " must implement getWriteCatalogTable() returning Optional<CatalogTable>");
        }

        if (Class.forName(MULTI_TABLE_SINK).isAssignableFrom(sink)) {
            Object replica =
                    Class.forName(CATALOG_OPTIONS).getField("MULTI_TABLE_SINK_REPLICA").get(null);
            if (!optionalOptions(factory).contains(replica)) {
                throw missingOptionalOption(factory, optionKey(replica));
            }
        }
        return true;
    }

    /** Checks the registered Transform Factory's table-transform option by key. */
    public static void checkTransformOption(Object factory, Object expected)
            throws ReflectiveOperationException {
        String key = optionKey(expected);
        for (Object option : optionalOptions(factory)) {
            if (key.equals(optionKey(option))) {
                return;
            }
        }
        throw missingOptionalOption(factory, key);
    }

    private static Collection<?> optionalOptions(Object factory)
            throws ReflectiveOperationException {
        Object rule =
                Class.forName(FactoryRegistrationRules.FACTORY)
                        .getMethod("optionRule")
                        .invoke(factory);
        return (Collection<?>) rule.getClass().getMethod("getOptionalOptions").invoke(rule);
    }

    private static String optionKey(Object option) throws ReflectiveOperationException {
        return (String) option.getClass().getMethod("key").invoke(option);
    }

    private static IllegalStateException missingOptionalOption(Object factory, String key) {
        return new IllegalStateException(
                factory.getClass().getName() + " must declare " + key + " as an optional option");
    }

    private static void requireAbsent(Class<?> type, String name, Class<?>... parameterTypes) {
        if (declaredMethod(type, name, parameterTypes).isPresent()) {
            throw new IllegalStateException(
                    type.getName() + " must remove obsolete method " + name);
        }
    }

    private static Optional<Method> declaredMethod(
            Class<?> type, String name, Class<?>... parameterTypes) {
        for (Class<?> owner = type; owner != null; owner = owner.getSuperclass()) {
            try {
                return Optional.of(owner.getDeclaredMethod(name, parameterTypes));
            } catch (NoSuchMethodException ignored) {
                // Continue through the class hierarchy, as in the distribution specification.
            }
        }
        return Optional.empty();
    }
}
