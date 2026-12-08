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

package org.apache.seatunnel.architecture;

import org.apache.seatunnel.architecture.rules.ConnectorSpecificationRules;
import org.apache.seatunnel.architecture.rules.FactoryRegistrationRules;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

import java.io.IOException;
import java.io.Reader;
import java.lang.reflect.Method;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Properties;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Loads registered factories on the Maven test classpath of their owning module. */
@EnabledIfSystemProperty(named = "architecture.moduleFactoryChecks", matches = "true")
@Tag("architecture")
class PluginFactorySpecificationTest {
    private static final String SOURCE = "org.apache.seatunnel.api.source.SeaTunnelSource";
    private static final String SINK = "org.apache.seatunnel.api.sink.SeaTunnelSink";
    private static final String TRANSFORM = "org.apache.seatunnel.api.transform.SeaTunnelTransform";
    private static final String FACTORY_PACKAGE = "org.apache.seatunnel.api.table.factory.";
    private static final String TRANSFORM_OPTIONS =
            "org.apache.seatunnel.transform.common.TransformCommonOptions";
    private static final String PLUGIN_MAPPINGS = "plugin-mapping.properties";

    /**
     * Validates registered Factory providers on their owning module's test classpath.
     *
     * <p>API and Connector modules write inventories for the cross-module SPI check. The Transform
     * module verifies the options of its registered factories.
     *
     * @throws Exception if service registrations, providers or inventory files cannot be processed
     */
    @Test
    void registeredFactoriesFollowTheirSpecifications() throws Exception {
        Path repository = Paths.get(System.getProperty("architecture.repoRoot")).toRealPath();
        Path module = Paths.get("").toRealPath();
        Path services = module.resolve("target/classes/META-INF/services");

        Set<String> legacyTransforms = readProviders(services.resolve(TRANSFORM));
        assertTrue(
                legacyTransforms.isEmpty(),
                () -> "Transform providers must use the Factory SPI: " + legacyTransforms);
        List<Object> factories =
                loadFactories(services, PluginFactorySpecificationTest.class.getClassLoader());
        if (module.equals(repository.resolve("seatunnel-transforms-v2"))) {
            checkTransforms(factories);
            return;
        }

        boolean connector = module.startsWith(repository.resolve("seatunnel-connectors-v2"));
        assertTrue(
                connector || module.equals(repository.resolve("seatunnel-api")),
                () -> "Unexpected Factory check module " + module);
        checkConnectors(repository, services, connector, factories);
    }

    /** Instantiate every owned Factory before filtering by role, as runtime discovery does. */
    static List<Object> loadFactories(Path services, ClassLoader loader) throws Exception {
        Class<?> type = Class.forName(FactoryRegistrationRules.FACTORY, false, loader);
        List<Object> factories = new ArrayList<>();
        for (String name : readProviders(services.resolve(FactoryRegistrationRules.FACTORY))) {
            try {
                factories.add(
                        Class.forName(name, false, loader)
                                .asSubclass(type)
                                .getConstructor()
                                .newInstance());
            } catch (ReflectiveOperationException | LinkageError e) {
                throw new IllegalStateException("Cannot instantiate registered Factory " + name, e);
            }
        }
        return factories;
    }

    private static void checkConnectors(
            Path repository, Path services, boolean connector, List<Object> factories)
            throws Exception {
        Class<?> sourceFactory = Class.forName(FACTORY_PACKAGE + "TableSourceFactory");
        Class<?> sinkFactory = Class.forName(FACTORY_PACKAGE + "TableSinkFactory");
        Method identifier =
                Class.forName(FactoryRegistrationRules.FACTORY).getMethod("factoryIdentifier");
        Set<String> actual = new HashSet<>();
        Properties spi = new Properties();
        for (Object factory : factories) {
            String name = factory.getClass().getName();
            boolean source = sourceFactory.isInstance(factory);
            boolean sink = sinkFactory.isInstance(factory);
            if (!source && !sink) {
                continue;
            }
            String id = (String) identifier.invoke(factory);
            if (source) {
                addMapping(actual, "source", id, name);
                if (ConnectorSpecificationRules.checkSource(factory, sourceFactory)) {
                    ConnectorSpiConflictTest.recordFactory(spi, "source", id, name);
                }
            }
            if (sink) {
                addMapping(actual, "sink", id, name);
                if (ConnectorSpecificationRules.checkSink(factory)) {
                    ConnectorSpiConflictTest.recordFactory(spi, "sink", id, name);
                }
            }
        }
        String artifact = System.getProperty("architecture.artifactId");
        if (connector) {
            Properties mappings = new Properties();
            try (Reader reader = Files.newBufferedReader(repository.resolve(PLUGIN_MAPPINGS))) {
                mappings.load(reader);
            }
            checkMappings(artifact, mappings, actual);
        }
        recordLegacyProviders(services, SOURCE, "source", spi);
        recordLegacyProviders(services, SINK, "sink", spi);
        ConnectorSpiConflictTest.write(
                Paths.get(System.getProperty("architecture.spiReports")), artifact, spi);
    }

    private static void checkTransforms(List<Object> factories) throws Exception {
        Class<?> transformFactory = Class.forName(FACTORY_PACKAGE + "TableTransformFactory");
        Method identifier = transformFactory.getMethod("factoryIdentifier");
        Object option = Class.forName(TRANSFORM_OPTIONS).getField("MULTI_TABLES").get(null);
        Set<String> identifiers = new TreeSet<>();
        for (Object factory : factories) {
            String id = (String) identifier.invoke(transformFactory.cast(factory));
            assertTrue(identifiers.add(id), () -> "Duplicate built-in Transform identifier: " + id);
            ConnectorSpecificationRules.checkTransformOption(factory, option);
        }
        // Keep this inventory independent of the SPI descriptor and the classes under test.
        assertEquals(
                new TreeSet<>(
                        Arrays.asList(
                                "Calcite",
                                "Copy",
                                "DataValidator",
                                "DefineSinkType",
                                "DynamicCompile",
                                "Embedding",
                                "FieldEncrypt",
                                "FieldMapper",
                                "FieldRename",
                                "Filter",
                                "FilterRowKind",
                                "JsonPath",
                                "LLM",
                                "Metadata",
                                "Python",
                                "RegexExtract",
                                "Replace",
                                "RowKindExtractor",
                                "Split",
                                "Sql",
                                "TableFilter",
                                "TableMerge",
                                "TableRename",
                                "TextChunk")),
                identifiers,
                "Update the built-in Transform inventory when adding or retiring a public identifier");
    }

    /** Checks both directions, so swapping names between registered artifacts fails. */
    static void checkMappings(String artifact, Properties mappings, Set<String> actual) {
        Set<String> expected = new HashSet<>();
        for (String key : mappings.stringPropertyNames()) {
            if (artifact.equals(mappings.getProperty(key))) {
                expected.add(key.toLowerCase(Locale.ROOT));
            }
        }
        if (!actual.equals(expected)) {
            Set<String> missing = new TreeSet<>(actual);
            missing.removeAll(expected);
            Set<String> stale =
                    mappings.stringPropertyNames().stream()
                            .filter(key -> artifact.equals(mappings.getProperty(key)))
                            .filter(key -> !actual.contains(key.toLowerCase(Locale.ROOT)))
                            .collect(Collectors.toCollection(TreeSet::new));
            StringBuilder message =
                    new StringBuilder("Factory SPI mapping mismatch for ")
                            .append(artifact)
                            .append(" in ")
                            .append(PLUGIN_MAPPINGS)
                            .append(".");
            if (!missing.isEmpty()) {
                message.append("\nAdd or correct mappings for ")
                        .append(missing)
                        .append(" to point to ")
                        .append(artifact)
                        .append(".");
            }
            if (!stale.isEmpty()) {
                message.append("\nRemove or correct stale mappings ").append(stale).append(".");
            }
            throw new IllegalStateException(message.toString());
        }
    }

    /** Reads owned service entries as ServiceLoader does, including comments and duplicates. */
    static Set<String> readProviders(Path services) throws IOException {
        if (Files.notExists(services)) {
            return Collections.emptySet();
        }
        try (Stream<String> lines = Files.lines(services)) {
            return lines.map(line -> line.split("#", 2)[0].trim())
                    .filter(name -> !name.isEmpty())
                    .collect(Collectors.toCollection(LinkedHashSet::new));
        }
    }

    private static void recordLegacyProviders(
            Path services, String service, String role, Properties entries) throws Exception {
        Set<String> providers = readProviders(services.resolve(service));
        if (providers.isEmpty()) {
            return;
        }
        Class<?> type = Class.forName(service);
        Method pluginName = type.getMethod("getPluginName");
        for (String name : providers) {
            Object provider = Class.forName(name).asSubclass(type).getConstructor().newInstance();
            ConnectorSpiConflictTest.recordLegacy(
                    entries, role, (String) pluginName.invoke(provider), name);
        }
    }

    private static void addMapping(Set<String> mappings, String role, String id, String provider) {
        String key = "seatunnel." + role + "." + id.toLowerCase(Locale.ROOT);
        if (!mappings.add(key)) {
            throw new IllegalStateException(provider + " duplicates factory mapping " + key);
        }
    }
}
