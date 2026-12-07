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

import org.apache.seatunnel.architecture.rules.ConnectorMultiTableWriterRules;
import org.apache.seatunnel.architecture.rules.ConnectorOptionRules;
import org.apache.seatunnel.architecture.rules.LibraryDependencyRules;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import com.tngtech.archunit.core.domain.JavaClass;
import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.domain.JavaModifier;
import com.tngtech.archunit.lang.ArchCondition;
import com.tngtech.archunit.lang.ConditionEvents;
import com.tngtech.archunit.lang.SimpleConditionEvent;

import java.io.IOException;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static com.tngtech.archunit.base.DescribedPredicate.describe;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.classes;
import static org.apache.seatunnel.architecture.ArchitectureClasses.importClasses;
import static org.apache.seatunnel.architecture.ArchitectureClasses.productionOutput;
import static org.apache.seatunnel.architecture.ArchitectureClasses.repositoryRoot;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Checks connector Options, library dependencies, plugin registration, and writer contracts. */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class ConnectorArchitectureTest {
    private static final String CONNECTOR_PACKAGES = "org.apache.seatunnel.connectors..";
    private static final String CONNECTOR_MODULES = "seatunnel-connectors-v2";
    private static final String FACTORY = "org.apache.seatunnel.api.table.factory.Factory";
    // HighGo uses the PostgreSQL dialect and catalog (#8282). Do not change JDBC discovery
    // by auto-registering its unused catalog factory as part of this rule.
    private static final String HIGHGO_CATALOG_FACTORY =
            "org.apache.seatunnel.connectors.seatunnel.jdbc.catalog.highgo.HighGoCatalogFactory";
    private static final String SOURCE = "org.apache.seatunnel.api.source.SeaTunnelSource";
    private static final String SINK = "org.apache.seatunnel.api.sink.SeaTunnelSink";

    private List<Path> connectorOutputs;
    private JavaClasses compiledConnectors;

    /** Checks Options companions across connector sources without requiring compiled classes. */
    @Test
    void sourceFilesHaveOptionsCompanions() {
        ConnectorOptionRules.checkSourceFiles();
    }

    /** Checks the compiled Options and library conventions on the source and sink samples. */
    @Test
    void compiledSamplesFollowOptionsAndLibraryConventions() {
        JavaClasses connectors =
                importClasses(
                                productionOutput("seatunnel-api"),
                                productionOutput(CONNECTOR_MODULES + "/connector-common"),
                                productionOutput(CONNECTOR_MODULES + "/connector-fake"),
                                productionOutput(CONNECTOR_MODULES + "/connector-console"))
                        .that(JavaClass.Predicates.resideInAPackage(CONNECTOR_PACKAGES));
        Set<String> classNames =
                connectors.stream().map(JavaClass::getSimpleName).collect(Collectors.toSet());
        requireOptionsFor(connectors, classNames, SOURCE);
        requireOptionsFor(connectors, classNames, SINK);
        LibraryDependencyRules.check(connectors);
    }

    /**
     * Requires concrete Factory classes to be registered in their module's SPI file and each
     * provider entry to name a valid Factory in that module.
     *
     * <p>The combined bytecode import resolves shared base types. Registration and provider
     * ownership are still checked against each module's own output. Providers must be public,
     * concrete Factories with a public no-argument constructor. The legacy HighGo exemption applies
     * only to a missing registration, not to invalid service entries.
     */
    @Test
    void compiledConnectorFactoriesMatchRegistration() throws Exception {
        Path repository = repositoryRoot();
        List<Path> outputs = connectorOutputs();
        JavaClasses types = compiledConnectors();
        List<JavaClass> factories =
                types.stream()
                        .filter(type -> isConcrete(type) && type.isAssignableTo(FACTORY))
                        .collect(Collectors.toList());
        assertTrue(!factories.isEmpty(), "No connector Factory implementations found");

        List<String> violations = new ArrayList<>();
        for (Path output : outputs) {
            Path services = output.resolve("META-INF/services").resolve(FACTORY);
            Set<String> providers = readProviders(services);
            Path servicePath = repository.relativize(services);
            for (JavaClass factory : factories) {
                String name = factory.getName();
                if (hasCompiledClass(output, name)
                        && !providers.contains(name)
                        && !name.equals(HIGHGO_CATALOG_FACTORY)) {
                    violations.add(servicePath + " is missing " + name);
                }
            }
            for (String provider : providers) {
                if (!hasCompiledClass(output, provider)
                        || !types.contain(provider)
                        || !isServiceProvider(types.get(provider))) {
                    violations.add(
                            servicePath + " registers a missing or invalid factory " + provider);
                }
            }
        }
        assertTrue(violations.isEmpty(), () -> String.join("\n", violations));
    }

    @Test
    void multiTableConnectorsCreateAndRestoreSupportedWriters() throws Exception {
        ConnectorMultiTableWriterRules.check(compiledConnectors());
    }

    /** Imports the production bytecode once for the factory and writer checks. */
    private JavaClasses compiledConnectors() throws IOException {
        if (compiledConnectors == null) {
            List<Path> classpath = new ArrayList<>(connectorOutputs());
            classpath.add(productionOutput("seatunnel-api"));
            compiledConnectors = importClasses(classpath.toArray(new Path[0]));
        }
        return compiledConnectors;
    }

    /** Prevents the installer from processing the same artifact twice. */
    @Test
    void installerListsEachArtifactOnce() throws IOException {
        Path config = Paths.get("..", "config", "plugin_config");
        checkInstallerEntries(config, Files.readAllLines(config));
    }

    /** Verifies an intervening comment does not hide a second declaration of an artifact. */
    @Test
    void duplicateInstallerArtifactReportsBothDeclarationLines() {
        Path config = Paths.get("config", "plugin_config");
        List<String> entries =
                Arrays.asList(
                        "--connectors-v2--",
                        "connector-example",
                        "# A separate section",
                        "connector-example");
        AssertionError error =
                assertThrows(AssertionError.class, () -> checkInstallerEntries(config, entries));
        assertTrue(
                error.getMessage()
                        .contains(
                                config
                                        + ":4: duplicate installer artifact connector-example"
                                        + " (first declared on line 2)"));
    }

    @Test
    void removingOnlyTheSinkMappingFailsForADualRoleFactory() {
        Properties mappings = new Properties();
        mappings.setProperty("seatunnel.source.Example", "connector-example");
        Set<String> discovered =
                new HashSet<>(Arrays.asList("seatunnel.source.example", "seatunnel.sink.example"));
        IllegalStateException error =
                assertThrows(
                        IllegalStateException.class,
                        () ->
                                ConnectorFactoryMappings.checkMappings(
                                        "connector-example", mappings, discovered));
        assertTrue(error.getMessage().contains("missing mappings [seatunnel.sink.example]"));
    }

    @Test
    void swappingTwoValidSinkArtifactsFailsForBothConnectors() {
        Properties mappings = new Properties();
        mappings.setProperty("seatunnel.sink.Kafka", "connector-pulsar");
        mappings.setProperty("seatunnel.sink.Pulsar", "connector-kafka");
        for (String id : Arrays.asList("kafka", "pulsar")) {
            IllegalStateException error =
                    assertThrows(
                            IllegalStateException.class,
                            () ->
                                    ConnectorFactoryMappings.checkMappings(
                                            "connector-" + id,
                                            mappings,
                                            Collections.singleton("seatunnel.sink." + id)));
            assertTrue(error.getMessage().contains("missing mappings [seatunnel.sink." + id + "]"));
        }
    }

    /**
     * Reads entries as the installer does and reports the first and repeated line on a conflict.
     */
    private static void checkInstallerEntries(Path config, List<String> entries) {
        Map<String, Integer> firstLines = new HashMap<>();
        for (int index = 0; index < entries.size(); index++) {
            String artifact = entries.get(index);
            if (artifact.isEmpty() || artifact.startsWith("#") || artifact.startsWith("-")) {
                continue;
            }
            int line = index + 1;
            Integer first = firstLines.putIfAbsent(artifact, line);
            assertNull(
                    first,
                    () ->
                            config
                                    + ":"
                                    + line
                                    + ": duplicate installer artifact "
                                    + artifact
                                    + " (first declared on line "
                                    + first
                                    + ")");
        }
    }

    /**
     * Discovers all Java connector modules, including nested modules, and requires built output.
     */
    private List<Path> connectorOutputs() throws IOException {
        if (connectorOutputs != null) {
            return connectorOutputs;
        }
        Path repository = repositoryRoot();
        List<Path> outputs = new ArrayList<>();
        Files.walkFileTree(
                repository.resolve(CONNECTOR_MODULES),
                new SimpleFileVisitor<Path>() {
                    /**
                     * Finds Maven modules with Java sources without traversing source or build
                     * trees.
                     */
                    @Override
                    public FileVisitResult preVisitDirectory(
                            Path directory, BasicFileAttributes attrs) {
                        String name = directory.getFileName().toString();
                        if (name.equals("target") || name.equals("src")) {
                            return FileVisitResult.SKIP_SUBTREE;
                        }
                        if (Files.isRegularFile(directory.resolve("pom.xml"))
                                && Files.isDirectory(directory.resolve("src/main/java"))) {
                            outputs.add(
                                    productionOutput(repository.relativize(directory).toString()));
                        }
                        return FileVisitResult.CONTINUE;
                    }
                });
        assertTrue(!outputs.isEmpty(), "No connector Maven modules found");
        Collections.sort(outputs);
        connectorOutputs = outputs;
        return connectorOutputs;
    }

    /** Reads ServiceLoader entries, treating an absent descriptor as an empty registration. */
    private static Set<String> readProviders(Path services) throws IOException {
        if (Files.notExists(services)) {
            return Collections.emptySet();
        }
        try (Stream<String> lines = Files.lines(services)) {
            return lines.map(line -> line.split("#", 2)[0].trim())
                    .filter(name -> !name.isEmpty())
                    .collect(Collectors.toSet());
        }
    }

    /** Checks local ownership rather than mere visibility in the combined bytecode import. */
    private static boolean hasCompiledClass(Path output, String className) {
        return Files.isRegularFile(output.resolve(className.replace('.', '/') + ".class"));
    }

    /** Checks type, visibility and constructor requirements without instantiating the provider. */
    private static boolean isServiceProvider(JavaClass type) {
        return isConcrete(type)
                && type.isAssignableTo(FACTORY)
                && type.getModifiers().contains(JavaModifier.PUBLIC)
                && type.getConstructors().stream()
                        .anyMatch(
                                constructor ->
                                        constructor.getModifiers().contains(JavaModifier.PUBLIC)
                                                && constructor.getRawParameterTypes().isEmpty());
    }

    /** Reports a missing Options companion using the source file's name, including nested types. */
    private static void requireOptionsFor(
            JavaClasses connectors, Set<String> classNames, String connectorType) {
        classes()
                .that(
                        describe(
                                "are concrete implementations of " + connectorType,
                                type -> isConcrete(type) && type.isAssignableTo(connectorType)))
                .should(
                        new ArchCondition<JavaClass>(
                                "have a corresponding compiled Options class") {
                            /**
                             * Reports the expected Options class if it is absent from the imported
                             * classes.
                             */
                            @Override
                            public void check(JavaClass type, ConditionEvents events) {
                                String file = type.getSourceCodeLocation().getSourceFileName();
                                String options =
                                        file.endsWith(".java")
                                                ? file.substring(
                                                                0, file.length() - ".java".length())
                                                        + "Options"
                                                : file + "Options";
                                if (!classNames.contains(options)) {
                                    events.add(
                                            SimpleConditionEvent.violated(
                                                    type,
                                                    type.getName()
                                                            + " requires "
                                                            + options
                                                            + ".java"));
                                }
                            }
                        })
                .check(connectors);
    }

    /** Selects named implementations, excluding abstract classes, interfaces and enums. */
    private static boolean isConcrete(JavaClass type) {
        return !type.isInterface()
                && !type.isEnum()
                && !type.isAnonymousClass()
                && !type.getModifiers().contains(JavaModifier.ABSTRACT);
    }
}
