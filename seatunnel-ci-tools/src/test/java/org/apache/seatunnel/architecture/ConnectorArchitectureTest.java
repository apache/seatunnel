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

import org.apache.seatunnel.architecture.rules.ConnectorMultiTableSinkCapabilityRules;
import org.apache.seatunnel.architecture.rules.ConnectorMultiTableWriterRules;
import org.apache.seatunnel.architecture.rules.ConnectorOptionRules;
import org.apache.seatunnel.architecture.rules.FactoryRegistrationRules;
import org.apache.seatunnel.architecture.rules.LibraryDependencyRules;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.io.TempDir;

import com.tngtech.archunit.core.domain.JavaClass;
import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.domain.JavaModifier;
import com.tngtech.archunit.lang.ArchCondition;
import com.tngtech.archunit.lang.ConditionEvents;
import com.tngtech.archunit.lang.SimpleConditionEvent;

import javax.tools.ToolProvider;

import java.io.File;
import java.io.IOException;
import java.net.URL;
import java.net.URLClassLoader;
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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.stream.Collectors;

import static com.tngtech.archunit.base.DescribedPredicate.describe;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.classes;
import static org.apache.seatunnel.utils.ArchitectureClasses.importClasses;
import static org.apache.seatunnel.utils.ArchitectureClasses.productionOutput;
import static org.apache.seatunnel.utils.ArchitectureClasses.repositoryRoot;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Checks connector Options, library dependencies, plugin registration, and writer contracts. */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Tag("architecture")
class ConnectorArchitectureTest {
    private static final String CONNECTOR_PACKAGES = "org.apache.seatunnel.connectors..";
    private static final String CONNECTOR_MODULES = "seatunnel-connectors-v2";
    // HighGo uses the PostgreSQL dialect and catalog (#8282). Do not change JDBC discovery
    // by auto-registering its unused catalog factory as part of this rule.
    private static final String HIGHGO_CATALOG_FACTORY =
            "org.apache.seatunnel.connectors.seatunnel.jdbc.catalog.highgo.HighGoCatalogFactory";
    private static final String SOURCE = "org.apache.seatunnel.api.source.SeaTunnelSource";
    private static final String SINK = "org.apache.seatunnel.api.sink.SeaTunnelSink";

    private static final String FIXTURE =
            "org.apache.seatunnel.architecture.fixtures.ConnectorRuleFixtures$";

    @TempDir private static Path fixtureOutput;

    private JavaClasses fixtureClasses;
    private List<Path> connectorOutputs;
    private JavaClasses compiledConnectors;
    private Map<Path, Set<String>> connectorRegistrations;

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
        FactoryRegistrationRules.check(
                repositoryRoot(),
                compiledConnectors(),
                connectorRegistrations(),
                FactoryRegistrationRules.FACTORY,
                Collections.singleton(HIGHGO_CATALOG_FACTORY));
    }

    /** Identifies the descriptor and the separate fixes for missing and invalid SPI entries. */
    @Test
    void factoryRegistrationExplainsMissingAndInvalidProviders() {
        JavaClasses fixtures = connectorFixtures("GenericWriterSinkFactory", "OrdinarySink");
        String invalid = FIXTURE + "OrdinarySink";
        String stale = FIXTURE + "MissingFactory";
        Set<String> providers = new HashSet<>(Arrays.asList(invalid, stale));
        AssertionError error =
                assertThrows(
                        AssertionError.class,
                        () ->
                                FactoryRegistrationRules.check(
                                        fixtureOutput,
                                        fixtures,
                                        Collections.singletonMap(fixtureOutput, providers),
                                        FactoryRegistrationRules.FACTORY,
                                        Collections.emptySet()));
        String message = error.getMessage();
        Path descriptor = Paths.get("META-INF", "services", FactoryRegistrationRules.FACTORY);
        assertTrue(
                message.contains(
                        descriptor
                                + " is missing "
                                + FIXTURE
                                + "GenericWriterSinkFactory. Add @AutoService(Factory.class)"),
                message);
        assertTrue(
                message.contains(
                        "registers "
                                + invalid
                                + ". The provider must implement "
                                + FactoryRegistrationRules.FACTORY),
                message);
        assertTrue(
                message.contains(
                        "registers "
                                + stale
                                + ". The provider class is missing from this module's compiled output."),
                message);
    }

    /**
     * Checks the Writer contract on both creation and checkpoint restoration for multi-table
     * connectors.
     *
     * <p>Applicable registered Sink factories must also declare a multi-table Writer return type on
     * {@code createWriter()}.
     *
     * @throws Exception if connector bytecode or Factory registrations cannot be read or analyzed
     */
    @Test
    void multiTableConnectorsCreateAndRestoreSupportedWriters() throws Exception {
        Set<String> registered =
                connectorRegistrations().values().stream()
                        .flatMap(Set::stream)
                        .collect(Collectors.toSet());
        registered.addAll(
                PluginFactorySpecificationTest.readProviders(
                        FactoryRegistrationRules.serviceFile(productionOutput("seatunnel-api"))));
        ConnectorMultiTableWriterRules.check(compiledConnectors(), registered);
    }

    /**
     * Rejects public API capabilities on multi-table Connector Sinks when the wrapping contract has
     * no defined handling for them.
     *
     * @throws Exception if the compiled connector or API classes cannot be inspected
     */
    @Test
    void multiTableConnectorsUseKnownPublicSinkCapabilities() throws Exception {
        ConnectorMultiTableSinkCapabilityRules.check(
                compiledConnectors(), productionOutput("seatunnel-api"));
    }

    /**
     * Rejects a generic {@code SinkWriter} declaration on {@code createWriter()} when the Sink
     * belongs to a registered Factory.
     *
     * <p>The fixture returns a compatible Writer, as confirmed by the bytecode check before the
     * Factory is registered.
     *
     * @throws Exception if the fixture bytecode cannot be loaded or analyzed
     */
    @Test
    void factoryBackedSinkMustDeclareItsMultiTableWriter() throws Exception {
        JavaClasses fixtures = connectorFixtures("GenericWriterSink", "GenericWriterSinkFactory");
        ConnectorMultiTableWriterRules.check(fixtures, Collections.emptySet());
        AssertionError error =
                assertThrows(
                        AssertionError.class,
                        () ->
                                ConnectorMultiTableWriterRules.check(
                                        fixtures,
                                        Collections.singleton(
                                                FIXTURE + "GenericWriterSinkFactory")));
        String message = error.getMessage();
        assertTrue(
                message.contains(
                        "createWriter() must declare a return type implementing "
                                + "org.apache.seatunnel.api.sink.SupportMultiTableSinkWriter"),
                message);
        assertTrue(
                message.contains(
                        "Found return type org.apache.seatunnel.api.sink.SinkWriter in "
                                + FIXTURE
                                + "FixtureSink.createWriter"),
                message);
    }

    /**
     * Reports a plain Writer returned directly or through a supplier when {@code createWriter()}
     * declares a compatible Writer.
     *
     * @throws Exception if the fixture bytecode cannot be loaded or analyzed
     */
    @Test
    void restoreStillRequiresAMultiTableWriterWithACovariantCreateWriter() throws Exception {
        for (String sink :
                Arrays.asList(
                        "InvalidRestoreSink",
                        "NullStateRestoreSink",
                        "ThrowingRestoreSink",
                        "NullSupplierRestoreSink",
                        "InvalidSupplierRestoreSink",
                        "InvalidInstanceSupplierRestoreSink")) {
            JavaClasses fixtures = connectorFixtures(sink);
            AssertionError error =
                    assertThrows(
                            AssertionError.class,
                            () ->
                                    ConnectorMultiTableWriterRules.check(
                                            fixtures, Collections.emptySet()));
            String message = error.getMessage();
            assertTrue(message.contains(FIXTURE + sink + ".restoreWriter()"), message);
            assertTrue(
                    message.contains(
                            "every normal return must produce a non-null Writer implementing"
                                    + " org.apache.seatunnel.api.sink.SupportMultiTableSinkWriter"),
                    message);
        }
    }

    /**
     * Accepts suppliers that restore multi-table Writers through constructors, lambdas, and methods
     * on the current Sink.
     *
     * @throws Exception if the fixture bytecode cannot be loaded or analyzed
     */
    @Test
    void restoreAcceptsSuppliersOfMultiTableWriters() throws Exception {
        ConnectorMultiTableWriterRules.check(
                connectorFixtures(
                        "SupplierRestoreSink",
                        "InstanceSupplierRestoreSink",
                        "ValidatingRestoreSink"),
                Collections.emptySet());
    }

    /**
     * Resolves an inherited supplier's method reference on the concrete Sink and rejects an
     * override that returns a plain Writer.
     *
     * @throws Exception if the fixture bytecode cannot be loaded or analyzed
     */
    @Test
    void restoreRejectsAnIncompatibleSupplierOverride() throws Exception {
        JavaClasses fixtures =
                connectorFixtures(
                        "InstanceSupplierRestoreSink", "InvalidOverriddenSupplierRestoreSink");
        AssertionError error =
                assertThrows(
                        AssertionError.class,
                        () ->
                                ConnectorMultiTableWriterRules.check(
                                        fixtures, Collections.emptySet()));
        String message = error.getMessage();
        assertTrue(
                message.contains(FIXTURE + "InvalidOverriddenSupplierRestoreSink.restoreWriter()"),
                message);
    }

    /**
     * Reports directly implemented and inherited public capabilities that the multi-table wrapper
     * has no defined handling for.
     *
     * <p>The diagnostic identifies both Sinks and the developer mailing list. Fixtures with known
     * capabilities, Connector-local interfaces, and ordinary Sinks are accepted.
     *
     * @throws Exception if the fixture or API classes cannot be inspected
     */
    @Test
    void newPublicCapabilitiesAreReportedEvenWhenInherited() throws Exception {
        JavaClasses fixtures =
                connectorFixtures(
                        "UnknownCapabilitySink", "InheritedCapabilitySink",
                        "AllowedCapabilitySink", "OrdinarySink");
        AssertionError error =
                assertThrows(
                        AssertionError.class,
                        () ->
                                ConnectorMultiTableSinkCapabilityRules.check(
                                        fixtures, productionOutput("seatunnel-api")));
        String capability = " implements " + "org.apache.seatunnel.api.sink.SupportResourceShare";
        assertTrue(
                error.getMessage()
                        .contains("Unsupported public Sink capabilities in multi-table mode."));
        assertTrue(error.getMessage().contains(FIXTURE + "UnknownCapabilitySink" + capability));
        assertTrue(error.getMessage().contains(FIXTURE + "InheritedCapabilitySink" + capability));
        assertTrue(error.getMessage().contains("dev@seatunnel.apache.org"));
        assertFalse(error.getMessage().contains(FIXTURE + "AllowedCapabilitySink"));
        assertFalse(error.getMessage().contains(FIXTURE + "OrdinarySink"));
    }

    /** Exercises discovery of Catalog-only providers on a connector's isolated classpath. */
    @Test
    void catalogFactoriesMustBeConstructible(@TempDir Path services) throws Exception {
        connectorFixtures("WorkingCatalogFactory", "BrokenCatalogFactory");
        URL[] classpath = {
            fixtureOutput.toUri().toURL(),
            productionOutput("seatunnel-api").toUri().toURL(),
            productionOutput("seatunnel-common").toUri().toURL()
        };
        Path descriptor = services.resolve(FactoryRegistrationRules.FACTORY);
        String working = FIXTURE + "WorkingCatalogFactory";
        String broken = FIXTURE + "BrokenCatalogFactory";
        try (URLClassLoader loader = new URLClassLoader(classpath, getClass().getClassLoader())) {
            Files.write(descriptor, Collections.singletonList(working));
            assertEquals(
                    working,
                    PluginFactorySpecificationTest.loadFactories(services, loader)
                            .get(0)
                            .getClass()
                            .getName());
            Files.write(descriptor, Arrays.asList(working, broken));
            IllegalStateException error =
                    assertThrows(
                            IllegalStateException.class,
                            () -> PluginFactorySpecificationTest.loadFactories(services, loader));
            assertTrue(error.getMessage().contains(broken), error.getMessage());
        }
    }

    private JavaClasses connectorFixtures(String... names) {
        if (fixtureClasses == null) {
            Path api = productionOutput("seatunnel-api");
            Path source =
                    repositoryRoot()
                            .resolve(
                                    "seatunnel-ci-tools/src/test/fixtures/ConnectorRuleFixtures.java");
            String classpath = api + File.pathSeparator + productionOutput("seatunnel-common");
            int exit =
                    ToolProvider.getSystemJavaCompiler()
                            .run(
                                    null,
                                    null,
                                    null,
                                    "-classpath",
                                    classpath,
                                    "-d",
                                    fixtureOutput.toString(),
                                    source.toString());
            assertEquals(0, exit, "Could not compile the architecture test fixtures");
            fixtureClasses = importClasses(api, fixtureOutput);
        }
        Set<String> selected =
                Arrays.stream(names).map(name -> FIXTURE + name).collect(Collectors.toSet());
        selected.add(FIXTURE + "FixtureWriter");
        selected.add(FIXTURE + "PlainWriter");
        return fixtureClasses.that(
                describe(
                        "API and selected fixture classes",
                        type ->
                                type.getPackageName().startsWith("org.apache.seatunnel.api")
                                        || selected.contains(type.getName())));
    }

    private Map<Path, Set<String>> connectorRegistrations() throws IOException {
        if (connectorRegistrations == null) {
            Map<Path, Set<String>> registrations = new LinkedHashMap<>();
            for (Path output : connectorOutputs()) {
                registrations.put(
                        output,
                        PluginFactorySpecificationTest.readProviders(
                                FactoryRegistrationRules.serviceFile(output)));
            }
            connectorRegistrations = registrations;
        }
        return connectorRegistrations;
    }

    /** Imports the production bytecode once for the connector architecture checks. */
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

    /** Detects a missing Sink mapping for a Factory that still has its Source mapping. */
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
                                PluginFactorySpecificationTest.checkMappings(
                                        "connector-example", mappings, discovered));
        String message = error.getMessage();
        assertTrue(message.contains("in plugin-mapping.properties."), message);
        assertTrue(
                message.contains(
                        "Add or correct mappings for [seatunnel.sink.example] to point to connector-example."),
                message);
        assertFalse(message.contains("stale mappings"), message);
    }

    /** Reports missing and stale mappings for both Sinks when their artifacts are exchanged. */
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
                                    PluginFactorySpecificationTest.checkMappings(
                                            "connector-" + id,
                                            mappings,
                                            Collections.singleton("seatunnel.sink." + id)));
            String message = error.getMessage();
            String stale = "kafka".equals(id) ? "Pulsar" : "Kafka";
            assertTrue(
                    message.contains(
                            "Add or correct mappings for [seatunnel.sink."
                                    + id
                                    + "] to point to connector-"
                                    + id
                                    + "."),
                    message);
            assertTrue(
                    message.contains(
                            "Remove or correct stale mappings [seatunnel.sink." + stale + "]."),
                    message);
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
