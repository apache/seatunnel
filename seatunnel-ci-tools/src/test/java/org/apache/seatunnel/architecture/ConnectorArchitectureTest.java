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

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.tngtech.archunit.core.domain.JavaClass;
import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.domain.JavaModifier;
import com.tngtech.archunit.lang.ArchCondition;
import com.tngtech.archunit.lang.ConditionEvents;
import com.tngtech.archunit.lang.SimpleConditionEvent;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static com.tngtech.archunit.base.DescribedPredicate.describe;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.classes;
import static org.apache.seatunnel.architecture.ArchitectureClasses.importClasses;
import static org.apache.seatunnel.architecture.ArchitectureClasses.productionOutput;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Checks the compiled source and sink examples, including implementations inherited from a base
 * class. The repository-wide source check covers connectors not built by this CI job.
 */
@Tag("architecture")
@Tag("compiled-architecture")
class ConnectorArchitectureTest {
    private static final String CONNECTOR_PACKAGES = "org.apache.seatunnel.connectors..";
    private static final String CONNECTOR_MODULES = "seatunnel-connectors-v2/";
    private static final String FACTORY = "org.apache.seatunnel.api.table.factory.Factory";
    private static final String SOURCE = "org.apache.seatunnel.api.source.SeaTunnelSource";
    private static final String SINK = "org.apache.seatunnel.api.sink.SeaTunnelSink";

    @Test
    void concreteSourcesAndSinksHaveOptions() {
        JavaClasses connectors =
                importClasses(
                                productionOutput("seatunnel-api"),
                                productionOutput(CONNECTOR_MODULES + "connector-common"),
                                productionOutput(CONNECTOR_MODULES + "connector-fake"),
                                productionOutput(CONNECTOR_MODULES + "connector-console"))
                        .that(JavaClass.Predicates.resideInAPackage(CONNECTOR_PACKAGES));
        Set<String> classNames =
                connectors.stream().map(JavaClass::getSimpleName).collect(Collectors.toSet());
        requireOptionsFor(connectors, classNames, SOURCE);
        requireOptionsFor(connectors, classNames, SINK);
        LibraryDependencyRules.check(connectors);
    }

    @ParameterizedTest
    @ValueSource(strings = {"connector-fake", "connector-console"})
    void compiledConnectorFactoriesHaveServiceEntries(String module) throws IOException {
        Path output = productionOutput(CONNECTOR_MODULES + module);
        Path services = output.resolve("META-INF/services").resolve(FACTORY);
        assertTrue(
                Files.isRegularFile(services), () -> "Missing factory service file: " + services);
        Set<String> providers;
        try (Stream<String> lines = Files.lines(services)) {
            providers =
                    lines.map(line -> line.split("#", 2)[0].trim())
                            .filter(name -> !name.isEmpty())
                            .collect(Collectors.toSet());
        }
        JavaClasses connector =
                importClasses(output, productionOutput("seatunnel-api"))
                        .that(JavaClass.Predicates.resideInAPackage(CONNECTOR_PACKAGES));
        classes()
                .that(
                        describe(
                                "are concrete connector factories",
                                type -> isConcrete(type) && type.isAssignableTo(FACTORY)))
                .should(
                        new ArchCondition<JavaClass>("be registered in " + services) {
                            @Override
                            public void check(JavaClass type, ConditionEvents events) {
                                if (!providers.contains(type.getName())) {
                                    events.add(
                                            SimpleConditionEvent.violated(
                                                    type,
                                                    type.getName()
                                                            + " is not registered in "
                                                            + services));
                                }
                            }
                        })
                .check(connector);
        for (String provider : providers) {
            assertTrue(
                    connector.contain(provider) && connector.get(provider).isAssignableTo(FACTORY),
                    () -> services + " registers a missing or invalid factory " + provider);
        }
    }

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

    private static boolean isConcrete(JavaClass type) {
        return !type.isInterface()
                && !type.isEnum()
                && !type.isAnonymousClass()
                && !type.getModifiers().contains(JavaModifier.ABSTRACT);
    }
}
