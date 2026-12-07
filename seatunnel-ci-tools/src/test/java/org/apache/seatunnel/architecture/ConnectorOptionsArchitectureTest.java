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

import org.junit.jupiter.api.Test;

import com.tngtech.archunit.core.domain.JavaClass;
import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.domain.JavaModifier;
import com.tngtech.archunit.lang.ArchCondition;
import com.tngtech.archunit.lang.ConditionEvents;
import com.tngtech.archunit.lang.SimpleConditionEvent;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static com.tngtech.archunit.base.DescribedPredicate.describe;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.classes;
import static org.apache.seatunnel.architecture.ArchitectureClasses.importClasses;
import static org.apache.seatunnel.architecture.ArchitectureClasses.productionOutput;
import static org.apache.seatunnel.architecture.ArchitectureClasses.repositoryRoot;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ConnectorOptionsArchitectureTest {
    private static final Path JAVA_SOURCES = Paths.get("src", "main", "java");
    private static final String SOURCE = "org.apache.seatunnel.api.source.SeaTunnelSource";
    private static final String SINK = "org.apache.seatunnel.api.sink.SeaTunnelSink";

    @Test
    void concreteSourcesAndSinksHaveOptions() throws IOException {
        Path root = repositoryRoot();
        Path connectors = root.resolve("seatunnel-connectors-v2");
        List<Path> outputs = connectorOutputs(connectors);
        outputs.add(productionOutput(root.resolve("seatunnel-api")));
        JavaClasses connectorClasses =
                importClasses(outputs.toArray(new Path[0]))
                        .that(
                                describe(
                                        "are built by a connector module",
                                        type ->
                                                type.getSource()
                                                        .map(
                                                                source ->
                                                                        Paths.get(source.getUri())
                                                                                .startsWith(
                                                                                        connectors))
                                                        .orElse(false)));
        Set<String> fileNames =
                connectorClasses.stream()
                        .map(ConnectorOptionsArchitectureTest::sourceName)
                        .collect(Collectors.toSet());
        classes()
                .that(
                        describe(
                                "are concrete SeaTunnel sources or sinks",
                                ConnectorOptionsArchitectureTest::isConnector))
                .should(
                        new ArchCondition<JavaClass>("have a corresponding Options class") {
                            @Override
                            public void check(JavaClass type, ConditionEvents events) {
                                String options = sourceName(type) + "Options";
                                if (!fileNames.contains(options)) {
                                    events.add(
                                            SimpleConditionEvent.violated(
                                                    type, type.getName() + " requires " + options));
                                }
                            }
                        })
                .check(connectorClasses);
    }

    private static List<Path> connectorOutputs(Path connectors) throws IOException {
        List<Path> modules;
        try (Stream<Path> paths =
                Files.find(
                        connectors,
                        Integer.MAX_VALUE,
                        (path, attrs) -> attrs.isDirectory() && path.endsWith(JAVA_SOURCES))) {
            modules =
                    paths.map(path -> path.getParent().getParent().getParent())
                            .filter(module -> Files.isRegularFile(module.resolve("pom.xml")))
                            .sorted()
                            .collect(Collectors.toList());
        }

        List<Path> outputs = new ArrayList<>();
        List<Path> missing = new ArrayList<>();
        for (Path module : modules) {
            if (!hasClasses(module.resolve(JAVA_SOURCES), ".java")) {
                continue;
            }
            Path output = module.resolve("target/classes");
            if (hasClasses(output, ".class")) {
                outputs.add(output);
            } else {
                missing.add(connectors.relativize(module));
            }
        }
        if (Boolean.getBoolean("architecture.allConnectors")) {
            assertTrue(missing.isEmpty(), () -> "Missing compiled connector modules: " + missing);
        }
        assertTrue(
                !outputs.isEmpty(), "Compile the connector modules before checking their options");
        return outputs;
    }

    private static boolean hasClasses(Path directory, String extension) throws IOException {
        if (!Files.isDirectory(directory)) {
            return false;
        }
        try (Stream<Path> entries = Files.walk(directory)) {
            return entries.filter(Files::isRegularFile)
                    .anyMatch(
                            path ->
                                    path.toString().endsWith(extension)
                                            && !path.endsWith("package-info" + extension)
                                            && !path.endsWith("module-info" + extension));
        }
    }

    private static boolean isConnector(JavaClass type) {
        return !type.isInterface()
                && !type.isEnum()
                && !type.isAnonymousClass()
                && !type.getModifiers().contains(JavaModifier.ABSTRACT)
                && (type.isAssignableTo(SOURCE) || type.isAssignableTo(SINK));
    }

    private static String sourceName(JavaClass type) {
        String file = type.getSourceCodeLocation().getSourceFileName();
        int dot = file.lastIndexOf('.');
        return dot < 0 ? file : file.substring(0, dot);
    }
}
