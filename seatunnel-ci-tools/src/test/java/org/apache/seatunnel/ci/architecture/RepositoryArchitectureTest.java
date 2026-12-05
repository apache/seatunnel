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

package org.apache.seatunnel.ci.architecture;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestFactory;

import com.tngtech.archunit.ArchConfiguration;
import com.tngtech.archunit.core.domain.JavaClass;
import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.domain.JavaModifier;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import com.tngtech.archunit.lang.ArchCondition;
import com.tngtech.archunit.lang.ConditionEvents;
import com.tngtech.archunit.lang.SimpleConditionEvent;

import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static com.tngtech.archunit.base.DescribedPredicate.describe;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.classes;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RepositoryArchitectureTest {
    private static List<ReactorClasses> outputs;

    @BeforeAll
    static void readReactor() throws Exception {
        outputs = ReactorClasses.read();
    }

    @TestFactory
    Stream<DynamicTest> libraryDependencies() {
        return outputs.stream()
                .map(
                        set ->
                                DynamicTest.dynamicTest(
                                        ReactorClasses.root().relativize(set.output).toString(),
                                        () -> checkLibraries(set)));
    }

    private static void checkLibraries(ReactorClasses set) {
        // Library boundaries compare binary names, including targets outside the reactor.
        JavaClasses owned =
                ArchConfiguration.withThreadLocalScope(
                        config -> {
                            config.setResolveMissingDependenciesFromClassPath(false);
                            return new ClassFileImporter()
                                    .importPath(set.output)
                                    .that(describe("originate in this Java source set", set::owns));
                        });
        assertTrue(owned.iterator().hasNext(), () -> "No checked-in Java classes in " + set.output);
        LibraryDependencyRules.check(owned);
    }

    @Test
    void connectorAndStateContracts() {
        // Inheritance and generic bindings can cross several Maven modules.
        List<Path> production =
                outputs.stream()
                        .filter(set -> set.production)
                        .map(set -> set.output)
                        .collect(Collectors.toList());
        JavaClasses all = new ClassFileImporter().importPaths(production);
        Path connectors = ReactorClasses.root().resolve("seatunnel-connectors-v2");
        JavaClasses connectorClasses =
                all.that(
                        describe(
                                "are built by a connector module",
                                type ->
                                        Paths.get(type.getSource().get().getUri())
                                                .startsWith(connectors)));
        assertAll(
                () -> checkOptions(connectorClasses),
                () ->
                        classes()
                                .should(
                                        new StateSerializationRules(
                                                connectors.resolve("connector-cdc")))
                                .check(all));
    }

    private static void checkOptions(JavaClasses connectorClasses) {
        Set<String> names =
                connectorClasses.stream()
                        .map(RepositoryArchitectureTest::sourceName)
                        .collect(Collectors.toSet());
        classes()
                .that(
                        describe(
                                "are concrete sources or sinks",
                                type ->
                                        StateSerializationRules.isConnector(type)
                                                && !type.isAnonymousClass()
                                                && !type.getModifiers()
                                                        .contains(JavaModifier.ABSTRACT)))
                .should(
                        new ArchCondition<JavaClass>("have a matching Options class") {
                            @Override
                            public void check(JavaClass type, ConditionEvents events) {
                                String options = sourceName(type) + "Options";
                                if (!names.contains(options)) {
                                    events.add(
                                            SimpleConditionEvent.violated(
                                                    type, type.getName() + " requires " + options));
                                }
                            }
                        })
                .check(connectorClasses);
    }

    private static String sourceName(JavaClass type) {
        String file = type.getSourceCodeLocation().getSourceFileName();
        int dot = file.lastIndexOf('.');
        return dot < 0 ? file : file.substring(0, dot);
    }
}
