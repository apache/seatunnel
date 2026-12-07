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

import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestFactory;

import com.tngtech.archunit.base.DescribedPredicate;
import com.tngtech.archunit.core.domain.JavaClass;
import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.importer.ClassFileImporter;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ControlPlaneArchitectureTest {
    @TestFactory
    Stream<DynamicTest> productionDependencies() throws IOException {
        Path root = ReactorClasses.root();
        Path engine = root.resolve("seatunnel-engine");
        Path control = engine.resolve("seatunnel-engine-control-plane");
        Path rpc = engine.resolve("seatunnel-engine-rpc");
        Path gateways = rpc.resolve("seatunnel-engine-rpc-core");
        Path stores = engine.resolve("seatunnel-engine-store-backends");
        Path checkpointPlugins = stores.resolve("checkpoint-storage-plugins");
        Path imapPlugins = stores.resolve("imap-storage-plugins");
        List<Path> independentModules =
                Arrays.asList(
                        control.resolve("seatunnel-engine-cluster-api"),
                        stores.resolve("checkpoint-storage-api"),
                        stores.resolve("imap-storage-api"),
                        rpc.resolve("seatunnel-engine-protocol"),
                        rpc.resolve("seatunnel-engine-serializer-api"),
                        rpc.resolve("seatunnel-engine-serializer-java"),
                        rpc.resolve("seatunnel-engine-serializer-protobuf"));

        List<Path> implementations =
                backendModules(control.resolve("seatunnel-engine-cluster-backends"));
        implementations.addAll(backendModules(stores));
        implementations.removeAll(independentModules);
        implementations.remove(checkpointPlugins);
        implementations.remove(imapPlugins);
        implementations.addAll(backendModules(checkpointPlugins));
        implementations.addAll(backendModules(imapPlugins));
        implementations.add(engine.resolve("seatunnel-engine-hazelcast-compat"));
        Set<String> clusterAndStoreTypes = declaredTypes(implementations);
        List<Path> transports = backendModules(rpc);
        transports.removeAll(independentModules);
        transports.remove(gateways);
        Set<String> transportTypes = declaredTypes(transports);
        List<Path> hazelcastModules =
                implementations.stream()
                        .filter(module -> module.getFileName().toString().contains("hazelcast"))
                        .collect(Collectors.toList());
        Set<String> hazelcastTypes = declaredTypes(hazelcastModules);
        DescribedPredicate<JavaClass> hazelcast =
                DescribedPredicate.describe(
                        "are provided by Hazelcast or its SeaTunnel adapters",
                        target -> {
                            String name = target.getBaseComponentType().getName();
                            return name.startsWith("com.hazelcast.")
                                    || (name.startsWith("org.apache.seatunnel.")
                                            && name.contains(".hazelcast."))
                                    || hazelcastTypes.contains(name);
                        });
        Path planner = engine.resolve("seatunnel-engine-planner");
        Path runtime = engine.resolve("seatunnel-engine-runtime");
        Set<String> upperTypes =
                declaredTypes(
                        Arrays.asList(
                                planner,
                                runtime,
                                gateways,
                                root.resolve("seatunnel-core/seatunnel-starter")));
        DescribedPredicate<JavaClass> clusterOrStore =
                hazelcast.or(
                        providedBy("a concrete cluster or store backend", clusterAndStoreTypes));
        DescribedPredicate<JavaClass> backend =
                clusterOrStore.or(providedBy("a concrete RPC transport", transportTypes));
        DescribedPredicate<JavaClass> consumer =
                DescribedPredicate.describe(
                        "are provided by the planner, RPC implementation, runtime or assembly modules",
                        target -> upperTypes.contains(target.getBaseComponentType().getName()));

        Stream<DynamicTest> coreRules =
                Stream.concat(
                                independentModules.stream(),
                                Stream.of(
                                        engine.resolve("seatunnel-engine-base"),
                                        planner,
                                        runtime,
                                        engine.resolve("seatunnel-engine-config"),
                                        gateways))
                        .map(
                                module ->
                                        DynamicTest.dynamicTest(
                                                module.getFileName().toString(),
                                                () ->
                                                        checkProductionClasses(
                                                                module,
                                                                independentModules.contains(module)
                                                                        ? backend.or(consumer)
                                                                        : backend)));
        Stream<DynamicTest> backendRules =
                Stream.concat(implementations.stream(), transports.stream())
                        .filter(module -> !hazelcastModules.contains(module))
                        .map(
                                module ->
                                        DynamicTest.dynamicTest(
                                                module.getFileName().toString(),
                                                () ->
                                                        checkProductionClasses(
                                                                module,
                                                                transports.contains(module)
                                                                        ? clusterOrStore
                                                                        : hazelcast)));
        return Stream.concat(coreRules, backendRules);
    }

    @Test
    void releasedMetricOperationsUseTheEngineMetricsApi() {
        Path classes =
                ReactorClasses.root()
                        .resolve(
                                "seatunnel-engine/seatunnel-engine-hazelcast-compat/target/classes");
        JavaClasses adapters = new ClassFileImporter().importPath(classes);
        String[] operations = {
            "org.apache.seatunnel.engine.server.metrics.JobMetricsUtil",
            "org.apache.seatunnel.engine.server.task.operation.GetMetricsOperation",
            "org.apache.seatunnel.engine.server.task.operation.GetTaskGroupMetricsOperation"
        };
        for (String operation : operations) {
            noClasses()
                    .that(
                            JavaClass.Predicates.belongTo(
                                    DescribedPredicate.equalTo(adapters.get(operation))))
                    .should()
                    .dependOnClassesThat()
                    .resideInAPackage("com.hazelcast.internal.metrics..")
                    .check(adapters);
        }
    }

    private static DescribedPredicate<JavaClass> providedBy(String description, Set<String> types) {
        return DescribedPredicate.describe(
                "are provided by " + description,
                target -> types.contains(target.getBaseComponentType().getName()));
    }

    private static void checkProductionClasses(Path module, DescribedPredicate<JavaClass> forbidden)
            throws IOException {
        JavaClasses production =
                new ClassFileImporter()
                        .importPaths(compiledClassFiles(module.resolve("target/classes")));
        noClasses()
                .should()
                .dependOnClassesThat(forbidden)
                .because(module.getFileName() + " must be usable independently")
                .check(production);
    }

    private static List<Path> backendModules(Path parent) throws IOException {
        try (Stream<Path> paths = Files.list(parent)) {
            return paths.filter(path -> Files.isRegularFile(path.resolve("pom.xml")))
                    .collect(Collectors.toList());
        }
    }

    private static List<Path> compiledClassFiles(Path output) throws IOException {
        assertTrue(
                Files.isDirectory(output), () -> "Missing compiled production classes: " + output);
        try (Stream<Path> files = Files.walk(output)) {
            List<Path> classes =
                    files.filter(Files::isRegularFile)
                            .filter(path -> path.toString().endsWith(".class"))
                            .collect(Collectors.toList());
            assertTrue(
                    classes.stream()
                            .anyMatch(
                                    path ->
                                            !path.endsWith("package-info.class")
                                                    && !path.endsWith("module-info.class")),
                    () -> "No production classes in " + output);
            return classes;
        }
    }

    /**
     * Legacy adapters share Java packages with core types. Index ownership by the producing module.
     */
    private static Set<String> declaredTypes(Collection<Path> modules) throws IOException {
        Set<String> names = new HashSet<>();
        for (Path module : modules) {
            assertTrue(
                    Files.isRegularFile(module.resolve("pom.xml")),
                    () -> "Missing Maven module: " + module);
            Path output = module.resolve("target/classes");
            for (Path file : compiledClassFiles(output)) {
                String name = output.relativize(file).toString();
                names.add(
                        name.substring(0, name.length() - ".class".length())
                                .replace(File.separatorChar, '.'));
            }
        }
        return names;
    }
}
