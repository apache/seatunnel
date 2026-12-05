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
        Path stores = engine.resolve("seatunnel-engine-store-backends");
        Path storeApi = stores.resolve("seatunnel-engine-store-api");
        List<Path> independentModules =
                Arrays.asList(
                        control.resolve("seatunnel-engine-cluster-api"),
                        storeApi,
                        rpc.resolve("seatunnel-engine-protocol"),
                        rpc.resolve("seatunnel-engine-serializer-api"),
                        rpc.resolve("seatunnel-engine-serializer-java"),
                        rpc.resolve("seatunnel-engine-serializer-protobuf"));

        List<Path> implementations =
                backendModules(control.resolve("seatunnel-engine-cluster-backends"));
        implementations.addAll(backendModules(stores));
        implementations.remove(storeApi);
        implementations.add(engine.resolve("seatunnel-engine-hazelcast-compat"));
        Set<String> backendTypes = declaredTypes(implementations);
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
        Path grpc = rpc.resolve("seatunnel-engine-rpc-grpc");
        Set<String> grpcTypes = declaredTypes(Arrays.asList(grpc));
        Path planner = engine.resolve("seatunnel-engine-planner");
        Path runtime = engine.resolve("seatunnel-engine-runtime");
        Path gateways = rpc.resolve("seatunnel-engine-rpc-core");
        Set<String> upperTypes =
                declaredTypes(
                        Arrays.asList(
                                planner,
                                runtime,
                                gateways,
                                root.resolve("seatunnel-core/seatunnel-starter")));
        DescribedPredicate<JavaClass> clusterOrStore =
                DescribedPredicate.describe(
                        "are provided by a cluster or storage backend, Hazelcast SDK or RocksDB JNI",
                        target -> {
                            String name = target.getBaseComponentType().getName();
                            return hazelcast.test(target)
                                    || name.startsWith("org.rocksdb.")
                                    || backendTypes.contains(name);
                        });
        DescribedPredicate<JavaClass> grpcImplementation =
                DescribedPredicate.describe(
                        "are provided by the gRPC member transport or its SDK",
                        target -> {
                            String name = target.getBaseComponentType().getName();
                            return name.startsWith("io.grpc.")
                                    || name.startsWith("org.apache.seatunnel.shade.engine.grpc.")
                                    || grpcTypes.contains(name);
                        });
        DescribedPredicate<JavaClass> backend = clusterOrStore.or(grpcImplementation);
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
                implementations.stream()
                        .filter(module -> !hazelcastModules.contains(module))
                        .map(
                                module ->
                                        DynamicTest.dynamicTest(
                                                module.getFileName().toString(),
                                                () -> {
                                                    if (hasProductionSources(module)
                                                            || hasGeneratedClasses(module)) {
                                                        checkProductionClasses(module, hazelcast);
                                                    }
                                                }));
        DynamicTest grpcRule =
                DynamicTest.dynamicTest(
                        grpc.getFileName().toString(),
                        () -> checkProductionClasses(grpc, clusterOrStore));
        return Stream.concat(coreRules, Stream.concat(Stream.of(grpcRule), backendRules));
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

    private static void checkProductionClasses(
            Path module, DescribedPredicate<JavaClass> forbidden) {
        Path classes = module.resolve("target/classes");
        assertTrue(
                Files.isDirectory(classes),
                () -> "Missing compiled production classes: " + classes);
        JavaClasses production = new ClassFileImporter().importPath(classes);
        assertTrue(production.iterator().hasNext(), () -> "No production classes in " + classes);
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

    /** A dependency-only backend is still checked if a generator emits production bytecode. */
    private static boolean hasGeneratedClasses(Path module) throws IOException {
        Path classes = module.resolve("target/classes");
        if (!Files.isDirectory(classes)) {
            return false;
        }
        try (Stream<Path> files = Files.walk(classes)) {
            return files.anyMatch(path -> path.toString().endsWith(".class"));
        }
    }

    private static boolean hasProductionSources(Path module) throws IOException {
        Path sources = module.resolve("src/main/java");
        if (!Files.isDirectory(sources)) {
            return false;
        }
        try (Stream<Path> files = Files.walk(sources)) {
            return files.anyMatch(
                    path ->
                            path.toString().endsWith(".java")
                                    && !path.endsWith("package-info.java"));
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
            if (!hasProductionSources(module)) {
                continue;
            }
            Path output = module.resolve("target/classes");
            assertTrue(
                    Files.isDirectory(output),
                    () -> "Missing compiled production classes: " + output);
            try (Stream<Path> files = Files.walk(output)) {
                Set<String> owned =
                        files.filter(path -> path.toString().endsWith(".class"))
                                .map(output::relativize)
                                .map(Path::toString)
                                .map(
                                        name ->
                                                name.substring(0, name.length() - ".class".length())
                                                        .replace(File.separatorChar, '.'))
                                .collect(Collectors.toSet());
                assertTrue(!owned.isEmpty(), () -> "No production classes in " + output);
                names.addAll(owned);
            }
        }
        return names;
    }
}
