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

import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.TestFactory;

import com.github.javaparser.JavaParser;
import com.github.javaparser.ParseResult;
import com.github.javaparser.ParserConfiguration;
import com.github.javaparser.ast.CompilationUnit;
import com.tngtech.archunit.base.DescribedPredicate;
import com.tngtech.archunit.core.domain.JavaClass;
import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.importer.ClassFileImporter;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ControlPlaneArchitectureTest {
    @TestFactory
    Stream<DynamicTest> productionDependencies() throws IOException {
        String root =
                Objects.requireNonNull(
                        System.getProperty("architecture.repoRoot"),
                        "Missing architecture.repoRoot");
        Path engine = Paths.get(root).resolve("seatunnel-engine");
        Path control = engine.resolve("seatunnel-engine-control-plane");
        Path rpc = control.resolve("seatunnel-engine-rpc");
        Path stores = control.resolve("seatunnel-engine-store-backends");
        Path storeApi = stores.resolve("seatunnel-engine-store-api");
        List<Path> publicApis =
                Arrays.asList(
                        control.resolve("seatunnel-engine-cluster-api"),
                        storeApi,
                        rpc.resolve("seatunnel-engine-protocol"),
                        rpc.resolve("serializer-api"));

        List<Path> implementations =
                backendModules(control.resolve("seatunnel-engine-cluster-backends"));
        implementations.addAll(backendModules(stores));
        implementations.remove(storeApi);
        implementations.add(control.resolve("seatunnel-engine-hazelcast-compat"));
        Set<String> backendTypes = declaredTypes(implementations);
        Path planner = engine.resolve("seatunnel-engine-planner");
        Path runtime = engine.resolve("seatunnel-engine-runtime");
        Path gateways = rpc.resolve("seatunnel-engine-rpc-core");
        Set<String> upperTypes =
                declaredTypes(
                        Arrays.asList(
                                planner,
                                runtime,
                                gateways,
                                engine.resolve("seatunnel-engine-client"),
                                engine.resolve("seatunnel-engine-server"),
                                engine.resolve("seatunnel-engine-core"),
                                engine.resolve("seatunnel-engine-common"),
                                Paths.get(root).resolve("seatunnel-core/seatunnel-starter")));
        DescribedPredicate<JavaClass> backend =
                DescribedPredicate.describe(
                        "are provided by a concrete backend, Hazelcast SDK or RocksDB JNI",
                        target -> {
                            String name = target.getBaseComponentType().getName();
                            return name.startsWith("com.hazelcast.")
                                    || name.startsWith("org.rocksdb.")
                                    || (name.startsWith("org.apache.seatunnel.")
                                            && name.contains(".hazelcast."))
                                    || backendTypes.contains(topLevel(name));
                        });
        DescribedPredicate<JavaClass> consumer =
                DescribedPredicate.describe(
                        "are provided by the planner, RPC implementation, runtime or assembly modules",
                        target ->
                                upperTypes.contains(
                                        topLevel(target.getBaseComponentType().getName())));

        return Stream.concat(
                        publicApis.stream(),
                        Stream.of(
                                engine.resolve("seatunnel-engine-base"),
                                planner,
                                runtime,
                                control.resolve("seatunnel-engine-config"),
                                gateways))
                .map(
                        module ->
                                DynamicTest.dynamicTest(
                                        module.getFileName().toString(),
                                        () ->
                                                checkProductionClasses(
                                                        module,
                                                        publicApis.contains(module)
                                                                ? backend.or(consumer)
                                                                : backend)));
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

    private static String topLevel(String name) {
        int nested = name.indexOf('$');
        return nested < 0 ? name : name.substring(0, nested);
    }

    /**
     * Indexes ownership without compiling the providers into the protected reactor. Released
     * adapters share Java packages with native types. Include package-private top-level types;
     * nested and generated members are attributed to their enclosing declaration.
     */
    private static Set<String> declaredTypes(Collection<Path> modules) throws IOException {
        Set<String> names = new HashSet<>();
        JavaParser parser =
                new JavaParser(
                        new ParserConfiguration()
                                .setLanguageLevel(ParserConfiguration.LanguageLevel.JAVA_11));
        for (Path module : modules) {
            assertTrue(
                    Files.isRegularFile(module.resolve("pom.xml")),
                    () -> "Missing Maven module: " + module);
            Path sources = module.resolve("src/main/java");
            if (!Files.isDirectory(sources)) {
                continue;
            }
            try (Stream<Path> files = Files.walk(sources)) {
                for (Path file :
                        files.filter(p -> p.toString().endsWith(".java"))
                                .collect(Collectors.toList())) {
                    ParseResult<CompilationUnit> parsed = parser.parse(file);
                    assertTrue(
                            parsed.isSuccessful(),
                            () -> "Cannot index " + file + ": " + parsed.getProblems());
                    parsed.getResult()
                            .get()
                            .getTypes()
                            .forEach(type -> type.getFullyQualifiedName().ifPresent(names::add));
                }
            }
        }
        return names;
    }
}
