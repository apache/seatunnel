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

import org.apache.seatunnel.architecture.rules.EngineJobSerializationRules;
import org.apache.seatunnel.architecture.rules.LibraryDependencyRules;

import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestFactory;

import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.importer.ClassFileImporter;

import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;
import java.util.stream.Stream;

import static com.tngtech.archunit.base.DescribedPredicate.describe;
import static com.tngtech.archunit.core.domain.JavaClass.Predicates.equivalentTo;
import static com.tngtech.archunit.core.domain.JavaClass.Predicates.resideInAPackage;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;
import static org.apache.seatunnel.utils.ArchitectureClasses.importClasses;
import static org.apache.seatunnel.utils.ArchitectureClasses.productionOutput;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.DynamicTest.dynamicTest;

/** Checks the production dependency boundaries in the current engine reactor. */
@Tag("architecture")
class EngineArchitectureTest {
    private static final String CORE = "org.apache.seatunnel.engine.core..";
    private static final String CLIENT = "org.apache.seatunnel.engine.client..";
    private static final String CONNECTORS = "org.apache.seatunnel.connectors..";
    private static final String SERVER = "org.apache.seatunnel.engine.server..";
    private static final String LAUNCHER = "org.apache.seatunnel.core.starter.seatunnel..";

    private static final String[] CONTRACT_FORBIDDEN = {
        CORE,
        CLIENT,
        SERVER,
        LAUNCHER,
        "org.apache.seatunnel.engine.common..",
        "org.apache.seatunnel.engine.checkpoint.storage.localfile..",
        "org.apache.seatunnel.engine.checkpoint.storage.hdfs..",
        "org.apache.seatunnel.engine.imap.storage.file..",
        "com.hazelcast.."
    };

    /** Import callers and engine overrides together so inherited methods can be resolved. */
    @TestFactory
    Stream<DynamicTest> engineLayers() {
        Map<Path, String[]> boundaries = new LinkedHashMap<>();
        boundaries.put(
                output("seatunnel-engine-common"),
                new String[] {CORE, CLIENT, SERVER, LAUNCHER, CONNECTORS});
        boundaries.put(
                output("seatunnel-engine-core"),
                new String[] {CLIENT, SERVER, LAUNCHER, CONNECTORS});
        boundaries.put(
                output("seatunnel-engine-client"), new String[] {SERVER, LAUNCHER, CONNECTORS});
        boundaries.put(
                output("seatunnel-engine-server"), new String[] {CLIENT, LAUNCHER, CONNECTORS});
        boundaries.put(output("seatunnel-engine-serializer/serializer-api"), CONTRACT_FORBIDDEN);
        boundaries.put(
                output("seatunnel-engine-serializer/serializer-protobuf"), CONTRACT_FORBIDDEN);
        boundaries.put(
                output("seatunnel-engine-storage/checkpoint-storage-api"), CONTRACT_FORBIDDEN);
        boundaries.put(output("seatunnel-engine-storage/imap-storage-api"), CONTRACT_FORBIDDEN);

        JavaClasses engine = importClasses(boundaries.keySet().toArray(new Path[0]));
        return boundaries.entrySet().stream()
                .map(entry -> boundary(engine, entry.getKey(), entry.getValue()));
    }

    private static Path output(String module) {
        return productionOutput("seatunnel-engine/" + module);
    }

    private static DynamicTest boundary(JavaClasses engine, Path output, String[] forbidden) {
        String module = output.getParent().getParent().getFileName().toString();
        return dynamicTest(
                module,
                () -> {
                    JavaClasses origins =
                            engine.that(
                                    describe(
                                            "are compiled in " + module,
                                            type ->
                                                    Paths.get(type.getSource().get().getUri())
                                                            .startsWith(output)));
                    LibraryDependencyRules.check(origins);
                    LibraryDependencyRules.checkAsyncCalls(
                            origins.that(resideInAPackage("org.apache.seatunnel.engine..")));
                    noClasses()
                            .should()
                            .dependOnClassesThat()
                            .resideInAnyPackage(forbidden)
                            .because(
                                    "engine components must not depend on higher layers or implementations")
                            .check(origins);
                });
    }

    /**
     * Detects an inherited asynchronous {@code CompletableFuture} call that omits an executor and
     * accepts direct executor arguments and overrides that supply an executor.
     */
    @Test
    void inheritedAsyncOverloadsRequireAnExecutor() {
        JavaClasses fixtures =
                new ClassFileImporter().importClasses(AsyncCalls.class, EngineFuture.class);
        AssertionError failure =
                assertThrows(
                        AssertionError.class,
                        () ->
                                LibraryDependencyRules.checkAsyncCalls(
                                        fixtures.that(equivalentTo(AsyncCalls.class))));
        assertTrue(failure.getMessage().contains("thenRunAsync"));
        LibraryDependencyRules.checkAsyncCalls(fixtures.that(equivalentTo(EngineFuture.class)));
    }

    private static class AsyncCalls {
        void inherited(EngineFuture future) {
            future.thenRunAsync(() -> {});
        }
    }

    private static class EngineFuture extends CompletableFuture<Void> {
        @Override
        public CompletableFuture<Void> thenAcceptAsync(Consumer<? super Void> action) {
            return super.thenAcceptAsync(action, Runnable::run);
        }

        void allowed() {
            thenAcceptAsync(value -> {});
            thenRunAsync(() -> {}, Runnable::run);
        }
    }

    /** Checks job-state bytecode for required serialization IDs with shared API types available. */
    @Test
    void serializableJobStateDeclaresUid() {
        EngineJobSerializationRules.check(
                importClasses(
                        productionOutput("seatunnel-engine/seatunnel-engine-common"),
                        productionOutput("seatunnel-engine/seatunnel-engine-core"),
                        productionOutput("seatunnel-api"),
                        productionOutput("seatunnel-common")));
    }
}
