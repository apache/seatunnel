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

import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.domain.JavaMethodCall;

import java.nio.file.Path;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executor;
import java.util.stream.Stream;

import static com.tngtech.archunit.base.DescribedPredicate.describe;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;
import static org.apache.seatunnel.architecture.ArchitectureClasses.importClasses;
import static org.apache.seatunnel.architecture.ArchitectureClasses.productionOutput;
import static org.apache.seatunnel.architecture.ArchitectureClasses.repositoryRoot;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.DynamicTest.dynamicTest;

/** Checks the production boundaries that exist in the current engine reactor. */
class EngineArchitectureTest {
    private static final String CORE = "org.apache.seatunnel.engine.core..";
    private static final String CLIENT = "org.apache.seatunnel.engine.client..";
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
        "com.hazelcast..",
        "org.apache.seatunnel.shade.com.hazelcast..",
        "org.rocksdb.."
    };

    @TestFactory
    Stream<DynamicTest> storageAndSerializerContracts() {
        return Stream.of(
                        "seatunnel-engine-serializer/serializer-api",
                        "seatunnel-engine-serializer/serializer-protobuf",
                        "seatunnel-engine-storage/checkpoint-storage-api",
                        "seatunnel-engine-storage/imap-storage-api")
                .map(
                        module ->
                                dynamicTest(
                                        module,
                                        () ->
                                                checkPackages(
                                                        productionClasses(module),
                                                        CONTRACT_FORBIDDEN)));
    }

    @TestFactory
    Stream<DynamicTest> engineLayers() {
        return Stream.of(
                layer("seatunnel-engine-common", CORE, CLIENT, SERVER, LAUNCHER),
                layer("seatunnel-engine-core", CLIENT, SERVER, LAUNCHER),
                layer("seatunnel-engine-client", SERVER, LAUNCHER),
                layer("seatunnel-engine-server", CLIENT, LAUNCHER));
    }

    @Test
    void jobStateDeclaresSerializationIds() {
        Path repository = repositoryRoot();
        EngineJobSerializationRules.check(
                importClasses(
                        productionOutput(
                                repository.resolve("seatunnel-engine/seatunnel-engine-common")),
                        productionOutput(
                                repository.resolve("seatunnel-engine/seatunnel-engine-core")),
                        productionOutput(repository.resolve("seatunnel-api")),
                        productionOutput(repository.resolve("seatunnel-common"))));
    }

    private static DynamicTest layer(String module, String... forbiddenPackages) {
        return dynamicTest(
                module,
                () -> {
                    JavaClasses classes = productionClasses(module);
                    if (forbiddenPackages.length != 0) {
                        checkPackages(classes, forbiddenPackages);
                    }
                    noClasses()
                            .should()
                            .callMethodWhere(
                                    describe(
                                            "schedule async work on the JDK common pool",
                                            EngineArchitectureTest::usesImplicitExecutor))
                            .because("engine async work must use an explicit engine executor")
                            .check(classes);
                });
    }

    private static boolean usesImplicitExecutor(JavaMethodCall call) {
        return (call.getTargetOwner().isEquivalentTo(CompletableFuture.class)
                        || call.getTargetOwner().isEquivalentTo(CompletionStage.class))
                && call.getTarget().getName().endsWith("Async")
                && call.getTarget().getRawParameterTypes().stream()
                        .noneMatch(parameter -> parameter.isEquivalentTo(Executor.class));
    }

    private static void checkPackages(JavaClasses classes, String... forbiddenPackages) {
        noClasses()
                .should()
                .dependOnClassesThat()
                .resideInAnyPackage(forbiddenPackages)
                .because("engine components must not depend on higher layers or implementations")
                .check(classes);
    }

    private static JavaClasses productionClasses(String module) {
        Path output =
                productionOutput(repositoryRoot().resolve("seatunnel-engine").resolve(module));
        JavaClasses classes = importClasses(output);
        assertTrue(
                classes.stream()
                        .anyMatch(
                                type ->
                                        !type.getSimpleName().equals("package-info")
                                                && !type.getSimpleName().equals("module-info")),
                () -> "No compiled production classes in " + output);
        return classes;
    }
}
