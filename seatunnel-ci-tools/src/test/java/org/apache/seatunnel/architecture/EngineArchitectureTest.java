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
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestFactory;

import com.tngtech.archunit.core.domain.JavaClasses;

import java.nio.file.Path;
import java.util.stream.Stream;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;
import static org.apache.seatunnel.architecture.ArchitectureClasses.importClasses;
import static org.apache.seatunnel.architecture.ArchitectureClasses.productionOutput;
import static org.junit.jupiter.api.DynamicTest.dynamicTest;

/** Checks the production dependency boundaries in the current engine reactor. */
@Tag("architecture")
@Tag("compiled-architecture")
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
        "com.hazelcast.."
    };

    /** Keeps storage and serializer modules free of engine layers and concrete backends. */
    @TestFactory
    Stream<DynamicTest> storageAndSerializerContracts() {
        return Stream.of(
                        "seatunnel-engine-serializer/serializer-api",
                        "seatunnel-engine-serializer/serializer-protobuf",
                        "seatunnel-engine-storage/checkpoint-storage-api",
                        "seatunnel-engine-storage/imap-storage-api")
                .map(module -> boundary(module, CONTRACT_FORBIDDEN));
    }

    /**
     * Prevents lower engine layers from depending on consumers and keeps client and server apart.
     */
    @TestFactory
    Stream<DynamicTest> engineLayers() {
        return Stream.of(
                boundary("seatunnel-engine-common", CORE, CLIENT, SERVER, LAUNCHER),
                boundary("seatunnel-engine-core", CLIENT, SERVER, LAUNCHER),
                boundary("seatunnel-engine-client", SERVER, LAUNCHER),
                boundary("seatunnel-engine-server", CLIENT, LAUNCHER));
    }

    /**
     * Names the module in the test report and fails when its classes reference a forbidden package.
     */
    private static DynamicTest boundary(String module, String... forbiddenPackages) {
        return dynamicTest(
                module,
                () ->
                        noClasses()
                                .should()
                                .dependOnClassesThat()
                                .resideInAnyPackage(forbiddenPackages)
                                .because(
                                        "engine components must not depend on higher layers or implementations")
                                .check(productionClasses(module)));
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

    /** Imports one engine module and applies the shared library dependency rules. */
    private static JavaClasses productionClasses(String module) {
        Path output = productionOutput("seatunnel-engine/" + module);
        JavaClasses classes = importClasses(output);
        LibraryDependencyRules.check(classes);
        return classes;
    }
}
