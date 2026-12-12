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
import org.apache.seatunnel.architecture.rules.EngineLayerRules;
import org.apache.seatunnel.architecture.rules.LibraryDependencyRules;

import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestFactory;
import org.junit.jupiter.api.io.TempDir;
import org.objectweb.asm.ClassWriter;
import org.objectweb.asm.Opcodes;

import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.importer.ClassFileImporter;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;
import java.util.stream.Stream;

import static com.tngtech.archunit.core.domain.JavaClass.Predicates.equivalentTo;
import static org.apache.seatunnel.utils.ArchitectureClasses.importClasses;
import static org.apache.seatunnel.utils.ArchitectureClasses.productionOutput;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.DynamicTest.dynamicTest;

/** Checks the production dependency boundaries in the current engine reactor. */
@Tag("architecture")
class EngineArchitectureTest {
    /** Import callers and engine overrides together so inherited methods can be resolved. */
    @TestFactory
    Stream<DynamicTest> engineLayers() {
        Map<String, Path> outputs = new LinkedHashMap<>();
        for (String module : EngineLayerRules.modules()) {
            outputs.put(module, productionOutput("seatunnel-engine/" + module));
        }
        JavaClasses engine = importClasses(outputs.values().toArray(new Path[0]));
        return outputs.entrySet().stream()
                .map(
                        entry ->
                                dynamicTest(
                                        Paths.get(entry.getKey()).getFileName().toString(),
                                        () ->
                                                EngineLayerRules.check(
                                                        entry.getKey(), entry.getValue(), engine)));
    }

    /**
     * Rejects a concrete Connector field in the bytecode of a storage contract.
     *
     * @param fixtureRoot directory for the synthetic contract module
     * @throws IOException if the fixture class file cannot be written
     */
    @Test
    void storageContractRejectsAConnectorField(@TempDir Path fixtureRoot) throws IOException {
        Path output = fixtureRoot.resolve("checkpoint-storage-api/target/classes");
        String contract = "org/apache/seatunnel/engine/checkpoint/storage/FixtureContract";
        String connector = "org/apache/seatunnel/connectors/seatunnel/fake/source/FakeSource";
        ClassWriter fixture = new ClassWriter(0);
        fixture.visit(Opcodes.V1_8, Opcodes.ACC_PUBLIC, contract, null, "java/lang/Object", null);
        fixture.visitField(Opcodes.ACC_PRIVATE, "source", "L" + connector + ";", null, null)
                .visitEnd();
        fixture.visitEnd();
        Path classFile = output.resolve(contract + ".class");
        Files.createDirectories(classFile.getParent());
        Files.write(classFile, fixture.toByteArray());

        JavaClasses classes = importClasses(output);
        AssertionError failure =
                assertThrows(
                        AssertionError.class,
                        () ->
                                EngineLayerRules.check(
                                        "seatunnel-engine-storage/checkpoint-storage-api",
                                        output,
                                        classes));
        assertTrue(
                failure.getMessage().contains(connector.replace('/', '.')), failure.getMessage());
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

    /**
     * A caller of the {@link CompletableFuture#thenRunAsync(Runnable)} overload inherited by {@link
     * EngineFuture}.
     *
     * <p>The engine's executor rule rejects the following call because the inherited method uses
     * the future's default executor.
     *
     * <pre>{@code
     * EngineFuture future = new EngineFuture();
     * future.thenRunAsync(() -> {});
     * }</pre>
     */
    private static class AsyncCalls {
        void inherited(EngineFuture future) {
            future.thenRunAsync(() -> {});
        }
    }

    /**
     * A future whose {@link #thenAcceptAsync(Consumer)} override passes {@code Runnable::run} to
     * the {@link CompletableFuture#thenAcceptAsync(Consumer, java.util.concurrent.Executor)
     * two-argument overload}.
     *
     * <p>Both calls below satisfy the engine's executor rule.
     *
     * <pre>{@code
     * EngineFuture future = new EngineFuture();
     * future.thenAcceptAsync(value -> {});           // The override supplies the executor.
     * future.thenRunAsync(() -> {}, Runnable::run);  // The caller supplies the executor.
     * }</pre>
     */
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
