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

package org.apache.seatunnel.engine.store.rocksdb;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.io.TempDir;
import org.rocksdb.Options;
import org.rocksdb.RocksDB;
import org.rocksdb.RocksDBException;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RocksDbControlDatabaseTest {
    private static final byte[] ROW = {1};
    private static final byte[] VALUE = {31};
    private static final byte[] INITIAL_EXPIRY = {2, 1};
    private static final byte[] NEXT_EXPIRY = {2, 2};

    @TempDir Path root;

    @Test
    void marksAnEmptyDatabaseAndRecognizesItOnReopen() throws Exception {
        RocksDB.loadLibrary();
        Path directory = root.resolve("control");
        try (Options options = new Options().setCreateIfMissing(true);
                RocksDB empty = RocksDB.open(options, directory.toString())) {
            assertNull(empty.get(ROW));
        }
        try (RocksDbControlDatabase store = database(root, () -> true)) {
            store.put(ROW, VALUE);
        }
        try (Options options = new Options();
                RocksDB persisted = RocksDB.open(options, directory.toString())) {
            assertArrayEquals(
                    "seatunnel-engine-control-state/v1".getBytes(StandardCharsets.US_ASCII),
                    persisted.get(new byte[] {0}));
        }
        try (RocksDbControlDatabase reopened = database(root, () -> true)) {
            assertArrayEquals(VALUE, reopened.get(ROW));
        }
    }

    @Test
    void rejectsUnmarkedRecordsMonitoringAndFutureVersionsWithoutChangingTheirValues()
            throws Exception {
        assertIncompatibleStore(root.resolve("unmarked"), null);
        assertIncompatibleStore(root.resolve("monitoring"), new byte[16]);
        assertIncompatibleStore(
                root.resolve("future"),
                "seatunnel-engine-control-state/v2".getBytes(StandardCharsets.US_ASCII));
    }

    private static void assertIncompatibleStore(Path root, byte[] marker) throws Exception {
        RocksDB.loadLibrary();
        Path directory = Files.createDirectories(root.resolve("control"));
        byte[] formatKey = {0};
        try (Options options = new Options().setCreateIfMissing(true);
                RocksDB foreign = RocksDB.open(options, directory.toString())) {
            if (marker != null) {
                foreign.put(formatKey, marker);
            }
            foreign.put(ROW, VALUE);
        }
        try (RocksDbControlDatabase control = database(root, () -> true)) {
            IllegalStateException failure =
                    assertThrows(IllegalStateException.class, () -> control.delete(ROW));
            assertTrue(failure.getMessage().contains("Incompatible RocksDB control-state format"));
        }
        try (Options options = new Options();
                RocksDB untouched = RocksDB.open(options, directory.toString())) {
            assertArrayEquals(marker, untouched.get(formatKey));
            assertArrayEquals(VALUE, untouched.get(ROW));
        }
    }

    @Test
    void refusesToInitializeAnUnrelatedDirectory() throws Exception {
        Path directory = Files.createDirectories(root.resolve("control"));
        Path existing = directory.resolve("unrelated");
        Files.write(existing, VALUE);
        try (RocksDbControlDatabase control = database(root, () -> true)) {
            assertThrows(IllegalStateException.class, () -> control.put(ROW, VALUE));
        }
        assertArrayEquals(VALUE, Files.readAllBytes(existing));
        assertFalse(Files.exists(directory.resolve("CURRENT")));
    }

    @Test
    void replaysAcknowledgedChangesAfterKillingTheOnlyWriter() throws Exception {
        Process holder = launchOwner();
        try (RocksDbControlDatabase successor = database(root, () -> true)) {
            assertLocked(() -> successor.put(ROW, new byte[0]));
            holder.destroyForcibly();
            assertTrue(holder.waitFor(20, TimeUnit.SECONDS));
            assertArrayEquals(VALUE, successor.get(ROW));
            assertNull(successor.get(INITIAL_EXPIRY));
            assertArrayEquals(new byte[0], successor.get(NEXT_EXPIRY));
        } finally {
            terminate(holder);
        }
    }

    @Test
    void idleFormerOwnerReleasesTheLockAndCannotOverwriteTheSuccessor() throws Exception {
        Process holder = launchOwner();
        try (RocksDbControlDatabase successor = database(root, () -> true)) {
            assertLocked(() -> successor.put(ROW, new byte[0]));
            Files.createFile(root.resolve("lost-election"));
            await().atMost(15, TimeUnit.SECONDS)
                    .ignoreExceptions()
                    .untilAsserted(() -> assertArrayEquals(VALUE, successor.get(ROW)));
            byte[] newer = {32};
            successor.put(ROW, newer);
            // The old process sees itself as eligible again. The successor still owns the volume.
            Files.delete(root.resolve("lost-election"));
            Files.createFile(root.resolve("try-old-writer"));
            assertTrue(holder.waitFor(20, TimeUnit.SECONDS));
            assertEquals(0, holder.exitValue(), () -> processOutput(root));
            assertArrayEquals(newer, successor.get(ROW));
        } finally {
            terminate(holder);
        }
    }

    @Test
    void checksTheRoleDuringScansAndOpensLazily() {
        AtomicBoolean elected = new AtomicBoolean();
        try (RocksDbControlDatabase store = database(root, elected::get)) {
            assertThrows(IllegalStateException.class, () -> store.get(ROW));
            assertFalse(Files.exists(root.resolve("control")));
            elected.set(true);
            store.put(INITIAL_EXPIRY, VALUE);
            store.put(NEXT_EXPIRY, VALUE);
            List<Byte> visited = new ArrayList<>();
            store.scanWhile(
                    new byte[] {2},
                    (key, value) -> {
                        visited.add(key[1]);
                        return false;
                    });
            assertEquals(List.of((byte) 1), visited);
            visited.clear();
            store.scanKeys(new byte[] {2}, key -> visited.add(key[1]));
            assertEquals(List.of((byte) 1, (byte) 2), visited);
            assertFalse(store.contains(ROW));
            store.put(ROW, new byte[0]);
            assertTrue(store.contains(ROW));
            assertThrows(
                    IllegalStateException.class,
                    () ->
                            store.scan(
                                    new byte[] {2},
                                    (key, value) -> {
                                        elected.set(false);
                                        store.delete(key);
                                    }));
            try (RocksDbControlDatabase successor = database(root, () -> true)) {
                assertArrayEquals(VALUE, successor.get(INITIAL_EXPIRY));
                successor.update(ROW, null, INITIAL_EXPIRY, null);
                assertNull(successor.get(INITIAL_EXPIRY));
            }
        }
    }

    private static RocksDbControlDatabase database(Path root, BooleanSupplier localCoordinator) {
        return new RocksDbControlDatabase(root.resolve("control"), localCoordinator);
    }

    private Process launchOwner() throws Exception {
        Process child =
                new ProcessBuilder(
                                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                                "-cp",
                                System.getProperty(
                                        "surefire.test.class.path",
                                        System.getProperty("java.class.path")),
                                ProcessOwner.class.getName(),
                                root.toString())
                        .redirectErrorStream(true)
                        .redirectOutput(root.resolve("owner.log").toFile())
                        .start();
        try {
            await().atMost(20, TimeUnit.SECONDS)
                    .until(() -> !child.isAlive() || Files.exists(root.resolve("ready")));
            assertTrue(child.isAlive(), () -> processOutput(root));
            return child;
        } catch (Exception | AssertionError failure) {
            terminate(child);
            throw failure;
        }
    }

    private static String processOutput(Path root) {
        try {
            return Files.readString(root.resolve("owner.log"));
        } catch (IOException failure) {
            throw new AssertionError(failure);
        }
    }

    private static void assertLocked(Executable operation) {
        IllegalStateException failure = assertThrows(IllegalStateException.class, operation);
        assertTrue(failure.getCause() instanceof RocksDBException, failure::toString);
        assertTrue(failure.getCause().getMessage().contains("LOCK"), failure::toString);
    }

    private static void terminate(Process process) throws InterruptedException {
        process.destroyForcibly();
        assertTrue(process.waitFor(20, TimeUnit.SECONDS));
    }

    /**
     * Runs in a different JVM so ownership and abrupt exit exercise the filesystem's native lock.
     */
    public static final class ProcessOwner {
        public static void main(String[] args) throws Exception {
            Path root = Path.of(args[0]);
            try (RocksDbControlDatabase store =
                    database(root, () -> !Files.exists(root.resolve("lost-election")))) {
                store.update(ROW, new byte[] {30}, null, INITIAL_EXPIRY);
                store.update(ROW, VALUE, INITIAL_EXPIRY, NEXT_EXPIRY);
                Files.createFile(root.resolve("ready"));
                await().atMost(40, TimeUnit.SECONDS)
                        .until(() -> Files.exists(root.resolve("try-old-writer")));
                assertLocked(() -> store.put(ROW, new byte[0]));
            }
        }
    }
}
