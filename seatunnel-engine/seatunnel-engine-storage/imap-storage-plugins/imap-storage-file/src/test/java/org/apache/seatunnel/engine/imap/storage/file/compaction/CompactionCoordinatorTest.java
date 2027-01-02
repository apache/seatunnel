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

package org.apache.seatunnel.engine.imap.storage.file.compaction;

import org.apache.seatunnel.engine.imap.storage.file.bean.IMapFileData;
import org.apache.seatunnel.engine.imap.storage.file.wal.reader.IFileReader.RecordConsumer;

import org.apache.hadoop.fs.Path;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.awaitility.Awaitility.await;

/** Exercises scheduler failure and cancellation independently of a filesystem's latency. */
class CompactionCoordinatorTest {
    private static final Path DIRECTORY = new Path("file:///compaction-coordinator-test");
    private static final Path INPUT = new Path(DIRECTORY, "segment-1-wal.txt");
    private static final Path SECOND = new Path(DIRECTORY, "segment-2-wal.txt");
    private static final Path THIRD = new Path(DIRECTORY, "segment-3-wal.txt");
    private static final Path SNAPSHOT = new Path(DIRECTORY, "snapshot-1-wal.txt");
    private static final long MAX_BYTES = 1024 * 1024;
    private static final long MAX_KEYS = 100;

    @Test
    void shouldBoundStopAndRetainInputsWhenReadIgnoresInterruption() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        Planner planner = new Planner(plan(INPUT));
        Storage storage =
                new Storage() {
                    @Override
                    public void read(Path input, RecordConsumer<IMapFileData> consumer)
                            throws IOException {
                        entered.countDown();
                        awaitUninterruptibly(release);
                        super.read(input, consumer);
                    }
                };
        storage.put(INPUT, mutation(1, null));
        Closeable registration = register(planner, storage, 50);
        try {
            Assertions.assertTrue(entered.await(5, TimeUnit.SECONDS));
            long start = System.nanoTime();
            Assertions.assertThrows(IOException.class, registration::close);
            Assertions.assertTrue(
                    System.nanoTime() - start < TimeUnit.SECONDS.toNanos(2),
                    "stopping must not wait indefinitely for filesystem I/O");
            Assertions.assertThrows(IOException.class, registration::close);
            storage.assertPaths(INPUT);
            storage.assertContents(INPUT, mutation(1, null));
        } finally {
            release.countDown();
            await().atMost(5, TimeUnit.SECONDS)
                    .untilAsserted(() -> Assertions.assertDoesNotThrow(registration::close));
        }
        Assertions.assertNull(planner.committedSnapshot.get());
        storage.assertPaths(INPUT);
        storage.assertContents(INPUT, mutation(1, null));
    }

    @Test
    void shouldRetainInputsWhenCancellationRacesPublication() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        Planner planner = new Planner(plan(INPUT));
        Storage storage =
                new Storage() {
                    @Override
                    public Path publish(CompactionPlan plan, Collection<IMapFileData> mutations) {
                        entered.countDown();
                        awaitUninterruptibly(release);
                        return super.publish(plan, mutations);
                    }
                };
        storage.put(INPUT, mutation(1, null));
        Closeable registration = register(planner, storage, 50);
        try {
            Assertions.assertTrue(entered.await(5, TimeUnit.SECONDS));
            Assertions.assertThrows(IOException.class, registration::close);
        } finally {
            release.countDown();
            await().atMost(5, TimeUnit.SECONDS)
                    .untilAsserted(() -> Assertions.assertDoesNotThrow(registration::close));
        }
        Assertions.assertNull(planner.committedSnapshot.get());
        storage.assertPaths(INPUT, SNAPSHOT);
        storage.assertContents(SNAPSHOT, mutation(1, null));
        storage.assertContents(INPUT, mutation(1, null));
    }

    @Test
    void shouldRetryRecoverableReadFailure() throws Exception {
        Planner planner = new Planner(plan(INPUT, SECOND));
        AtomicBoolean failOnce = new AtomicBoolean(true);
        Storage storage =
                new Storage() {
                    @Override
                    public void read(Path input, RecordConsumer<IMapFileData> consumer)
                            throws IOException {
                        if (input.equals(SECOND) && failOnce.getAndSet(false)) {
                            throw new IOException("temporary read failure");
                        }
                        super.read(input, consumer);
                    }
                };
        storage.put(INPUT, mutation(1, null));
        storage.put(SECOND, mutation(2, 100L));
        storage.put(THIRD, mutation(3, null)); // Not selected by the planner.
        try (Closeable ignored = register(planner, storage, 1000)) {
            await().atMost(5, TimeUnit.SECONDS)
                    .untilAsserted(() -> storage.assertPaths(SNAPSHOT, THIRD));
            Assertions.assertFalse(failOnce.get());
            Assertions.assertEquals(SNAPSHOT, planner.committedSnapshot.get());
            storage.assertContents(SNAPSHOT, mutation(2, 100L));
            storage.assertContents(THIRD, mutation(3, null));
        }
    }

    @Test
    void shouldNotRereadDeferredPlanUntilSelectedInputsChange() throws Exception {
        CompactionPlan deferred = plan(INPUT, SECOND);
        Planner planner = new Planner(deferred);
        Storage storage = new Storage();
        // Two distinct keys exceed a key limit of one.
        storage.put(INPUT, mutation((byte) 1, 1, null));
        storage.put(SECOND, mutation((byte) 2, 2, null));
        try (Closeable ignored =
                CompactionCoordinator.register(planner, storage, 1, MAX_BYTES, 1, 1000)) {
            await().atMost(5, TimeUnit.SECONDS)
                    .untilAsserted(() -> Assertions.assertTrue(planner.selections.get() >= 3));
            Assertions.assertEquals(2, storage.reads.get());
            Assertions.assertNull(planner.committedSnapshot.get());
            // The deferral is reported so that a planner can stop selecting. This planner keeps
            // its plan, which the coordinator skips until the selected inputs change.
            Assertions.assertSame(deferred, planner.deferred.get());
            storage.assertPaths(INPUT, SECOND);
            storage.assertContents(INPUT, mutation((byte) 1, 1, null));
            storage.assertContents(SECOND, mutation((byte) 2, 2, null));

            // A plan without the second key stays within the limit.
            storage.put(THIRD, mutation((byte) 1, 3, null));
            planner.selected.set(plan(INPUT, THIRD));
            await().atMost(5, TimeUnit.SECONDS)
                    .untilAsserted(() -> storage.assertPaths(SECOND, SNAPSHOT));
            Assertions.assertEquals(4, storage.reads.get());
            Assertions.assertEquals(SNAPSHOT, planner.committedSnapshot.get());
            storage.assertContents(SNAPSHOT, mutation((byte) 1, 3, null));
            storage.assertContents(SECOND, mutation((byte) 2, 2, null));
        }
    }

    @Test
    void shouldPauseARegionAfterACapacityLimitWithoutRereadingIt() throws Exception {
        RegionCompactionPlanner region = new RegionCompactionPlanner(DIRECTORY);
        AtomicInteger selections = new AtomicInteger();
        Storage storage = new Storage();
        // Two distinct keys exceed a key limit of one.
        storage.put(INPUT, mutation((byte) 1, 1, null), mutation((byte) 2, 2, null));
        region.sealed(INPUT);
        try (Closeable ignored =
                CompactionCoordinator.register(
                        counting(region, selections), storage, 1, MAX_BYTES, 1, 1000)) {
            await().atMost(5, TimeUnit.SECONDS)
                    .untilAsserted(() -> Assertions.assertFalse(region.plan().isPresent()));
            Assertions.assertEquals(1, storage.reads.get());

            // A later segment changes what the region could select, but the first segment must
            // not be read again.
            storage.put(SECOND, mutation((byte) 1, 3, null));
            region.sealed(SECOND);
            int selectionsAtSeal = selections.get();
            await().atMost(5, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> Assertions.assertTrue(selections.get() >= selectionsAtSeal + 2));
            Assertions.assertEquals(1, storage.reads.get());
            Assertions.assertFalse(region.plan().isPresent());
            storage.assertPaths(INPUT, SECOND);
            storage.assertContents(INPUT, mutation((byte) 1, 1, null), mutation((byte) 2, 2, null));
            storage.assertContents(SECOND, mutation((byte) 1, 3, null));
        }
    }

    @Test
    void shouldPauseARegionThatKeepsSealingWhileReplacedInputsCannotBeDeleted() throws Exception {
        RegionCompactionPlanner region = new RegionCompactionPlanner(DIRECTORY);
        AtomicInteger deletions = new AtomicInteger();
        Storage storage =
                new Storage() {
                    @Override
                    public void delete(Path input) throws IOException {
                        deletions.incrementAndGet();
                        throw new IOException("synthetic persistent delete failure");
                    }
                };
        storage.put(INPUT, mutation(1, null));
        region.sealed(INPUT);
        try (Closeable ignored = register(region, storage, 1000)) {
            // The snapshot is published and committed, but its input cannot be deleted. Every
            // later run fails at that deletion before it selects anything.
            await().atMost(5, TimeUnit.SECONDS)
                    .untilAsserted(() -> Assertions.assertTrue(deletions.get() >= 2));
            storage.assertPaths(INPUT, SNAPSHOT);

            for (int i = 0; i < RegionCompactionPlanner.MAX_SEALED_SEGMENTS; i++) {
                region.sealed(new Path(DIRECTORY, "segment-later-" + i + "-wal.txt"));
            }
            // The snapshot and as many segments as a region may hold: the plan stops growing here.
            Assertions.assertEquals(
                    1 + RegionCompactionPlanner.MAX_SEALED_SEGMENTS,
                    region.plan().get().getInputs().size());

            region.sealed(new Path(DIRECTORY, "segment-one-too-many-wal.txt"));
            Assertions.assertFalse(region.plan().isPresent());
            storage.assertPaths(INPUT, SNAPSHOT);
            storage.assertContents(INPUT, mutation(1, null));
            storage.assertContents(SNAPSHOT, mutation(1, null));
        }
    }

    @Test
    void shouldPauseARegionThatSealsPastTheLimitWhileAnotherRegionHoldsTheCompactionThread()
            throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        Planner busyPlanner = new Planner(plan(INPUT));
        Storage busyStorage =
                new Storage() {
                    @Override
                    public void read(Path input, RecordConsumer<IMapFileData> consumer)
                            throws IOException {
                        entered.countDown();
                        awaitUninterruptibly(release);
                        super.read(input, consumer);
                    }
                };
        busyStorage.put(INPUT, mutation(1, null));
        RegionCompactionPlanner region = new RegionCompactionPlanner(DIRECTORY);
        AtomicInteger selections = new AtomicInteger();
        Storage storage = new Storage();
        Closeable busy = register(busyPlanner, busyStorage, 1000);
        try {
            // From here on the only compaction thread stays inside the other region's read.
            Assertions.assertTrue(entered.await(5, TimeUnit.SECONDS));
            try (Closeable ignored = register(counting(region, selections), storage, 1000)) {
                List<Path> sealed = new ArrayList<>();
                for (int i = 0; i < RegionCompactionPlanner.MAX_SEALED_SEGMENTS; i++) {
                    Path segment = new Path(DIRECTORY, "segment-held-" + i + "-wal.txt");
                    storage.put(segment, mutation(1, null));
                    region.sealed(segment);
                    sealed.add(segment);
                }
                Assertions.assertEquals(sealed, region.plan().get().getInputs());

                Path oneTooMany = new Path(DIRECTORY, "segment-one-too-many-wal.txt");
                storage.put(oneTooMany, mutation(2, null));
                region.sealed(oneTooMany);
                sealed.add(oneTooMany);
                // The region paused although none of its runs has started, let alone failed.
                Assertions.assertFalse(region.plan().isPresent());
                Assertions.assertEquals(0, selections.get());

                release.countDown();
                // Once the thread is free, the region is asked, selects nothing and leaves every
                // segment in place for replay.
                await().atMost(5, TimeUnit.SECONDS)
                        .untilAsserted(() -> Assertions.assertTrue(selections.get() >= 1));
                Assertions.assertEquals(0, storage.reads.get());
                storage.assertPaths(sealed.toArray(new Path[0]));
                storage.assertContents(sealed.get(0), mutation(1, null));
                storage.assertContents(oneTooMany, mutation(2, null));
            }
        } finally {
            release.countDown();
            await().atMost(5, TimeUnit.SECONDS)
                    .untilAsserted(() -> Assertions.assertDoesNotThrow(busy::close));
        }
    }

    @Test
    void shouldCountOnlySegmentsThatStillWaitForCompaction() {
        RegionCompactionPlanner region = new RegionCompactionPlanner(DIRECTORY);
        for (int i = 0; i < RegionCompactionPlanner.MAX_SEALED_SEGMENTS; i++) {
            region.sealed(new Path(DIRECTORY, "segment-" + i + "-wal.txt"));
        }
        // The commit replaces every sealed segment, so none of them counts any longer.
        region.committed(region.plan().get(), SNAPSHOT);

        for (int i = 0; i < RegionCompactionPlanner.MAX_SEALED_SEGMENTS; i++) {
            region.sealed(new Path(DIRECTORY, "segment-later-" + i + "-wal.txt"));
        }
        Assertions.assertEquals(
                1 + RegionCompactionPlanner.MAX_SEALED_SEGMENTS,
                region.plan().get().getInputs().size());
    }

    @Test
    void shouldDisableFatalTaskWhileOtherWritersContinue() throws Exception {
        AtomicInteger failedReads = new AtomicInteger();
        Planner failedPlanner = new Planner(plan(INPUT));
        Storage failedStorage =
                new Storage() {
                    @Override
                    public void read(Path input, RecordConsumer<IMapFileData> consumer) {
                        failedReads.incrementAndGet();
                        throw new AssertionError("synthetic fatal compaction failure");
                    }
                };
        failedStorage.put(INPUT, mutation(1, null));
        AtomicInteger otherAttempts = new AtomicInteger();
        CompactionPlanner otherPlanner =
                new CompactionPlanner() {
                    @Override
                    public Optional<CompactionPlan> plan() {
                        otherAttempts.incrementAndGet();
                        return Optional.empty();
                    }

                    @Override
                    public void committed(CompactionPlan plan, Path snapshot) {
                        Assertions.fail("an empty plan cannot be committed");
                    }
                };
        try (Closeable failed = register(failedPlanner, failedStorage, 1000);
                Closeable other = register(otherPlanner, new Storage(), 1000)) {
            await().atMost(6, TimeUnit.SECONDS)
                    .untilAsserted(() -> Assertions.assertTrue(otherAttempts.get() >= 3));
            Assertions.assertEquals(1, failedReads.get());
            Assertions.assertNull(failedPlanner.committedSnapshot.get());
            failedStorage.assertPaths(INPUT);
            failedStorage.assertContents(INPUT, mutation(1, null));
        }
    }

    private static Closeable register(
            CompactionPlanner planner, CompactionStorage storage, long stopTimeoutMillis) {
        return CompactionCoordinator.register(
                planner, storage, 1, MAX_BYTES, MAX_KEYS, stopTimeoutMillis);
    }

    /** Counts the runs that reach the region's planner. */
    private static CompactionPlanner counting(
            RegionCompactionPlanner region, AtomicInteger selections) {
        return new CompactionPlanner() {
            @Override
            public Optional<CompactionPlan> plan() {
                selections.incrementAndGet();
                return region.plan();
            }

            @Override
            public void committed(CompactionPlan plan, Path snapshot) {
                region.committed(plan, snapshot);
            }

            @Override
            public void deferred(CompactionPlan plan) {
                region.deferred(plan);
            }
        };
    }

    private static CompactionPlan plan(Path... inputs) {
        return new CompactionPlan(Arrays.asList(inputs), DIRECTORY);
    }

    private static IMapFileData mutation(long timestamp, Long expirationTime) {
        return mutation((byte) 1, timestamp, expirationTime);
    }

    private static IMapFileData mutation(byte key, long timestamp, Long expirationTime) {
        return IMapFileData.builder()
                .key(new byte[] {key})
                .keyClassName("key")
                .value(new byte[] {(byte) timestamp})
                .valueClassName("value")
                .timestamp(timestamp)
                .expirationTime(expirationTime)
                .build();
    }

    private static void awaitUninterruptibly(CountDownLatch latch) {
        boolean released = false;
        while (!released) {
            try {
                latch.await();
                released = true;
            } catch (InterruptedException ignored) {
                // Simulate filesystem I/O that does not honor the cancellation interrupt.
            }
        }
    }

    private static final class Planner implements CompactionPlanner {
        private final AtomicReference<CompactionPlan> selected;
        private final AtomicInteger selections = new AtomicInteger();
        private final AtomicReference<Path> committedSnapshot = new AtomicReference<>();
        private final AtomicReference<CompactionPlan> deferred = new AtomicReference<>();

        private Planner(CompactionPlan plan) {
            selected = new AtomicReference<>(plan);
        }

        @Override
        public Optional<CompactionPlan> plan() {
            selections.incrementAndGet();
            return Optional.ofNullable(selected.get());
        }

        @Override
        public void committed(CompactionPlan plan, Path snapshot) {
            Assertions.assertTrue(selected.compareAndSet(plan, null), "Unexpected plan at commit");
            committedSnapshot.set(snapshot);
        }

        @Override
        public void deferred(CompactionPlan plan) {
            deferred.set(plan);
        }
    }

    private static class Storage implements CompactionStorage {
        private final Map<Path, List<IMapFileData>> files = new ConcurrentHashMap<>();
        private final AtomicInteger reads = new AtomicInteger();
        private final AtomicInteger snapshotNumber = new AtomicInteger();

        void put(Path path, IMapFileData... mutations) {
            files.put(path, Arrays.asList(mutations));
        }

        void assertPaths(Path... expected) {
            Assertions.assertEquals(new HashSet<>(Arrays.asList(expected)), files.keySet());
        }

        void assertContents(Path path, IMapFileData... expected) {
            Assertions.assertEquals(Arrays.asList(expected), files.get(path), path.toString());
        }

        @Override
        public void read(Path input, RecordConsumer<IMapFileData> consumer) throws IOException {
            reads.incrementAndGet();
            List<IMapFileData> records = files.get(input);
            if (records == null) {
                throw new IOException("Missing compaction input: " + input);
            }
            for (IMapFileData record : records) {
                consumer.accept(record);
            }
        }

        @Override
        public Path publish(CompactionPlan plan, Collection<IMapFileData> mutations) {
            Path snapshot =
                    new Path(
                            plan.getOutputDirectory(),
                            "snapshot-" + snapshotNumber.incrementAndGet() + "-wal.txt");
            files.put(snapshot, new ArrayList<>(mutations));
            return snapshot;
        }

        @Override
        public void delete(Path input) throws IOException {
            files.remove(input);
        }
    }
}
