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

package org.apache.seatunnel.engine.server.resourcemanager.allocation.strategy;

import org.apache.seatunnel.shade.com.google.common.collect.EvictingQueue;

import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotAssignedProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SystemLoadInfo;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;
import org.apache.seatunnel.engine.server.utils.SystemLoadCalculate;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.hazelcast.cluster.Address;

import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

/** Verifies that slot allocation bookkeeping is isolated per job and thread-safe. */
class SlotAllocationStrategyTest {

    private static final long JOB_ONE = 1L;
    private static final long JOB_TWO = 2L;
    private static final int SLOTS_PER_WORKER = 4;

    private Address workerOneAddress;
    private Address workerTwoAddress;
    private WorkerProfile workerOne;
    private WorkerProfile workerTwo;
    private List<WorkerProfile> workers;

    @BeforeEach
    void setUp() throws UnknownHostException {
        workerOneAddress = new Address("127.0.0.1", 5801);
        workerTwoAddress = new Address("127.0.0.1", 5802);
        workerOne = worker(workerOneAddress);
        workerTwo = worker(workerTwoAddress);
        // Both min() and max() keep the first element when the comparator reports a tie.
        workers = Arrays.asList(workerOne, workerTwo);
    }

    @Test
    void slotRatioSelectsAWorkerWithoutAPreApplyReset() {
        SlotRatioStrategy strategy = new SlotRatioStrategy();

        assertSame(workerOne, strategy.selectWorker(workers, JOB_ONE).orElseThrow());
    }

    @Test
    void slotRatioSpreadsAllocationsOfOneJobAcrossWorkers() {
        SlotRatioStrategy strategy = new SlotRatioStrategy();

        assertSame(workerOne, strategy.selectWorker(workers, JOB_ONE).orElseThrow());
        assertSame(workerTwo, strategy.selectWorker(workers, JOB_ONE).orElseThrow());
    }

    @Test
    void slotRatioCountsExistingAssignmentsWhenOnlyOneWorkerIsEligible() {
        SlotRatioStrategy strategy = new SlotRatioStrategy();
        when(workerOne.getAssignedSlots()).thenReturn(new SlotProfile[2]);
        when(workerOne.getUnassignedSlots()).thenReturn(new SlotProfile[2]);
        when(workerTwo.getAssignedSlots()).thenReturn(new SlotProfile[2]);
        when(workerTwo.getUnassignedSlots()).thenReturn(new SlotProfile[2]);

        // Worker two can accept requests only after the first placement.
        assertSame(workerOne, strategy.selectWorker(List.of(workerOne), JOB_ONE).orElseThrow());
        assertSame(workerTwo, strategy.selectWorker(workers, JOB_ONE).orElseThrow());
        assertEquals(3, strategy.recordedAssignedSlots(JOB_ONE, workerOneAddress));
    }

    @Test
    void slotRatioResettingOneJobKeepsAnotherJobsCounters() {
        SlotRatioStrategy strategy = new SlotRatioStrategy();
        assertSame(workerOne, strategy.selectWorker(workers, JOB_TWO).orElseThrow());

        // Job one starts its own allocation round; that must not clear job two's counters.
        strategy.resetJobState(JOB_ONE);

        assertSame(workerTwo, strategy.selectWorker(workers, JOB_TWO).orElseThrow());
    }

    @Test
    void slotRatioResetStartsTheGivenJobFromFreshWorkerProfiles() {
        SlotRatioStrategy strategy = new SlotRatioStrategy();
        assertSame(workerOne, strategy.selectWorker(workers, JOB_ONE).orElseThrow());

        strategy.resetJobState(JOB_ONE);

        assertSame(workerOne, strategy.selectWorker(workers, JOB_ONE).orElseThrow());
        assertEquals(1, strategy.recordedAssignedSlots(JOB_ONE, workerOneAddress));
    }

    @Test
    void slotRatioKeepsConcurrentJobsInSeparateCounters() throws Exception {
        SlotRatioStrategy strategy = new SlotRatioStrategy();
        int selectionsPerJob = 32;
        ExecutorService executor = Executors.newFixedThreadPool(8);
        try {
            List<Future<?>> futures = new ArrayList<>();
            for (int i = 0; i < selectionsPerJob; i++) {
                futures.add(executor.submit(() -> strategy.selectWorker(workers, JOB_ONE)));
                futures.add(executor.submit(() -> strategy.selectWorker(workers, JOB_TWO)));
            }
            for (Future<?> future : futures) {
                future.get(30, TimeUnit.SECONDS);
            }
        } finally {
            executor.shutdownNow();
        }

        assertEquals(selectionsPerJob, recordedSlots(strategy, JOB_ONE));
        assertEquals(selectionsPerJob, recordedSlots(strategy, JOB_TWO));

        // Dropping one job's state must leave the counters of the other job intact.
        strategy.resetJobState(JOB_ONE);
        assertEquals(0, recordedSlots(strategy, JOB_ONE));
        assertEquals(selectionsPerJob, recordedSlots(strategy, JOB_TWO));
    }

    @Test
    @SuppressWarnings("deprecation")
    void slotRatioKeepsTheLegacyUnscopedAccessorsWorking() {
        SlotRatioStrategy strategy = new SlotRatioStrategy();
        // The former Lombok field started as null, so the getter keeps reporting null until a map
        // is installed.
        assertNull(strategy.getWorkerAssignedSlots());

        SlotAssignedProfile legacyProfile = new SlotAssignedProfile(0.0, 2, SLOTS_PER_WORKER);
        // A plain map is installed deliberately: the legacy setter must keep the caller's
        // reference instead of copying it into a strategy-owned concurrent map.
        Map<Address, SlotAssignedProfile> legacy = new HashMap<>();
        legacy.put(workerOneAddress, legacyProfile);
        strategy.setWorkerAssignedSlots(legacy);

        // Identity and aliasing of the installed map are preserved.
        assertSame(legacy, strategy.getWorkerAssignedSlots());
        assertSame(legacyProfile, strategy.getWorkerAssignedSlots().get(workerOneAddress));

        // The unscoped selection path still updates the installed map, exactly as before.
        assertSame(workerTwo, strategy.selectWorker(workers).orElseThrow());
        assertEquals(
                1,
                strategy.getWorkerAssignedSlots()
                        .get(workerTwoAddress)
                        .getCurrentTaskAssignedSlotsNum());

        // A real job keeps its own counters; it neither reads nor mutates the legacy map.
        assertSame(workerOne, strategy.selectWorker(workers, JOB_ONE).orElseThrow());
        assertEquals(
                2,
                strategy.getWorkerAssignedSlots()
                        .get(workerOneAddress)
                        .getCurrentTaskAssignedSlotsNum());
        assertEquals(1, strategy.recordedAssignedSlots(JOB_ONE, workerOneAddress));
        assertEquals(0, strategy.recordedAssignedSlots(JOB_ONE, workerTwoAddress));

        // Resetting the job leaves the legacy map untouched as well.
        strategy.resetJobState(JOB_ONE);
        assertSame(legacy, strategy.getWorkerAssignedSlots());
        assertEquals(
                2,
                strategy.getWorkerAssignedSlots()
                        .get(workerOneAddress)
                        .getCurrentTaskAssignedSlotsNum());

        // Clearing mirrors the former null initial state.
        strategy.setWorkerAssignedSlots(null);
        assertNull(strategy.getWorkerAssignedSlots());
    }

    @Test
    @SuppressWarnings("deprecation")
    void systemLoadKeepsTheLegacyUnscopedAccessorsWorking() {
        SystemLoadStrategy strategy = new SystemLoadStrategy(loadMap(0.2, 0.45));
        assertNull(strategy.getWorkerAssignedSlots());

        SlotAssignedProfile legacyProfile = new SlotAssignedProfile(0.0, 3, SLOTS_PER_WORKER);
        Map<Address, SlotAssignedProfile> legacy = new HashMap<>();
        legacy.put(workerOneAddress, legacyProfile);
        strategy.setWorkerAssignedSlots(legacy);

        assertSame(legacy, strategy.getWorkerAssignedSlots());
        assertSame(legacyProfile, strategy.getWorkerAssignedSlots().get(workerOneAddress));

        // The unscoped selection path still updates the installed map, exactly as before.
        strategy.selectWorker(workers).orElseThrow();
        assertEquals(4, legacyAssignedSlots(strategy));

        // A real job keeps its own counters; it neither reads nor mutates the legacy map.
        assertSame(workerOne, strategy.selectWorker(workers, JOB_ONE).orElseThrow());
        assertSame(legacy, strategy.getWorkerAssignedSlots());
        assertEquals(4, legacyAssignedSlots(strategy));
        assertEquals(
                3,
                strategy.getWorkerAssignedSlots()
                        .get(workerOneAddress)
                        .getCurrentTaskAssignedSlotsNum());

        strategy.resetJobState(JOB_ONE);
        assertSame(legacy, strategy.getWorkerAssignedSlots());
        assertEquals(4, legacyAssignedSlots(strategy));

        strategy.setWorkerAssignedSlots(null);
        assertNull(strategy.getWorkerAssignedSlots());
    }

    @Test
    void systemLoadSelectsAWorkerWithoutAPreApplyReset() {
        SystemLoadStrategy strategy = new SystemLoadStrategy(loadMap(0.2, 0.2));

        assertSame(workerOne, strategy.selectWorker(workers, JOB_ONE).orElseThrow());
    }

    @Test
    void systemLoadResettingOneJobKeepsAnotherJobsCounters() {
        // Worker one is less loaded, so it stays the preferred worker for the first three slots.
        // The fourth selection only moves to worker two while worker one's three recorded slots
        // are still visible, which makes the job isolation observable.
        SystemLoadStrategy strategy = new SystemLoadStrategy(loadMap(0.2, 0.45));

        assertSame(workerOne, strategy.selectWorker(workers, JOB_TWO).orElseThrow());
        assertSame(workerOne, strategy.selectWorker(workers, JOB_TWO).orElseThrow());
        assertSame(workerOne, strategy.selectWorker(workers, JOB_TWO).orElseThrow());

        // Job one starts its own allocation round; that must not clear job two's counters.
        strategy.resetJobState(JOB_ONE);

        // A wiped job-two counter would make worker one the preferred worker again.
        assertSame(workerTwo, strategy.selectWorker(workers, JOB_TWO).orElseThrow());
    }

    @Test
    void systemLoadPreservesFiveSampleSlidingWindowAndWeight() {
        SystemLoadStrategy strategy = new SystemLoadStrategy();
        assertFalse(strategy.hasLoadInfo(workerOneAddress));
        assertEquals(0.0, strategy.calculateWeight(workerOne, new ConcurrentHashMap<>()));

        // Push 6 samples so the oldest (0.9, 0.9) is evicted from the 5-sample sliding window.
        strategy.updateWorkerLoad(workerOneAddress, new SystemLoadInfo(0.9, 0.9));
        SystemLoadInfo[] keptSamples = {
            new SystemLoadInfo(0.3, 0.2),
            new SystemLoadInfo(0.4, 0.3),
            new SystemLoadInfo(0.5, 0.4),
            new SystemLoadInfo(0.7, 0.6),
            new SystemLoadInfo(0.6, 0.5)
        };
        EvictingQueue<SystemLoadInfo> expectedQueue = EvictingQueue.create(5);
        for (SystemLoadInfo sample : keptSamples) {
            strategy.updateWorkerLoad(workerOneAddress, sample);
            expectedQueue.add(sample);
        }

        assertTrue(strategy.hasLoadInfo(workerOneAddress));
        double expectedWeight =
                new SystemLoadCalculate()
                        .calculate(expectedQueue, workerOne, new ConcurrentHashMap<>());
        double actualWeight = strategy.calculateWeight(workerOne, new ConcurrentHashMap<>());
        assertEquals(expectedWeight, actualWeight, 1e-12);
    }

    @Test
    void systemLoadScoresTheOriginalWindowWhenSamplesAreEvictedDuringIteration() {
        SystemLoadStrategy strategy = new SystemLoadStrategy();
        SystemLoadInfo firstSample = spy(new SystemLoadInfo(0.2, 0.2));
        strategy.updateWorkerLoad(workerOneAddress, firstSample);
        for (int i = 1; i < 5; i++) {
            strategy.updateWorkerLoad(workerOneAddress, new SystemLoadInfo(0.2, 0.2));
        }
        double originalWeight = strategy.calculateWeight(workerOne, new ConcurrentHashMap<>());

        // Evict both the sample being scored and the next one before iteration can continue.
        Runnable evictSamples =
                () -> {
                    strategy.updateWorkerLoad(workerOneAddress, new SystemLoadInfo(0.8, 0.8));
                    strategy.updateWorkerLoad(workerOneAddress, new SystemLoadInfo(0.8, 0.8));
                };
        ExecutorService updater = Executors.newSingleThreadExecutor();
        try {
            when(firstSample.getCpuPercentage())
                    .thenAnswer(
                            invocation -> {
                                updater.submit(evictSamples).get(10, TimeUnit.SECONDS);
                                return invocation.callRealMethod();
                            });

            assertEquals(
                    originalWeight,
                    strategy.calculateWeight(workerOne, new ConcurrentHashMap<>()),
                    1e-12);
            assertTrue(
                    strategy.calculateWeight(workerOne, new ConcurrentHashMap<>())
                            < originalWeight);
        } finally {
            updater.shutdownNow();
        }
    }

    @Test
    void systemLoadHandlesConcurrentUpdatesAndSchedulingReads() throws Exception {
        SystemLoadStrategy strategy = new SystemLoadStrategy();
        // Fill both workers' 5-sample windows upfront so every concurrent update triggers eviction.
        for (int i = 0; i < 5; i++) {
            strategy.updateWorkerLoad(workerOneAddress, new SystemLoadInfo(0.2, 0.2));
            strategy.updateWorkerLoad(workerTwoAddress, new SystemLoadInfo(0.4, 0.4));
        }

        int writerCount = 2;
        int readerCount = 4;
        int readerIterations = 10_000;
        CountDownLatch readyLatch = new CountDownLatch(writerCount + readerCount);
        CountDownLatch startLatch = new CountDownLatch(1);
        AtomicInteger activeReaders = new AtomicInteger(readerCount);
        AtomicReference<Throwable> failure = new AtomicReference<>();

        ExecutorService executor = Executors.newFixedThreadPool(writerCount + readerCount);
        try {
            List<Future<?>> futures = new ArrayList<>();
            for (int w = 0; w < writerCount; w++) {
                final int writerId = w;
                futures.add(
                        executor.submit(
                                () -> {
                                    readyLatch.countDown();
                                    try {
                                        startLatch.await(10, TimeUnit.SECONDS);
                                        int tick = 0;
                                        while (activeReaders.get() > 0 && failure.get() == null) {
                                            double load = 0.1 + ((tick + writerId) % 8) * 0.1;
                                            strategy.updateWorkerLoad(
                                                    workerOneAddress,
                                                    new SystemLoadInfo(load, load));
                                            strategy.updateWorkerLoad(
                                                    workerTwoAddress,
                                                    new SystemLoadInfo(1.0 - load, 1.0 - load));
                                            tick++;
                                        }
                                    } catch (Throwable t) {
                                        failure.compareAndSet(null, t);
                                    }
                                }));
            }

            for (int r = 0; r < readerCount; r++) {
                final long jobId = 100L + r;
                futures.add(
                        executor.submit(
                                () -> {
                                    readyLatch.countDown();
                                    try {
                                        startLatch.await(10, TimeUnit.SECONDS);
                                        Map<Address, SlotAssignedProfile> assignedSlots =
                                                new ConcurrentHashMap<>();
                                        for (int i = 0;
                                                i < readerIterations && failure.get() == null;
                                                i++) {
                                            assertTrue(strategy.hasLoadInfo(workerOneAddress));
                                            assertTrue(strategy.hasLoadInfo(workerTwoAddress));
                                            double weight =
                                                    strategy.calculateWeight(
                                                            workerOne, assignedSlots);
                                            assertTrue(Double.isFinite(weight) && weight > 0.0);
                                            assertTrue(
                                                    strategy.selectWorker(workers, jobId)
                                                            .isPresent());
                                            if ((i & 7) == 7) {
                                                strategy.resetJobState(jobId);
                                            }
                                        }
                                    } catch (Throwable t) {
                                        failure.compareAndSet(null, t);
                                    } finally {
                                        activeReaders.decrementAndGet();
                                    }
                                }));
            }

            assertTrue(readyLatch.await(10, TimeUnit.SECONDS));
            startLatch.countDown();
            for (Future<?> future : futures) {
                future.get(30, TimeUnit.SECONDS);
            }
        } finally {
            executor.shutdownNow();
        }

        assertNull(failure.get(), () -> "Unexpected concurrent failure: " + failure.get());
    }

    @SuppressWarnings("deprecation")
    private int legacyAssignedSlots(SystemLoadStrategy strategy) {
        return strategy.getWorkerAssignedSlots().values().stream()
                .mapToInt(SlotAssignedProfile::getCurrentTaskAssignedSlotsNum)
                .sum();
    }

    private WorkerProfile worker(Address address) {
        WorkerProfile worker = mock(WorkerProfile.class);
        when(worker.getAddress()).thenReturn(address);
        when(worker.getAssignedSlots()).thenReturn(new SlotProfile[0]);
        when(worker.getUnassignedSlots()).thenReturn(new SlotProfile[SLOTS_PER_WORKER]);
        return worker;
    }

    private int recordedSlots(SlotRatioStrategy strategy, long jobId) {
        return strategy.recordedAssignedSlots(jobId, workerOneAddress)
                + strategy.recordedAssignedSlots(jobId, workerTwoAddress);
    }

    private Map<Address, EvictingQueue<SystemLoadInfo>> loadMap(
            double workerOneLoad, double workerTwoLoad) {
        Map<Address, EvictingQueue<SystemLoadInfo>> loadMap = new ConcurrentHashMap<>();
        loadMap.computeIfAbsent(workerOneAddress, key -> EvictingQueue.create(5))
                .add(new SystemLoadInfo(workerOneLoad, workerOneLoad));
        loadMap.computeIfAbsent(workerTwoAddress, key -> EvictingQueue.create(5))
                .add(new SystemLoadInfo(workerTwoLoad, workerTwoLoad));
        return loadMap;
    }
}
