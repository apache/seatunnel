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

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.hazelcast.cluster.Address;

import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.mockito.Mockito.mock;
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
    void systemLoadDeductsDefaultSlotUsageWhenWorkersHaveNoAssignments() {
        setSlots(workerOne, 0, 10);
        setSlots(workerTwo, 0, 10);
        SystemLoadStrategy strategy = new SystemLoadStrategy(loadMap(0.20, 0.25));

        assertSame(workerOne, strategy.selectWorker(workers, JOB_ONE).orElseThrow());
        // Worker one's weight drops from 0.86 to 0.76, below worker two's 0.825.
        assertSame(workerTwo, strategy.selectWorker(workers, JOB_ONE).orElseThrow());
    }

    @Test
    void systemLoadDeductsDefaultSlotUsageWhenFirstReportsArriveBetweenSelections() {
        // The first slot still costs 0.1, so worker one scores 0.760 instead of 0.830.
        assertSame(workerTwo, selectAfterFirstLoadReports(0));
    }

    @Test
    void systemLoadEstimatesOccupiedSlotsWhenFirstReportsArriveBetweenSelections() {
        // A costs 0.20 / 5 per slot. Its weight drops to 0.652, below B's 0.675.
        assertSame(workerTwo, selectAfterFirstLoadReports(5));
    }

    @Test
    @SuppressWarnings("deprecation")
    void systemLoadChargesAllEarlierSelectionsAgainstTheOriginalSlotCount() {
        setSlots(workerOne, 5, 5);
        SystemLoadStrategy strategy = new SystemLoadStrategy();
        Map<Address, SlotAssignedProfile> assignments = new HashMap<>();
        strategy.setWorkerAssignedSlots(assignments);
        assertSame(workerOne, strategy.selectWorker(workers).orElseThrow());
        assertSame(workerOne, strategy.selectWorker(workers).orElseThrow());

        setSlots(workerOne, 7, 3);
        strategy.updateWorkerLoad(workerOneAddress, new SystemLoadInfo(0.20, 0.20));
        // Both slots cost 0.04, even if the worker now reports seven occupied slots.
        assertEquals(0.594, strategy.calculateWeight(workerOne, assignments), 1e-9);
        assertEquals(2, legacyAssignedSlots(strategy));
    }

    @Test
    @SuppressWarnings("deprecation")
    void systemLoadRetainsTheFirstEstimateAfterTheSampleLeavesTheWindow() {
        setSlots(workerOne, 5, 5);
        SystemLoadStrategy strategy = new SystemLoadStrategy();
        Map<Address, SlotAssignedProfile> assignments = new HashMap<>();
        strategy.setWorkerAssignedSlots(assignments);
        assertSame(workerOne, strategy.selectWorker(workers).orElseThrow());
        strategy.updateWorkerLoad(workerOneAddress, new SystemLoadInfo(0.20, 0.20));
        for (int i = 0; i < 5; i++) {
            strategy.updateWorkerLoad(workerOneAddress, new SystemLoadInfo(0.50, 0.50));
        }
        assertSame(workerOne, strategy.selectWorker(workers).orElseThrow());
        assertEquals(0.04, assignments.get(workerOneAddress).getSingleSlotUseResource());
    }

    @Test
    void systemLoadEstimatesSlotUsageEvenWhenOnlyOneWorkerIsEligible() {
        setSlots(workerOne, 5, 5);
        setSlots(workerTwo, 5, 5);
        SystemLoadStrategy strategy = new SystemLoadStrategy(loadMap(0.20, 0.30));

        assertSame(
                workerOne,
                strategy.selectWorker(Collections.singletonList(workerOne), JOB_ONE).orElseThrow());
        // With 0.20 / 5 = 0.04 per slot, worker one wins twice. A fixed 0.1 or 0.0 would
        // switch to worker two too early or too late, respectively.
        assertSame(workerOne, strategy.selectWorker(workers, JOB_ONE).orElseThrow());
        assertSame(workerTwo, strategy.selectWorker(workers, JOB_ONE).orElseThrow());
    }

    @Test
    void systemLoadResettingOneJobKeepsAnotherJobsCounters() {
        SystemLoadStrategy strategy = new SystemLoadStrategy(loadMap(0.2, 0.45));

        assertSame(workerOne, strategy.selectWorker(workers, JOB_TWO).orElseThrow());
        assertSame(workerOne, strategy.selectWorker(workers, JOB_TWO).orElseThrow());
        assertSame(workerOne, strategy.selectWorker(workers, JOB_ONE).orElseThrow());

        strategy.resetJobState(JOB_ONE);
        assertSame(workerTwo, strategy.selectWorker(workers, JOB_TWO).orElseThrow());

        strategy.resetJobState(JOB_TWO);
        assertSame(workerOne, strategy.selectWorker(workers, JOB_TWO).orElseThrow());
    }

    @Test
    @SuppressWarnings("deprecation")
    void systemLoadRecordsOnlyTheSelectedWorker() {
        SystemLoadStrategy strategy = new SystemLoadStrategy(loadMap(0.20, 0.25));
        Map<Address, SlotAssignedProfile> assignments = new HashMap<>();
        strategy.setWorkerAssignedSlots(assignments);

        assertSame(workerOne, strategy.selectWorker(workers).orElseThrow());
        assertEquals(1, assignments.size());
        assertEquals(0.1, assignments.get(workerOneAddress).getSingleSlotUseResource());
    }

    @Test
    void systemLoadKeepsZeroWeightWithoutSamples() {
        SystemLoadStrategy strategy = new SystemLoadStrategy();
        assertEquals(0.0, strategy.calculateWeight(workerOne, Collections.emptyMap()));
        assertSame(workerOne, strategy.selectWorker(workers, JOB_ONE).orElseThrow());
    }

    @Test
    void systemLoadPrefersSampledWorkerEvenWhenItsAdjustedWeightIsNegative() {
        setSlots(workerTwo, 1, 9);
        SystemLoadStrategy strategy = new SystemLoadStrategy();
        strategy.updateWorkerLoad(workerTwoAddress, new SystemLoadInfo(0.9, 0.9));

        assertSame(workerTwo, strategy.selectWorker(workers, JOB_ONE).orElseThrow());
        // Worker two now scores -0.32. Worker one still has no load samples.
        assertSame(workerTwo, strategy.selectWorker(workers, JOB_ONE).orElseThrow());
    }

    @SuppressWarnings("deprecation")
    private int legacyAssignedSlots(SystemLoadStrategy strategy) {
        return strategy.getWorkerAssignedSlots().values().stream()
                .mapToInt(SlotAssignedProfile::getCurrentTaskAssignedSlotsNum)
                .sum();
    }

    private WorkerProfile selectAfterFirstLoadReports(int assignedSlots) {
        setSlots(workerOne, assignedSlots, 10 - assignedSlots);
        setSlots(workerTwo, assignedSlots, 10 - assignedSlots);
        SystemLoadStrategy strategy = new SystemLoadStrategy();

        assertSame(workerOne, strategy.selectWorker(workers, JOB_ONE).orElseThrow());
        strategy.updateWorkerLoad(workerOneAddress, new SystemLoadInfo(0.20, 0.20));
        strategy.updateWorkerLoad(workerTwoAddress, new SystemLoadInfo(0.25, 0.25));
        return strategy.selectWorker(workers, JOB_ONE).orElseThrow();
    }

    private WorkerProfile worker(Address address) {
        WorkerProfile worker = mock(WorkerProfile.class);
        when(worker.getAddress()).thenReturn(address);
        setSlots(worker, 0, SLOTS_PER_WORKER);
        return worker;
    }

    private void setSlots(WorkerProfile worker, int assigned, int unassigned) {
        when(worker.getAssignedSlots()).thenReturn(new SlotProfile[assigned]);
        when(worker.getUnassignedSlots()).thenReturn(new SlotProfile[unassigned]);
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
