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

package org.apache.seatunnel.benchmark;

import org.apache.seatunnel.benchmark.ProcessSlotGrantBenchmark.Scenario;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ProcessSlotBenchmarkTest {
    @ParameterizedTest
    @EnumSource(Scenario.class)
    void slotBatchRestoresItsStartingInventory(Scenario scenario) throws Exception {
        ProcessSlotGrantBenchmark benchmark = new ProcessSlotGrantBenchmark();
        ProcessSlotGrantBenchmark.GrantBatch state = new ProcessSlotGrantBenchmark.GrantBatch();
        state.batchSize = 4;
        state.scenario = scenario;
        try {
            state.setUp();
            for (int round = 0; round < 2; round++) {
                SlotProfile[] slots = benchmark.requestSlotBatch(state);
                assertEquals(4, slots.length);
                for (SlotProfile slot : slots) {
                    assertEquals(scenario == Scenario.ROLLBACK, slot == null);
                }
                state.verifyAndReset();
            }
        } finally {
            state.tearDown();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void lastReleaseHonorsRetainedCallbacksAcrossBatches(boolean retained) throws Throwable {
        ProcessSlotReleaseBenchmark benchmark = new ProcessSlotReleaseBenchmark();
        ProcessSlotReleaseBenchmark.ReleaseBatch state =
                new ProcessSlotReleaseBenchmark.ReleaseBatch();
        state.batchSize = 4;
        state.retained = retained;
        try {
            state.setUp();
            for (int round = 0; round < 2; round++) {
                state.reserveSlots();
                benchmark.releaseSlotBatch(state);
                state.verifyRelease();
            }
        } finally {
            state.tearDown();
        }
    }

    @Test
    void profileRoundTripPreservesWorkerGrantsAndHeapDecisions() throws Exception {
        WorkerProfileBenchmark benchmark = new WorkerProfileBenchmark();
        WorkerProfileBenchmark.ProfileState state = new WorkerProfileBenchmark.ProfileState();
        state.slotCount = 8;
        state.activeJobs = 2;
        try {
            state.setUp();
            WorkerProfile original = benchmark.snapshot(state);
            WorkerProfile decoded = benchmark.deserialize(state);
            assertTrue(benchmark.serialize(state).totalSize() > 0);
            assertEquals(4, decoded.getAssignedSlots().length);
            assertEquals(4, decoded.getUnassignedSlots().length);
            assertArrayEquals(original.getAssignedSlots(), decoded.getAssignedSlots());
            assertTrue(decoded.accepts(1L, 128));
            assertTrue(decoded.accepts(2L, 128));
            assertFalse(decoded.accepts(2L, 64));
            assertFalse(decoded.accepts(3L));
        } finally {
            state.tearDown();
        }
    }

    @Test
    void failoverConfirmsTheSameGrantForEveryDeployedGroup() throws Throwable {
        PipelineSlotLookupBenchmark benchmark = new PipelineSlotLookupBenchmark();
        PipelineSlotLookupBenchmark.PipelineState state =
                new PipelineSlotLookupBenchmark.PipelineState();
        state.groupCount = 4;
        try {
            state.setUp();
            SlotProfile[] deployed = benchmark.deploymentSlots(state).clone();
            state.verify();
            assertEquals(4, deployed.length);
            assertArrayEquals(deployed, benchmark.failoverSlots(state));
            state.verify();
        } finally {
            state.tearDown();
        }
    }
}
