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
        benchmark.batchSize = 4;
        benchmark.scenario = scenario;
        try {
            benchmark.setUp();
            for (int round = 0; round < 2; round++) {
                SlotProfile[] slots = benchmark.requestSlotBatch();
                assertEquals(4, slots.length);
                for (SlotProfile slot : slots) {
                    assertEquals(scenario == Scenario.ROLLBACK, slot == null);
                }
                benchmark.verifyAndReset();
            }
        } finally {
            benchmark.tearDown();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void lastReleaseHonorsRetainedCallbacksAcrossBatches(boolean retained) throws Throwable {
        ProcessSlotReleaseBenchmark benchmark = new ProcessSlotReleaseBenchmark();
        benchmark.batchSize = 4;
        benchmark.retained = retained;
        try {
            benchmark.setUp();
            for (int round = 0; round < 2; round++) {
                benchmark.reserveSlots();
                benchmark.releaseSlotBatch();
                benchmark.verifyRelease();
            }
        } finally {
            benchmark.tearDown();
        }
    }

    @Test
    void profileRoundTripPreservesWorkerGrantsAndHeapDecisions() throws Exception {
        WorkerProfileBenchmark benchmark = new WorkerProfileBenchmark();
        benchmark.slotCount = 8;
        benchmark.activeJobs = 2;
        try {
            benchmark.setUp();
            WorkerProfile original = benchmark.snapshot();
            WorkerProfile decoded = benchmark.deserialize();
            assertTrue(benchmark.serialize().totalSize() > 0);
            assertEquals(4, decoded.getAssignedSlots().length);
            assertEquals(4, decoded.getUnassignedSlots().length);
            assertArrayEquals(original.getAssignedSlots(), decoded.getAssignedSlots());
            assertTrue(decoded.accepts(1L, 128));
            assertTrue(decoded.accepts(2L, 128));
            assertFalse(decoded.accepts(2L, 64));
            assertFalse(decoded.accepts(3L));
        } finally {
            benchmark.tearDown();
        }
    }

    @Test
    void failoverConfirmsTheSameGrantForEveryDeployedGroup() throws Throwable {
        PipelineSlotLookupBenchmark benchmark = new PipelineSlotLookupBenchmark();
        benchmark.groupCount = 4;
        try {
            benchmark.setUp();
            SlotProfile[] deployed = benchmark.deploymentSlots().clone();
            benchmark.verify();
            assertEquals(4, deployed.length);
            assertArrayEquals(deployed, benchmark.failoverSlots());
            benchmark.verify();
        } finally {
            benchmark.tearDown();
        }
    }
}
