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

package org.apache.seatunnel.engine.common.config.server;

import org.apache.seatunnel.engine.common.config.spec.WorkerSpecification;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DedicatedWorkerConfigTest {

    @Test
    void defaultPlanUsesClusterSpecification() {
        DedicatedWorkerConfig config = new DedicatedWorkerConfig();

        ResolvedWorkerPlan plan = config.resolve(12, null);

        assertEquals(12, plan.getRequiredSlots());
        assertEquals(6, plan.getWorkerCount());
        assertEquals(2048, plan.getWorkerSpecification().getMemoryMb());
        assertEquals(1, plan.getWorkerSpecification().getCpuCores());
        assertEquals(2, plan.getWorkerSpecification().getSlots());
    }

    @Test
    void jobSpecificationChangesWorkerCountWithinLimits() {
        DedicatedWorkerConfig config =
                new DedicatedWorkerConfig()
                        .toBuilder()
                        .maxCountPerJob(10)
                        .maxMemoryMbPerWorker(8192)
                        .build();
        WorkerSpecification override = new WorkerSpecification(4096, 2, 4);

        ResolvedWorkerPlan plan = config.resolve(12, override);

        assertEquals(3, plan.getWorkerCount());
        assertEquals(4096, plan.getWorkerSpecification().getMemoryMb());
        assertEquals(4, plan.getWorkerSpecification().getSlots());
    }

    @Test
    void rejectsPlanAboveWorkerCountLimitWithActionableMessage() {
        DedicatedWorkerConfig config =
                new DedicatedWorkerConfig().toBuilder().maxCountPerJob(5).build();

        IllegalArgumentException failure =
                assertThrows(IllegalArgumentException.class, () -> config.resolve(12, null));

        String message = failure.getMessage();
        assertTrue(message.contains("12 slots"));
        assertTrue(message.contains("6 dedicated workers"));
        assertTrue(message.contains("max-count-per-job 5"));
        assertTrue(message.contains("increase the slots per worker"));
    }

    @Test
    void rejectsWorkerAboveMemoryLimit() {
        DedicatedWorkerConfig config =
                new DedicatedWorkerConfig().toBuilder().maxMemoryMbPerWorker(2048).build();
        WorkerSpecification override = new WorkerSpecification(4096, 1, 2);

        IllegalArgumentException failure =
                assertThrows(IllegalArgumentException.class, () -> config.resolve(4, override));

        assertTrue(failure.getMessage().contains("max-memory-mb-per-worker 2048"));
    }

    @Test
    void rejectsInvalidDefaultValues() {
        assertThrows(
                IllegalArgumentException.class,
                () -> new DedicatedWorkerConfig().toBuilder().defaultMemoryMb(0).build());
        assertThrows(
                IllegalArgumentException.class,
                () -> new DedicatedWorkerConfig().toBuilder().defaultSlots(-1).build());
        assertThrows(
                IllegalArgumentException.class,
                () -> new DedicatedWorkerConfig().toBuilder().startupTimeoutMillis(0).build());
        assertThrows(
                IllegalArgumentException.class,
                () -> new DedicatedWorkerConfig().toBuilder().maxCountPerJob(0).build());
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new DedicatedWorkerConfig()
                                .toBuilder()
                                .maxConcurrentLaunchesPerHost(0)
                                .build());
    }

    @Test
    void replacementDefaultsAreUsable() {
        DedicatedWorkerConfig config = new DedicatedWorkerConfig();

        assertEquals(1000, config.getRestartBackoffMillis());
        assertEquals(30000, config.getRestartBackoffMaxMillis());
        assertEquals(3, config.getMaxConsecutiveStartupFailures());
    }

    @Test
    void rejectsInvalidReplacementSettings() {
        assertThrows(
                IllegalArgumentException.class,
                () -> new DedicatedWorkerConfig().toBuilder().restartBackoffMillis(0L).build());
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new DedicatedWorkerConfig()
                                .toBuilder()
                                .restartBackoffMillis(1000L)
                                .restartBackoffMaxMillis(500L)
                                .build());
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new DedicatedWorkerConfig()
                                .toBuilder()
                                .maxConsecutiveStartupFailures(0)
                                .build());
    }
}
