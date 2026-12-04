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

package org.apache.seatunnel.engine.server.common.statestore.inmemory;

import org.apache.seatunnel.engine.core.job.JobInfo;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.Collections;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

class InMemoryStateStoresTest {

    @Test
    void aCounterIsOnlyCreatedByAnExplicitInitialization() {
        InMemoryCounterStateStore<String> store = new InMemoryCounterStateStore<>();

        Assertions.assertNull(store.incrementAndGet("checkpoint"));
        Assertions.assertNull(store.addAndGet("checkpoint", 5L));
        Assertions.assertNull(store.get("checkpoint"));

        Assertions.assertTrue(store.initializeIfAbsent("checkpoint", 10L));
        Assertions.assertFalse(store.initializeIfAbsent("checkpoint", 99L));
        Assertions.assertEquals(11L, store.incrementAndGet("checkpoint"));
        Assertions.assertEquals(16L, store.addAndGet("checkpoint", 5L));
        Assertions.assertEquals(16L, store.get("checkpoint"));

        store.set("checkpoint", 3L);
        Assertions.assertEquals(3L, store.get("checkpoint"));
        store.remove("checkpoint");
        Assertions.assertNull(store.get("checkpoint"));
    }

    @Test
    void jobStateComputesAtomicallyAndRemovesOnNull() {
        InMemoryJobStateStore store = new InMemoryJobStateStore();

        store.set("job-1", "RUNNING");
        Assertions.assertEquals(
                "RUNNING-2", store.compute("job-1", (key, current) -> current + "-2"));
        Assertions.assertEquals("RUNNING-2", store.get("job-1"));
        Assertions.assertEquals(Collections.singleton("job-1"), store.keys());

        Assertions.assertNull(store.compute("job-1", (key, current) -> null));
        Assertions.assertNull(store.get("job-1"));
        Assertions.assertTrue(store.isEmpty());
    }

    @Test
    void jobInfoIsRemovedOnlyWhenTheValueStillMatches() {
        InMemoryJobInfoStateStore store = new InMemoryJobInfoStateStore();
        JobInfo first = Mockito.mock(JobInfo.class);
        JobInfo second = Mockito.mock(JobInfo.class);
        store.put(7L, first);

        Assertions.assertFalse(store.remove(7L, second));
        Assertions.assertEquals(first, store.get(7L));

        Assertions.assertTrue(store.remove(7L, first));
        Assertions.assertNull(store.get(7L));
    }

    @Test
    void slotOwnershipIsIterableByPipeline() {
        InMemorySlotProfileStateStore store = new InMemorySlotProfileStateStore();
        PipelineLocation pipeline = new PipelineLocation(1L, 2);
        TaskGroupLocation taskGroup = new TaskGroupLocation(1L, 2, 3L);
        SlotProfile slot = Mockito.mock(SlotProfile.class);
        Map<TaskGroupLocation, SlotProfile> slots = Collections.singletonMap(taskGroup, slot);

        store.put(pipeline, slots);

        Assertions.assertEquals(slots, store.get(pipeline));
        Assertions.assertEquals(1, store.size());
        Assertions.assertEquals(1, store.values().size());
        Assertions.assertSame(slots, store.values().iterator().next());
    }

    @Test
    void cleanupUsesConditionalUpdatesAndAStripeLock() throws Exception {
        InMemoryCleanupStateStore<Long, String> store = new InMemoryCleanupStateStore<>();
        store.put(1L, "record");

        Assertions.assertFalse(store.remove(1L, "other"));
        Assertions.assertTrue(store.replace(1L, "record", "updated"));
        Assertions.assertEquals("updated", store.get(1L));
        Assertions.assertTrue(store.remove(1L, "updated"));
        Assertions.assertNull(store.get(1L));

        CountDownLatch acquired = new CountDownLatch(1);
        store.lock(2L);
        Thread contender =
                new Thread(
                        () -> {
                            store.lock(2L);
                            acquired.countDown();
                            store.unlock(2L);
                        });
        contender.start();
        try {
            Assertions.assertFalse(acquired.await(200, TimeUnit.MILLISECONDS));
        } finally {
            store.unlock(2L);
        }
        Assertions.assertTrue(acquired.await(5, TimeUnit.SECONDS));
        contender.join(5_000L);
    }

    @Test
    void timestampsExposeTheirKeys() {
        InMemoryStateTimestampStateStore store = new InMemoryStateTimestampStateStore();
        store.set("job-1", new Long[] {1L, 2L});
        store.set("pipeline-1", new Long[] {3L});

        Assertions.assertEquals(2, store.keys().size());
        Assertions.assertArrayEquals(new Long[] {1L, 2L}, store.get("job-1"));
    }
}
