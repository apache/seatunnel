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

package org.apache.seatunnel.engine.server.common.statestore.metrics.inmemory;

import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

class InMemoryMetricsSnapshotStateStoreTest {

    @Test
    void mergesABatchAndKeepsTheLatestSnapshotPerTask() {
        InMemoryMetricsSnapshotStateStore store = new InMemoryMetricsSnapshotStateStore();
        TaskLocation first = taskLocation(1L, 1, 1L);
        TaskLocation second = taskLocation(1L, 1, 2L);
        SeaTunnelMetricsContext firstMetrics = new SeaTunnelMetricsContext();
        SeaTunnelMetricsContext secondMetrics = new SeaTunnelMetricsContext();
        Map<TaskLocation, SeaTunnelMetricsContext> batch = new HashMap<>();
        batch.put(first, firstMetrics);
        batch.put(second, secondMetrics);

        store.merge(batch);

        Assertions.assertEquals(2, store.size());
        Assertions.assertSame(firstMetrics, store.get(first));
        Assertions.assertSame(secondMetrics, store.get(second));

        SeaTunnelMetricsContext replacement = new SeaTunnelMetricsContext();
        store.merge(Map.of(first, replacement));

        Assertions.assertEquals(2, store.size());
        Assertions.assertSame(replacement, store.get(first));
    }

    @Test
    void removesOnlyTheSnapshotsOfOnePipeline() {
        InMemoryMetricsSnapshotStateStore store = new InMemoryMetricsSnapshotStateStore();
        TaskLocation pipelineOne = taskLocation(3L, 1, 1L);
        TaskLocation pipelineTwo = taskLocation(3L, 2, 1L);
        store.merge(Map.of(pipelineOne, new SeaTunnelMetricsContext()));
        store.merge(Map.of(pipelineTwo, new SeaTunnelMetricsContext()));

        Assertions.assertTrue(store.containsPipeline(new PipelineLocation(3L, 1)));
        Assertions.assertTrue(store.containsPipeline(new PipelineLocation(3L, 2)));

        store.removePipeline(new PipelineLocation(3L, 1));

        Assertions.assertFalse(store.containsPipeline(new PipelineLocation(3L, 1)));
        Assertions.assertTrue(store.containsPipeline(new PipelineLocation(3L, 2)));
        Assertions.assertNull(store.get(pipelineOne));
        Assertions.assertEquals(1, store.size());
    }

    @Test
    void reportsLogicalTaskCountAndOneBackendBucket() {
        InMemoryMetricsSnapshotStateStore store = new InMemoryMetricsSnapshotStateStore();
        Assertions.assertTrue(store.isEmpty());
        Assertions.assertEquals(0, store.activePartitionKeyCount());

        store.merge(Map.of(taskLocation(4L, 1, 1L), new SeaTunnelMetricsContext()));

        Assertions.assertFalse(store.isEmpty());
        Assertions.assertEquals(1, store.size());
        Assertions.assertEquals(1, store.activePartitionKeyCount());
    }

    @Test
    void aConditionalInsertIsRejectedLikeTheHazelcastStore() {
        InMemoryMetricsSnapshotStateStore store = new InMemoryMetricsSnapshotStateStore();

        Assertions.assertThrows(
                UnsupportedOperationException.class,
                () -> store.putIfAbsent(taskLocation(5L, 1, 1L), new SeaTunnelMetricsContext()));
    }

    private static TaskLocation taskLocation(long jobId, int pipelineId, long taskGroupId) {
        return new TaskLocation(new TaskGroupLocation(jobId, pipelineId, taskGroupId), 1L, 0);
    }
}
