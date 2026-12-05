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

import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.store.TaskMetricsStore;
import org.apache.seatunnel.engine.store.TaskMetricsStoreProvider;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.Serializable;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.UUID;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RocksDbTaskMetricsStoreTest {
    @TempDir Path directory;

    private TaskMetricsStore<Map.Entry<TaskGroupLocation, Long>, Serializable> open(UUID term) {
        return ServiceLoader.load(TaskMetricsStoreProvider.class).stream()
                .map(ServiceLoader.Provider::get)
                .filter(p -> p.identifier().equals("rocksdb"))
                .findFirst()
                .orElseThrow()
                .open(directory, term, Map.Entry::getKey, Map.Entry::getValue);
    }

    @Test
    void replacesOnlyReportedTasksAndRemovesOnlyTheSelectedPipeline() {
        UUID term = UUID.randomUUID();
        TaskGroupLocation group = new TaskGroupLocation(2L, 3, 4L);
        Map.Entry<TaskGroupLocation, Long> task = Map.entry(group, 1L);
        Map.Entry<TaskGroupLocation, Long> otherJob =
                Map.entry(new TaskGroupLocation(3L, 3, 4L), 1L);
        Map.Entry<TaskGroupLocation, Long> otherPipeline =
                Map.entry(new TaskGroupLocation(2L, 4, 4L), 1L);
        TaskMetricsStore<Map.Entry<TaskGroupLocation, Long>, Serializable> first = open(term);
        try (TaskMetricsStore<Map.Entry<TaskGroupLocation, Long>, Serializable> store = first) {
            assertEquals(0, store.activePartitionKeyCount());
            IntStream.range(0, 16)
                    .parallel()
                    .forEach(id -> store.put(Map.entry(group, (long) id), id));
            store.merge(Map.of(task, 42, otherJob, 5, otherPipeline, 6));
            store.merge(Map.of(task, 42));
            assertEquals(18, store.size());
            assertEquals(1, store.activePartitionKeyCount());
            assertEquals(42, store.get(task));
            Map<Map.Entry<TaskGroupLocation, Long>, Serializable> failed = new LinkedHashMap<>();
            failed.put(task, 99);
            failed.put(Map.entry(group, 16L), new BadSnapshot());
            assertThrows(RuntimeException.class, () -> store.merge(failed));
            assertEquals(42, store.get(task));
            assertEquals(18, store.localStatistics().orElseThrow().getOwnedEntries());
        }
        try (TaskMetricsStore<Map.Entry<TaskGroupLocation, Long>, Serializable> reopened =
                open(term)) {
            assertEquals(18, reopened.size());
            assertTrue(reopened.containsPipeline(group.getPipelineLocation()));
            reopened.removePipeline(group.getPipelineLocation());
            reopened.removePipeline(group.getPipelineLocation());
            assertEquals(2, reopened.size());
            assertFalse(reopened.containsPipeline(group.getPipelineLocation()));
            assertNull(reopened.get(task));
            assertEquals(5, reopened.get(otherJob));
            assertEquals(6, reopened.get(otherPipeline));
            reopened.remove(otherJob);
            reopened.remove(otherJob);
            assertEquals(1, reopened.size());
        }
        try (TaskMetricsStore<Map.Entry<TaskGroupLocation, Long>, Serializable> next =
                open(UUID.randomUUID())) {
            assertTrue(next.isEmpty());
            assertFalse(next.containsPipeline(new PipelineLocation(2L, 4)));
            assertThrows(IllegalStateException.class, () -> first.get(task));
        }
    }

    private static final class BadSnapshot implements Serializable {
        private static final long serialVersionUID = 1L;
        private final Object value = new Object();
    }
}
