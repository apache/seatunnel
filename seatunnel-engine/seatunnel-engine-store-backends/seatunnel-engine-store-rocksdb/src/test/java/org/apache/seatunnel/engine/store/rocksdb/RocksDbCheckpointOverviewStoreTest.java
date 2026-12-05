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

import org.apache.seatunnel.engine.core.checkpoint.CheckpointHistoryEntry;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointInfo;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointOverview;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointType;
import org.apache.seatunnel.engine.core.checkpoint.InProgressCheckpoint;
import org.apache.seatunnel.engine.store.CheckpointOverviewStoreProvider;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ServiceLoader;
import java.util.UUID;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RocksDbCheckpointOverviewStoreTest {
    @TempDir Path directory;

    @Test
    void discoversTheProviderFromTheBackendJar() {
        assertTrue(
                ServiceLoader.load(CheckpointOverviewStoreProvider.class).stream()
                        .map(ServiceLoader.Provider::get)
                        .anyMatch(provider -> "rocksdb".equals(provider.identifier())));
    }

    @Test
    void persistsTheBoundedHistoryOfEachPipeline() {
        long jobId = 7L;
        UUID term = UUID.randomUUID();
        try (RocksDbCheckpointOverviewStore store =
                RocksDbCheckpointOverviewStore.openForCoordinatorTerm(directory, term)) {
            for (int pipelineId : new int[] {1, 2}) {
                for (long id = 1; id <= 4; id++) {
                    CheckpointHistoryEntry entry =
                            CheckpointHistoryEntry.builder()
                                    .jobId(jobId)
                                    .pipelineId(pipelineId)
                                    .checkpointInfo(
                                            CheckpointInfo.builder().checkpointId(id).build())
                                    .build();
                    store.updateOverview(
                            jobId, pipelineId, pipeline -> pipeline.addHistory(entry, 2));
                }
            }
        }
        try (RocksDbCheckpointOverviewStore reopened =
                RocksDbCheckpointOverviewStore.openForCoordinatorTerm(directory, term)) {
            CheckpointOverview overview = reopened.get(jobId);
            assertEquals(2, overview.getPipelines().size());
            overview.getPipelines()
                    .forEach(
                            (id, pipeline) -> {
                                assertEquals(2, pipeline.getHistory().size());
                                assertEquals(
                                        4L,
                                        pipeline.getHistory()
                                                .getFirst()
                                                .getCheckpointInfo()
                                                .getCheckpointId());
                                assertEquals(
                                        3L,
                                        pipeline.getHistory()
                                                .getLast()
                                                .getCheckpointInfo()
                                                .getCheckpointId());
                                pipeline.getHistory()
                                        .forEach(
                                                entry ->
                                                        assertEquals(
                                                                id.intValue(),
                                                                entry.getPipelineId()));
                            });
        }
    }

    @Test
    void mergesConcurrentPipelineUpdatesAndReleasesThePreviousTerm() {
        UUID owner = UUID.randomUUID();
        RocksDbCheckpointOverviewStore first =
                RocksDbCheckpointOverviewStore.openForCoordinatorTerm(directory, owner);
        try (RocksDbCheckpointOverviewStore store = first) {
            IntStream.range(0, 20)
                    .parallel()
                    .forEach(
                            id ->
                                    store.updateOverview(
                                            7L,
                                            id % 2,
                                            pipeline ->
                                                    pipeline.getInProgress()
                                                            .add(
                                                                    new InProgressCheckpoint(
                                                                            id,
                                                                            CheckpointType
                                                                                    .CHECKPOINT_TYPE,
                                                                            1L,
                                                                            0,
                                                                            2))));
            assertThrows(
                    IllegalArgumentException.class,
                    () ->
                            store.updateOverview(
                                    7L,
                                    0,
                                    pipeline -> {
                                        pipeline.getInProgress().clear();
                                        throw new IllegalArgumentException("failed monitor update");
                                    }));
            assertEquals(1, store.size());
            assertEquals(1L, store.localStatistics().orElseThrow().getOwnedEntries());
            assertFalse(store.localStatistics().orElseThrow().getHeapCostBytes().isPresent());
            assertFalse(store.localStatistics().orElseThrow().getBackupEntries().isPresent());
            assertEquals(20, store.getInProgressCheckpointCount());
            assertEquals(10, store.get(7L).getPipelines().get(0).getInProgress().size());
            assertEquals(7L, store.putIfAbsent(7L, new CheckpointOverview(7L)).getJobId());
            store.put(8L, new CheckpointOverview(8L));
            store.remove(8L);
            assertFalse(store.containsKey(8L));
            assertEquals(1, store.getOverviewJobCount());
        }
        try (RocksDbCheckpointOverviewStore reopened =
                RocksDbCheckpointOverviewStore.openForCoordinatorTerm(directory, owner)) {
            assertEquals(20, reopened.getInProgressCheckpointCount());
            assertEquals(1, reopened.getOverviewJobCount());
            assertEquals(10, reopened.get(7L).getPipelines().get(1).getInProgress().size());
        }
        try (RocksDbCheckpointOverviewStore next =
                RocksDbCheckpointOverviewStore.openForCoordinatorTerm(
                        directory, UUID.randomUUID())) {
            assertTrue(next.isEmpty());
            assertFalse(next.containsKey(7L));
            assertThrows(
                    IllegalStateException.class, () -> first.put(7L, new CheckpointOverview(7L)));
        }
    }
}
