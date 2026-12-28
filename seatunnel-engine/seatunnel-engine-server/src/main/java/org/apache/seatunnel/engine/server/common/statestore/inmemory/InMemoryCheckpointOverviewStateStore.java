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

import org.apache.seatunnel.api.annotation.Experimental;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointOverview;
import org.apache.seatunnel.engine.core.checkpoint.PipelineCheckpointOverview;
import org.apache.seatunnel.engine.server.common.statestore.checkpoint.CheckpointOverviewStateStore;

import java.util.ArrayList;
import java.util.function.Consumer;
import java.util.stream.Stream;

/**
 * Checkpoint overviews held in process memory.
 *
 * <p>The Hazelcast store keeps counters up to date through map listeners. Here the same numbers are
 * derived from the stored overviews when asked: the store is small (one entry per tracked job) and
 * these are monitoring queries, so a scan keeps the values exact without a second source of truth.
 */
@Experimental
public class InMemoryCheckpointOverviewStateStore
        extends InMemoryStateStore<Long, CheckpointOverview>
        implements CheckpointOverviewStateStore {

    @Override
    public void updateOverview(
            long jobId, int pipelineId, Consumer<PipelineCheckpointOverview> updater) {
        values.compute(
                jobId,
                (id, overview) -> {
                    CheckpointOverview snapshot =
                            overview == null ? new CheckpointOverview(jobId) : overview;
                    synchronized (snapshot) {
                        PipelineCheckpointOverview pipeline =
                                snapshot.getOrCreatePipeline(pipelineId);
                        updater.accept(pipeline);
                        snapshot.setUpdatedAt(System.currentTimeMillis());
                    }
                    return snapshot;
                });
    }

    @Override
    public long getOverviewJobCount() {
        return values.size();
    }

    @Override
    public long getInProgressCheckpointCount() {
        return pipelineStream().mapToLong(pipeline -> pipeline.getInProgress().size()).sum();
    }

    @Override
    public long getRetainedHistoryCount() {
        return pipelineStream().mapToLong(pipeline -> pipeline.getHistory().size()).sum();
    }

    private Stream<PipelineCheckpointOverview> pipelineStream() {
        return values.values().stream().flatMap(InMemoryCheckpointOverviewStateStore::pipelinesOf);
    }

    private static Stream<PipelineCheckpointOverview> pipelinesOf(CheckpointOverview overview) {
        synchronized (overview) {
            return new ArrayList<>(overview.getPipelines().values()).stream();
        }
    }
}
