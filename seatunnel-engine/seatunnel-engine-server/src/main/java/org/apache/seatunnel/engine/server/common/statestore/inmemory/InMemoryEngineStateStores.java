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
import org.apache.seatunnel.engine.server.common.statestore.AuthoritativeStateStores;
import org.apache.seatunnel.engine.server.common.statestore.AuxiliaryStateStores;
import org.apache.seatunnel.engine.server.common.statestore.DefaultAuthoritativeStateStores;
import org.apache.seatunnel.engine.server.common.statestore.DefaultAuxiliaryStateStores;
import org.apache.seatunnel.engine.server.common.statestore.EngineStateStores;
import org.apache.seatunnel.engine.server.common.statestore.metrics.inmemory.InMemoryMetricsSnapshotStateStore;

/**
 * State stores of a node that runs without Hazelcast.
 *
 * <p>The quorum coordinator and its workers keep the same state contracts over process memory. The
 * store is created per node; it is not a shared mirror, which is why authoritative writes on the
 * quorum plane must still go through the Raft metadata repository when they have to survive a
 * coordinator restart.
 */
@Experimental
public class InMemoryEngineStateStores implements EngineStateStores {

    private final AuthoritativeStateStores authoritative;
    private final AuxiliaryStateStores auxiliary;

    public InMemoryEngineStateStores() {
        this.authoritative =
                new DefaultAuthoritativeStateStores(
                        new InMemoryCounterStateStore<>(),
                        new InMemoryCounterStateStore<>(),
                        new InMemoryCleanupStateStore<>(),
                        new InMemoryCleanupStateStore<>(),
                        new InMemoryJobStateStore(),
                        new InMemoryJobInfoStateStore(),
                        new InMemorySlotProfileStateStore());
        this.auxiliary =
                new DefaultAuxiliaryStateStores(
                        new InMemoryMetricsSnapshotStateStore(),
                        new InMemoryCheckpointOverviewStateStore(),
                        new InMemoryStateTimestampStateStore(),
                        new InMemoryFinishedJobStateStore(),
                        new InMemoryFinishedJobMetricsStore(),
                        new InMemoryFinishedJobDAGInfoStore(),
                        new InMemoryConnectorJarRefCountStore());
    }

    @Override
    public AuthoritativeStateStores authoritative() {
        return authoritative;
    }

    @Override
    public AuxiliaryStateStores auxiliary() {
        return auxiliary;
    }

    @Override
    public void close() {
        auxiliary.close();
    }
}
