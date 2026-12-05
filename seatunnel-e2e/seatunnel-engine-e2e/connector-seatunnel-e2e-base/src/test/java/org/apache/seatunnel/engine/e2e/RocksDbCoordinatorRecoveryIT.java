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

package org.apache.seatunnel.engine.e2e;

import org.apache.seatunnel.api.common.metrics.JobMetrics;
import org.apache.seatunnel.api.common.metrics.Measurement;
import org.apache.seatunnel.engine.cluster.MemberEndpoint;
import org.apache.seatunnel.engine.cluster.ZetaClusterBackend;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.job.Edge;
import org.apache.seatunnel.engine.core.job.ExecutionAddress;
import org.apache.seatunnel.engine.core.job.JobGraphSnapshot;
import org.apache.seatunnel.engine.core.job.PipelineStatus;
import org.apache.seatunnel.engine.server.EngineMember;
import org.apache.seatunnel.engine.server.MemberBindings;
import org.apache.seatunnel.engine.server.common.statestore.EngineStateStores;
import org.apache.seatunnel.engine.server.common.statestore.IndependentMemberStateStores;
import org.apache.seatunnel.engine.server.common.statestore.counter.CounterStateStore;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.master.JobHistory;
import org.apache.seatunnel.engine.store.JobRegistration;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** Opens the persisted coordinator records through the runtime's independent backend bindings. */
class RocksDbCoordinatorRecoveryIT {

    @Test
    void successorRestoresTheRegisteredDeploymentAndEngineHistory(@TempDir Path directory) {
        EngineConfig config = new EngineConfig();
        config.setStoreBackend("rocksdb");
        config.setStoreOptions(Map.of("rocksdb.control-state-path", directory.toString()));
        MemberBindings bindings = mock(MemberBindings.class, CALLS_REAL_METHODS);
        JobHistory.Factory factory = bindings.jobHistoryFactory(mock(EngineMember.class));
        long job = 9007199254740997L;
        TaskGroupLocation group = new TaskGroupLocation(job, 1, 7L);
        byte[] payload = {4, 9, -1};
        JobMetrics metrics =
                JobMetrics.of(Map.of("rows", List.of(Measurement.of("rows", 15L, 300L, Map.of()))));
        ExecutionAddress master = new ExecutionAddress("master-a", 5801);
        JobGraphSnapshot graph =
                new JobGraphSnapshot(
                        job,
                        Map.of("labels", List.of("a", "b")),
                        Map.of(1, List.of(new Edge(1L, 2L))),
                        Map.of(),
                        master,
                        Set.of(master));

        try (EngineStateStores stores = open(config, "master-a");
                JobHistory history = history(factory, stores)) {
            stores.jobInfoStateStore().put(job, bindings.registerDeployment(100L, payload));
            JobHistory.JobState state =
                    history.createJobState(
                            job,
                            "job",
                            JobStatus.FINISHED,
                            100L,
                            200L,
                            300L,
                            Map.of(
                                    group.getPipelineLocation(),
                                    new JobHistory.PipelineStateSnapshot(
                                            PipelineStatus.FINISHED,
                                            Map.of(group, ExecutionState.FINISHED))),
                            null);
            history.storeFinishedJobState(state);
            history.storeFinishedPipelineMetrics(job, metrics);
            history.storeJobInfo(job, graph);
        }
        try (EngineStateStores stores = open(config, "master-b");
                JobHistory history = history(factory, stores)) {
            List<Map.Entry<Long, JobRegistration>> registrations =
                    stores.jobInfoStateStore().jobsForRecovery(Set.of());
            assertEquals(1, registrations.size());
            assertEquals(job, registrations.get(0).getKey());
            assertArrayEquals(payload, registrations.get(0).getValue().deploymentBytes());
            assertEquals(100L, registrations.get(0).getValue().getInitializationTimestamp());
            JobHistory.JobState recovered = history.getJobDetailState(job);
            assertEquals(JobStatus.FINISHED, recovered.getJobStatus());
            assertEquals(
                    ExecutionState.FINISHED,
                    recovered
                            .getPipelineStateMapperMap()
                            .get(group.getPipelineLocation())
                            .getExecutionStateMap()
                            .get(group));
            assertEquals(graph, history.getJobDAGInfo(job));
            assertEquals(metrics, history.getJobMetrics(job));
        }
    }

    private static JobHistory history(JobHistory.Factory factory, EngineStateStores stores) {
        return factory.create(
                stores.jobStateStore(),
                Map.of(),
                Map.of(),
                stores.finishedJobStateStore(),
                stores.finishedJobMetricsStore(),
                stores.finishedJobDAGInfoStore(),
                60);
    }

    @SuppressWarnings("unchecked")
    private static EngineStateStores open(EngineConfig config, String host) {
        ZetaClusterBackend membership = mock(ZetaClusterBackend.class);
        MemberEndpoint endpoint = new MemberEndpoint(host, 5801);
        when(membership.localEndpoint()).thenReturn(endpoint);
        when(membership.coordinatorEndpoint()).thenReturn(endpoint);
        when(membership.isLocalCoordinator()).thenReturn(true);
        return IndependentMemberStateStores.open(config, membership, mock(CounterStateStore.class));
    }
}
