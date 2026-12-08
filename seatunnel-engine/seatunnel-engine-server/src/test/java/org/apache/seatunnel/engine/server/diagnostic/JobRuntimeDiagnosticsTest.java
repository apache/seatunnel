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

package org.apache.seatunnel.engine.server.diagnostic;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.job.PipelineStatus;
import org.apache.seatunnel.engine.server.CoordinatorService;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.common.SeaTunnelEngineContext;
import org.apache.seatunnel.engine.server.common.statestore.EngineStateStores;
import org.apache.seatunnel.engine.server.common.statestore.timestamp.hazelcast.HazelcastStateTimestampStateStore;
import org.apache.seatunnel.engine.server.dag.physical.PhysicalPlan;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.dag.physical.SubPlan;
import org.apache.seatunnel.engine.server.master.JobMaster;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.hazelcast.map.IMap;
import com.hazelcast.spi.impl.NodeEngineImpl;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** Covers the read-only job diagnostics payload exposed by the job-info REST endpoint. */
public class JobRuntimeDiagnosticsTest {

    private static final long JOB_ID = 862858126931165185L;

    private SeaTunnelServer server;
    private CoordinatorService coordinatorService;
    private IMap<Object, Long[]> stateTimestampsMap;

    @BeforeEach
    void setUp() {
        server = mock(SeaTunnelServer.class);
        coordinatorService = mock(CoordinatorService.class);
        NodeEngineImpl nodeEngine = mock(NodeEngineImpl.class);
        stateTimestampsMap = mock(IMap.class);

        SeaTunnelEngineContext context = mock(SeaTunnelEngineContext.class);
        EngineStateStores stateStores = mock(EngineStateStores.class);
        when(server.getNodeEngine()).thenReturn(nodeEngine);
        when(server.getCoordinatorService()).thenReturn(coordinatorService);
        when(server.getEngineContext()).thenReturn(context);
        when(context.getStateStores()).thenReturn(stateStores);
        when(stateStores.stateTimestampStateStore())
                .thenReturn(new HazelcastStateTimestampStateStore(stateTimestampsMap));
    }

    private Long[] jobTimestamps() {
        Long[] timestamps = new Long[JobStatus.values().length];
        timestamps[JobStatus.CREATED.ordinal()] = 1000L;
        timestamps[JobStatus.SCHEDULED.ordinal()] = 2000L;
        timestamps[JobStatus.RUNNING.ordinal()] = 3000L;
        return timestamps;
    }

    @Test
    void testRestoreCausesAreExposedInOrder() {
        // restoreCount says a pipeline is restarting; this says why. Asserting the field here is
        // what makes removing it from JobRuntimeDiagnostics turn a test red.
        mockPipelines(
                mockSubPlan(
                        1,
                        PipelineStatus.RUNNING,
                        2,
                        100,
                        Arrays.asList(
                                "restore 1: java.net.ConnectException: Connection refused",
                                "restore 2: java.sql.SQLException: Access denied")));

        ObjectNode diagnostics = JobRuntimeDiagnostics.build(server, JOB_ID);
        ObjectNode pipeline = (ObjectNode) diagnostics.get(JobRuntimeDiagnostics.PIPELINES).get(0);
        ArrayNode causes = (ArrayNode) pipeline.get(JobRuntimeDiagnostics.RESTORE_CAUSES);

        Assertions.assertEquals(2, causes.size());
        // Oldest first: anything reading this as a sequence depends on that order.
        Assertions.assertEquals(
                "restore 1: java.net.ConnectException: Connection refused", causes.get(0).asText());
        Assertions.assertEquals(
                "restore 2: java.sql.SQLException: Access denied", causes.get(1).asText());
    }

    @Test
    void testRestoreCausesIsAnEmptyArrayWhenNothingHasRestarted() {
        // An empty array rather than a missing field or null, so a client can read it
        // unconditionally.
        mockPipelines(mockSubPlan(1, PipelineStatus.RUNNING, 0, 100));

        ObjectNode diagnostics = JobRuntimeDiagnostics.build(server, JOB_ID);
        ObjectNode pipeline = (ObjectNode) diagnostics.get(JobRuntimeDiagnostics.PIPELINES).get(0);

        Assertions.assertTrue(
                ((ArrayNode) pipeline.get(JobRuntimeDiagnostics.RESTORE_CAUSES)).isEmpty());
    }

    private SubPlan mockSubPlan(int pipelineId, PipelineStatus status, int restoreNum, int maxNum) {
        return mockSubPlan(pipelineId, status, restoreNum, maxNum, Collections.emptyList());
    }

    private SubPlan mockSubPlan(
            int pipelineId,
            PipelineStatus status,
            int restoreNum,
            int maxNum,
            List<String> restoreCauses) {
        SubPlan subPlan = mock(SubPlan.class);
        when(subPlan.getPipelineId()).thenReturn(pipelineId);
        when(subPlan.getPipelineState()).thenReturn(status);
        when(subPlan.getPipelineRestoreNum()).thenReturn(restoreNum);
        when(subPlan.getPipelineMaxRestoreNum()).thenReturn(maxNum);
        when(subPlan.getPipelineLocation()).thenReturn(new PipelineLocation(JOB_ID, pipelineId));
        when(subPlan.getRestoreCauses()).thenReturn(restoreCauses);
        return subPlan;
    }

    private void mockPipelines(SubPlan... subPlans) {
        JobMaster jobMaster = mock(JobMaster.class);
        PhysicalPlan physicalPlan = mock(PhysicalPlan.class);
        when(coordinatorService.getJobMaster(JOB_ID)).thenReturn(jobMaster);
        when(jobMaster.getPhysicalPlan()).thenReturn(physicalPlan);
        when(physicalPlan.getPipelineList()).thenReturn(Arrays.asList(subPlans));
    }

    @Test
    void testJobAndPipelineSignalsAreExposed() {
        when(stateTimestampsMap.get(JOB_ID)).thenReturn(jobTimestamps());
        Long[] pipelineTimestamps = new Long[PipelineStatus.values().length];
        pipelineTimestamps[PipelineStatus.RUNNING.ordinal()] = 3500L;
        when(stateTimestampsMap.get(new PipelineLocation(JOB_ID, 1)))
                .thenReturn(pipelineTimestamps);
        mockPipelines(
                mockSubPlan(1, PipelineStatus.RUNNING, 7, 100),
                mockSubPlan(2, PipelineStatus.RUNNING, 2, 100));

        ObjectNode diagnostics = JobRuntimeDiagnostics.build(server, JOB_ID);

        Assertions.assertEquals(
                String.valueOf(JOB_ID),
                diagnostics.path(JobRuntimeDiagnostics.JOB_ID).asText(null));
        ObjectNode jobStateTimestamps =
                (ObjectNode) diagnostics.get(JobRuntimeDiagnostics.STATE_TIMESTAMPS);
        Assertions.assertEquals(
                1000L, jobStateTimestamps.path(JobStatus.CREATED.name()).asLong(-1L));
        Assertions.assertEquals(
                3000L, jobStateTimestamps.path(JobStatus.RUNNING.name()).asLong(-1L));
        // states never entered must not be rendered at all
        Assertions.assertNull(jobStateTimestamps.get(JobStatus.FAILED.name()));

        ArrayNode pipelines = (ArrayNode) diagnostics.get(JobRuntimeDiagnostics.PIPELINES);
        Assertions.assertEquals(2, pipelines.size());
        ObjectNode firstPipeline = (ObjectNode) pipelines.get(0);
        Assertions.assertEquals(1, firstPipeline.path(JobRuntimeDiagnostics.PIPELINE_ID).asInt(-1));
        Assertions.assertEquals(
                PipelineStatus.RUNNING.name(),
                firstPipeline.path(JobRuntimeDiagnostics.PIPELINE_STATUS).asText(null));
        Assertions.assertEquals(
                7, firstPipeline.path(JobRuntimeDiagnostics.RESTORE_COUNT).asInt(-1));
        Assertions.assertEquals(
                100, firstPipeline.path(JobRuntimeDiagnostics.MAX_RESTORE_COUNT).asInt(-1));
        Assertions.assertEquals(
                3500L,
                firstPipeline
                        .path(JobRuntimeDiagnostics.STATE_TIMESTAMPS)
                        .path(PipelineStatus.RUNNING.name())
                        .asLong(-1L));
        // the second pipeline has no timestamps entry at all, which must not fail the payload
        Assertions.assertTrue(
                ((ObjectNode) pipelines.get(1).get(JobRuntimeDiagnostics.STATE_TIMESTAMPS))
                        .isEmpty());
        Assertions.assertEquals(
                9, diagnostics.path(JobRuntimeDiagnostics.TOTAL_PIPELINE_RESTORE_COUNT).asInt(-1));
    }

    @Test
    void testJobWithoutJobMasterStillReportsStateTimestamps() {
        when(stateTimestampsMap.get(JOB_ID)).thenReturn(jobTimestamps());
        when(coordinatorService.getJobMaster(JOB_ID)).thenReturn(null);

        ObjectNode diagnostics = JobRuntimeDiagnostics.build(server, JOB_ID);

        Assertions.assertEquals(
                2000L,
                diagnostics
                        .path(JobRuntimeDiagnostics.STATE_TIMESTAMPS)
                        .path(JobStatus.SCHEDULED.name())
                        .asLong(-1L));
        Assertions.assertTrue(
                ((ArrayNode) diagnostics.get(JobRuntimeDiagnostics.PIPELINES)).isEmpty());
        Assertions.assertEquals(
                0, diagnostics.path(JobRuntimeDiagnostics.TOTAL_PIPELINE_RESTORE_COUNT).asInt(-1));
    }

    @Test
    void testPipelineLookupFailureIsIsolated() {
        when(stateTimestampsMap.get(JOB_ID)).thenReturn(jobTimestamps());
        doThrow(new RuntimeException("not the master node"))
                .when(coordinatorService)
                .getJobMaster(JOB_ID);

        ObjectNode diagnostics = JobRuntimeDiagnostics.build(server, JOB_ID);

        Assertions.assertTrue(
                ((ArrayNode) diagnostics.get(JobRuntimeDiagnostics.PIPELINES)).isEmpty());
        Assertions.assertFalse(
                ((ObjectNode) diagnostics.get(JobRuntimeDiagnostics.STATE_TIMESTAMPS)).isEmpty());
    }

    @Test
    void testCleanedStateTimestampsRenderAsEmptyObject() {
        when(stateTimestampsMap.get(JOB_ID)).thenReturn(null);
        when(coordinatorService.getJobMaster(JOB_ID)).thenReturn(null);

        ObjectNode diagnostics = JobRuntimeDiagnostics.build(server, JOB_ID);

        Assertions.assertTrue(
                ((ObjectNode) diagnostics.get(JobRuntimeDiagnostics.STATE_TIMESTAMPS)).isEmpty());
    }

    @Test
    void testShorterTimestampsArrayIsToleratedForRollingUpgrade() {
        // an older member may have written an array shorter than the current enum
        when(stateTimestampsMap.get(JOB_ID)).thenReturn(new Long[] {1000L});
        mockPipelines(mockSubPlan(1, null, 0, 3));
        when(stateTimestampsMap.get(new PipelineLocation(JOB_ID, 1))).thenReturn(new Long[] {null});

        ObjectNode diagnostics = JobRuntimeDiagnostics.build(server, JOB_ID);

        Assertions.assertEquals(
                1000L,
                diagnostics
                        .path(JobRuntimeDiagnostics.STATE_TIMESTAMPS)
                        .path(JobStatus.values()[0].name())
                        .asLong(-1L));
        ObjectNode pipeline = (ObjectNode) diagnostics.get(JobRuntimeDiagnostics.PIPELINES).get(0);
        Assertions.assertTrue(pipeline.get(JobRuntimeDiagnostics.PIPELINE_STATUS).isNull());
        Assertions.assertTrue(
                ((ObjectNode) pipeline.get(JobRuntimeDiagnostics.STATE_TIMESTAMPS)).isEmpty());
    }
}
