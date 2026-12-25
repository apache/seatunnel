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

package org.apache.seatunnel.engine.server.dag.physical;

import org.apache.seatunnel.api.common.JobContext;
import org.apache.seatunnel.api.options.EnvCommonOptions;
import org.apache.seatunnel.common.constants.JobMode;
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.utils.PassiveCompletableFuture;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.dag.logical.LogicalDag;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;
import org.apache.seatunnel.engine.core.job.PipelineExecutionState;
import org.apache.seatunnel.engine.core.job.PipelineStatus;
import org.apache.seatunnel.engine.server.AbstractSeaTunnelServerTest;
import org.apache.seatunnel.engine.server.TestUtils;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointCoordinatorState;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointCoordinatorStatus;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointManager;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskExecutionState;
import org.apache.seatunnel.engine.server.master.JobMaster;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junitpioneer.jupiter.SetEnvironmentVariable;
import org.mockito.Mockito;

import com.hazelcast.map.IMap;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.apache.seatunnel.engine.common.config.server.QueueType.BLOCKINGQUEUE;
import static org.apache.seatunnel.engine.core.classloader.DefaultClassLoaderService.SKIP_CHECK_JAR;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Pins the state machine around the retry backoff: a late task notification from the failed attempt
 * must not poison the reset vertex, and a stop/cancel during the backoff must still end the
 * pipeline instead of leaving it without a future completion.
 */
@SetEnvironmentVariable(key = SKIP_CHECK_JAR, value = "true")
class RetryBackoffRestoreStateTest
        extends AbstractSeaTunnelServerTest<RetryBackoffRestoreStateTest> {

    private static final int BACKOFF_SECONDS = 3;

    @Test
    void lateTerminalWithinBackoffMustNotPoisonTheResetVertex() throws Exception {
        Scenario scenario = newScenario();
        try {
            startRestore(scenario);
            SubPlan subPlan = scenario.subPlan;
            Assertions.assertEquals(1, subPlan.getPipelineRestoreNum());

            List<PhysicalVertex> all = allVertices(subPlan);
            Assertions.assertEquals(4, all.size());
            ExecutionState[] lateStates = {
                ExecutionState.FAILED,
                ExecutionState.CANCELED,
                ExecutionState.FINISHED,
                ExecutionState.FAILED
            };
            for (int i = 0; i < all.size(); i++) {
                PhysicalVertex vertex = all.get(i);
                vertex.updateStateByExecutionService(
                        new TaskExecutionState(
                                vertex.getTaskGroupLocation(), lateStates[i], "late from prev"));
                Assertions.assertEquals(
                        ExecutionState.CREATED,
                        vertex.getExecutionState(),
                        "a terminal notification from the failed attempt must not replace the reset"
                                + " state of its vertex");
            }

            Assertions.assertEquals(0, subPlan.getFinishedTaskNum().get());
            Assertions.assertEquals(0, subPlan.getFailedTaskNum().get());
            Assertions.assertEquals(0, subPlan.getCanceledTaskNum().get());
            Assertions.assertNull(subPlan.getErrorByPhysicalVertex().get());
            Assertions.assertEquals(PipelineStatus.CREATED, subPlan.getPipelineState());
            Assertions.assertEquals(1, subPlan.getPipelineRestoreNum());
        } finally {
            scenario.cleanup();
        }
    }

    @Test
    void stopPipelineWithCheckpointFallbackDuringBackoffEndsWithFailedState() throws Exception {
        Scenario scenario = newScenario();
        try {
            startRestore(scenario);
            CompletableFuture<PipelineExecutionState> future = scenario.subPlan.getPipelineFuture();

            scenario.subPlan.stopPipelineWithCheckpointFallback();

            Awaitility.await()
                    .atMost(5, TimeUnit.SECONDS)
                    .until(() -> scenario.subPlan.getPipelineState().isEndState());
            Assertions.assertEquals(PipelineStatus.FAILED, scenario.subPlan.getPipelineState());
            Assertions.assertEquals(
                    PipelineStatus.FAILED, future.get(5, TimeUnit.SECONDS).getPipelineStatus());
            Assertions.assertEquals(
                    1,
                    scenario.subPlan.getPipelineRestoreNum(),
                    "a stop during the backoff must not start another restore");
            scenario.restoreTask.get(5, TimeUnit.SECONDS);
        } finally {
            scenario.cleanup();
        }
    }

    @Test
    void unsolicitedCanceledDuringBackoffLeavesTheRevokedRestoreFailed() throws Exception {
        Scenario scenario = newScenario();
        try {
            startRestore(scenario);
            CompletableFuture<PipelineExecutionState> future = scenario.subPlan.getPipelineFuture();

            // What a force stop does first: the job will no longer restore any pipeline. A
            // force-stop CANCELED must not replace the failure the pipeline was restoring from.
            scenario.needRestore.set(false);
            scenario.subPlan.updatePipelineState(PipelineStatus.CANCELED);

            Assertions.assertEquals(
                    PipelineStatus.FAILED, future.get(5, TimeUnit.SECONDS).getPipelineStatus());
            Assertions.assertEquals(PipelineStatus.FAILED, scenario.subPlan.getPipelineState());
            scenario.restoreTask.get(5, TimeUnit.SECONDS);
        } finally {
            scenario.cleanup();
        }
    }

    @Test
    void completedCheckpointFinishStillWorksWhileAwaitingRedeploy() throws Exception {
        Scenario scenario = newScenario();
        try {
            PhysicalVertex vertex = scenario.subPlan.getPhysicalVertexList().get(0);
            vertex.startPhysicalVertex();
            vertex.updateTaskState(ExecutionState.CANCELED);

            vertex.resetForRestore();
            vertex.initStateFuture();
            vertex.updateStateByExecutionService(
                    new TaskExecutionState(vertex.getTaskGroupLocation(), ExecutionState.FAILED));
            Assertions.assertEquals(ExecutionState.CREATED, vertex.getExecutionState());

            vertex.finishFromCompletedCheckpoint();

            Assertions.assertEquals(ExecutionState.FINISHED, vertex.getExecutionState());
            Assertions.assertEquals(
                    ExecutionState.FINISHED,
                    scenario.runningJobState.get(vertex.getTaskGroupLocation()));
        } finally {
            scenario.cleanup();
        }
    }

    @Test
    void staleTerminalAfterDeploymentStartsIsRejectedByExecutionId() throws Exception {
        Scenario scenario = newScenario();
        try {
            PhysicalVertex vertex = scenario.subPlan.getPhysicalVertexList().get(0);
            vertex.startPhysicalVertex();
            vertex.updateTaskState(ExecutionState.CANCELED);
            vertex.resetForRestore();
            vertex.initStateFuture();
            vertex.stopPhysicalVertex();

            long currentExecutionId = 42L;
            vertex.setCurrentExecutionId(currentExecutionId);
            vertex.updateTaskState(ExecutionState.DEPLOYING);
            Assertions.assertEquals(ExecutionState.DEPLOYING, vertex.getExecutionState());

            vertex.updateStateByExecutionService(
                    new TaskExecutionState(
                            vertex.getTaskGroupLocation(),
                            ExecutionState.FAILED,
                            "late from previous attempt",
                            currentExecutionId - 1));

            Assertions.assertEquals(ExecutionState.DEPLOYING, vertex.getExecutionState());
            Assertions.assertEquals(0, scenario.subPlan.getFailedTaskNum().get());
            Assertions.assertNull(scenario.subPlan.getErrorByPhysicalVertex().get());

            vertex.updateStateByExecutionService(
                    new TaskExecutionState(
                            vertex.getTaskGroupLocation(),
                            ExecutionState.FAILED,
                            "failure from current attempt",
                            currentExecutionId));
            Assertions.assertEquals(ExecutionState.FAILED, vertex.getExecutionState());
        } finally {
            scenario.cleanup();
        }
    }

    private void startRestore(Scenario scenario) {
        prepareTerminal(scenario.subPlan);
        scenario.subPlan.updatePipelineState(PipelineStatus.FAILED);
        scenario.restoreTask = scenario.executor.submit(scenario.subPlan::startSubPlanStateProcess);
        Awaitility.await()
                .atMost(5, TimeUnit.SECONDS)
                .until(() -> scenario.subPlan.getRestoreBackoffEntryNanos() > 0);
    }

    private static void prepareTerminal(SubPlan subPlan) {
        for (PhysicalVertex vertex : allVertices(subPlan)) {
            vertex.startPhysicalVertex();
            vertex.updateTaskState(ExecutionState.CANCELED);
        }
    }

    private static List<PhysicalVertex> allVertices(SubPlan subPlan) {
        List<PhysicalVertex> all = new ArrayList<>(subPlan.getPhysicalVertexList());
        all.addAll(subPlan.getCoordinatorVertexList());
        return all;
    }

    private Scenario newScenario() throws Exception {
        long jobId = instance.getFlakeIdGenerator(Constant.SEATUNNEL_ID_GENERATOR_NAME).newId();
        JobContext jobContext = new JobContext(jobId);
        jobContext.setJobMode(JobMode.BATCH);
        JobConfig config = new JobConfig();
        config.setName("retry-backoff-state-test");
        config.setJobContext(jobContext);
        config.getEnvOptions()
                .put(
                        EnvCommonOptions.JOB_RETRY_INTERVAL_SECONDS.key(),
                        String.valueOf(BACKOFF_SECONDS));
        LogicalDag logicalDag = TestUtils.getTestLogicalDag(jobContext, config);

        JobImmutableInformation info =
                new JobImmutableInformation(
                        jobId,
                        "retry-backoff-state-test",
                        nodeEngine.getSerializationService(),
                        logicalDag,
                        Collections.emptyList(),
                        Collections.emptyList());

        IMap<Object, Object> runningJobState =
                nodeEngine.getHazelcastInstance().getMap("retryBackoffRunningState-" + jobId);
        IMap<Object, Long[]> runningJobStateTimestamps =
                nodeEngine.getHazelcastInstance().getMap("retryBackoffRunningStateTs-" + jobId);
        ExecutorService executor = Executors.newCachedThreadPool();

        PhysicalPlan plan =
                PlanUtils.fromLogicalDAG(
                                logicalDag,
                                nodeEngine,
                                info,
                                System.currentTimeMillis(),
                                executor,
                                server.getClassLoaderService(),
                                instance.getFlakeIdGenerator(Constant.SEATUNNEL_ID_GENERATOR_NAME),
                                runningJobState,
                                runningJobStateTimestamps,
                                BLOCKINGQUEUE,
                                new EngineConfig())
                        .f0();
        SubPlan subPlan = plan.getPipelineList().get(0);

        Scenario scenario = new Scenario(subPlan, runningJobState, executor);
        JobMaster jobMaster = mock(JobMaster.class);
        CheckpointManager checkpointManager = mock(CheckpointManager.class);
        when(jobMaster.getCheckpointManager()).thenReturn(checkpointManager);
        when(jobMaster.getPhysicalPlan()).thenReturn(plan);
        when(jobMaster.getExecutorService()).thenReturn(executor);
        when(jobMaster.isNeedRestore()).thenAnswer(inv -> scenario.needRestore.get());
        Mockito.doAnswer(
                        inv -> {
                            scenario.needRestore.set(false);
                            return null;
                        })
                .when(jobMaster)
                .neverNeedRestore();

        PassiveCompletableFuture<CheckpointCoordinatorState> cancelResult =
                new PassiveCompletableFuture<>(
                        CompletableFuture.completedFuture(
                                new CheckpointCoordinatorState(
                                        CheckpointCoordinatorStatus.FINISHED, null)));
        when(checkpointManager.cancelCheckpoint(anyInt())).thenReturn(cancelResult);
        when(checkpointManager.listenPipeline(anyInt(), Mockito.any(PipelineStatus.class)))
                .thenReturn(CompletableFuture.completedFuture(null));
        when(checkpointManager.isCompletedPipeline(anyInt())).thenReturn(false);

        plan.setJobMaster(jobMaster);
        subPlan.setJobMaster(jobMaster);
        return scenario;
    }

    private static final class Scenario {
        private final SubPlan subPlan;
        private final IMap<Object, Object> runningJobState;
        private final ExecutorService executor;
        private final AtomicBoolean needRestore = new AtomicBoolean(true);
        private Future<?> restoreTask;

        private Scenario(
                SubPlan subPlan, IMap<Object, Object> runningJobState, ExecutorService executor) {
            this.subPlan = subPlan;
            this.runningJobState = runningJobState;
            this.executor = executor;
        }

        private void cleanup() {
            try {
                subPlan.stopSubPlanStateProcess();
                if (restoreTask != null) {
                    restoreTask.cancel(true);
                }
            } finally {
                executor.shutdownNow();
            }
        }
    }
}
