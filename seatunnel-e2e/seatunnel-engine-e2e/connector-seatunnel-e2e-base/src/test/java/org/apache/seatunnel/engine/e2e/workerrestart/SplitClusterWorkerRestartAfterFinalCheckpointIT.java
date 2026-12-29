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

package org.apache.seatunnel.engine.e2e.workerrestart;

import org.apache.seatunnel.common.config.Common;
import org.apache.seatunnel.common.config.DeployMode;
import org.apache.seatunnel.common.utils.ExceptionUtils;
import org.apache.seatunnel.common.utils.FileUtils;
import org.apache.seatunnel.engine.client.SeaTunnelClient;
import org.apache.seatunnel.engine.client.job.ClientJobExecutionEnvironment;
import org.apache.seatunnel.engine.client.job.ClientJobProxy;
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.exception.SeaTunnelEngineException;
import org.apache.seatunnel.engine.common.job.JobResult;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.job.PipelineStatus;
import org.apache.seatunnel.engine.e2e.TestUtils;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointCoordinator;
import org.apache.seatunnel.engine.server.dag.physical.PhysicalVertex;
import org.apache.seatunnel.engine.server.dag.physical.SubPlan;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.master.JobMaster;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Configuration;
import org.apache.logging.log4j.core.config.LoggerConfig;
import org.apache.logging.log4j.core.config.Property;
import org.apache.logging.log4j.core.layout.PatternLayout;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.cluster.Address;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import lombok.extern.slf4j.Slf4j;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Lose the Worker after final notification while its Writer is still in close(). A job taken over
 * from an older Master has no handover record and must retain the null-safe restore path (#11563,
 * #11565). New jobs have proof of notification but lack a real terminal task report. Replaying them
 * could commit twice, and inferring FINISHED could hide a close failure.
 */
@Slf4j
public class SplitClusterWorkerRestartAfterFinalCheckpointIT {

    /** Name of the test resource template rendered into the actual job config file. */
    private static final String TEST_TEMPLATE_FILE_NAME =
            "cluster_batch_fake_to_close_hold_sink_template.conf";

    /** Placeholder key in the template that is substituted with the per-run hold key. */
    private static final String DYNAMIC_HOLD_KEY = "dynamic_hold_key";

    /** Placeholder key in the template that is substituted with the sink output directory. */
    private static final String DYNAMIC_OUTPUT_PATH = "dynamic_output_path";

    /** Placeholder key in the template that is substituted with the per-parallelism row count. */
    private static final String DYNAMIC_TEST_ROW_NUM_PER_PARALLELISM =
            "dynamic_test_row_num_per_parallelism";

    /** Placeholder key in the template that is substituted with the source/sink parallelism. */
    private static final String DYNAMIC_TEST_PARALLELISM = "dynamic_test_parallelism";

    /** Enough rows to make an accidental replay visible, small enough to finish in seconds. */
    private static final long TEST_ROW_NUMBER_PER_PARALLELISM = 2_000L;

    /**
     * A single chained source-and-sink task keeps the "exactly one task is still RUNNING after the
     * final checkpoint" precondition simple to verify and mirrors the parallelism of the issue.
     */
    private static final int TEST_PARALLELISM = 1;

    /** Upper bound to wait for the 2-master/2-worker cluster to fully form. */
    private static final long CLUSTER_FORMATION_TIMEOUT_SECONDS = 30L;

    /** Upper bound to wait for the submitted job to reach RUNNING. */
    private static final long JOB_RUNNING_TIMEOUT_SECONDS = 60L;

    /**
     * Upper bound to wait for the final-checkpoint-completed-but-writer-still-held window to open;
     * generous because the hold sink must first consume every row.
     */
    private static final long WINDOW_TIMEOUT_MINUTES = 3L;

    /** Upper bound for the Master to fail or restore the pipeline after Worker loss. */
    private static final long WORKER_LOSS_TIMEOUT_SECONDS = 60L;

    /** Upper bound to wait for the restored pipeline to reach a terminal job status. */
    private static final long JOB_COMPLETE_TIMEOUT_MINUTES = 5L;

    /** Fragment identifying a captured NullPointerException log event. */
    private static final String NPE_SIGNATURE = "NullPointerException";

    /**
     * Fragment identifying that a captured NullPointerException originated from {@code
     * CheckpointCoordinator#isNoErrorCompleted()}, i.e. the exact regression this test guards.
     */
    private static final String RESTORE_CHECK_SIGNATURE = "isNoErrorCompleted";

    @TempDir Path directory;

    private enum Scenario {
        LEGACY_TAKEOVER,
        THREAD,
        PROCESS
    }

    @Test
    public void testBatchJobRestoresAfterWorkerRestartWithMissingCoordinatorState()
            throws Exception {
        verifyWorkerLoss(Scenario.LEGACY_TAKEOVER);
    }

    @Test
    void confirmedCheckpointMustNotReplayOnWorkerLossInThreadMode() throws Exception {
        verifyWorkerLoss(Scenario.THREAD);
    }

    @Test
    void confirmedCheckpointMustNotReplayOnWorkerLossInProcessMode() throws Exception {
        verifyWorkerLoss(Scenario.PROCESS);
    }

    private void verifyWorkerLoss(Scenario scenario) throws Exception {
        boolean legacy = scenario == Scenario.LEGACY_TAKEOVER;
        boolean process = scenario == Scenario.PROCESS;
        String testCaseName = scenario.name();
        Path hold = directory.resolve("hold");
        Path closing = directory.resolve("closing");
        Path output = Files.createDirectory(directory.resolve("output"));
        Path config = directory.resolve("job.conf");
        String testClusterName = "SplitClusterWorkerRestartAfterFinalCheckpointIT_" + testCaseName;
        String holdKey = process ? hold.toUri().toString() : testCaseName + "_" + System.nanoTime();
        String firstRow = FinalCheckpointCloseHoldGate.firstRowKey(holdKey);
        // The blocked first write must fill the intermediate queue before the source can finish.
        long rows = legacy ? 10_000L : TEST_ROW_NUMBER_PER_PARALLELISM;
        long expectedRows = rows * TEST_PARALLELISM;

        HazelcastInstanceImpl masterNode1 = null;
        HazelcastInstanceImpl masterNode2 = null;
        HazelcastInstanceImpl workerNode1 = null;
        HazelcastInstanceImpl workerNode2 = null;
        HazelcastInstanceImpl replacementWorker = null;
        SeaTunnelClient engineClient = null;
        CapturedEngineLogs engineLogs = CapturedEngineLogs.attach(testCaseName);

        if (legacy) {
            FinalCheckpointCloseHoldGate.arm(firstRow);
        }
        try {
            if (process) {
                Files.createFile(hold);
            } else {
                FinalCheckpointCloseHoldGate.arm(holdKey);
            }
            masterNode1 =
                    SeaTunnelServerStarter.createMasterHazelcastInstance(
                            getSeaTunnelConfig(testClusterName));
            masterNode2 =
                    SeaTunnelServerStarter.createMasterHazelcastInstance(
                            getSeaTunnelConfig(testClusterName));
            workerNode1 = startWorker(testClusterName, process);
            workerNode2 = startWorker(testClusterName, process);
            awaitClusterSize(masterNode1, 4);

            Common.setDeployMode(DeployMode.CLIENT);
            TestUtils.createTestConfigFileFromTemplate(
                    TEST_TEMPLATE_FILE_NAME,
                    Map.of(
                            DYNAMIC_HOLD_KEY, holdKey,
                            DYNAMIC_OUTPUT_PATH, output.toUri().getPath(),
                            DYNAMIC_TEST_ROW_NUM_PER_PARALLELISM, Long.toString(rows),
                            DYNAMIC_TEST_PARALLELISM, Integer.toString(TEST_PARALLELISM)),
                    config.toString());
            JobConfig jobConfig = new JobConfig();
            jobConfig.setName(testCaseName);

            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(TestUtils.getClusterName(testClusterName));
            engineClient = new SeaTunnelClient(clientConfig);
            ClientJobExecutionEnvironment jobExecutionEnv =
                    engineClient.createExecutionContext(
                            config.toString(), jobConfig, getSeaTunnelConfig(testClusterName));
            ClientJobProxy clientJobProxy = jobExecutionEnv.execute();
            long jobId = clientJobProxy.getJobId();

            Awaitility.await()
                    .atMost(JOB_RUNNING_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            JobStatus.RUNNING, clientJobProxy.getJobStatus()));

            HazelcastInstanceImpl activeMaster = awaitActiveMaster(masterNode1, masterNode2);
            if (legacy) {
                HazelcastInstanceImpl standby =
                        activeMaster == masterNode1 ? masterNode2 : masterNode1;
                takeOverLegacyJob(activeMaster, standby, jobId, firstRow);
                activeMaster = standby;
            }
            JobMaster jobMaster = awaitRunningJobMaster(activeMaster, jobId);
            List<SubPlan> pipelines = jobMaster.getPhysicalPlan().getPipelineList();
            Assertions.assertEquals(1, pipelines.size(), "The test job must have one pipeline");
            SubPlan pipeline = pipelines.get(0);
            PhysicalVertex heldVertex =
                    awaitFinalCheckpoint(
                            activeMaster, jobMaster, pipeline, scenario, holdKey, closing);
            Assertions.assertEquals(
                    expectedRows, FileUtils.getFileLineNumberFromDir(output.toString()));
            Address heldAddress = heldVertex.getCurrentExecutionAddress();
            HazelcastInstanceImpl workerToKill = findWorker(heldAddress, workerNode1, workerNode2);

            CompletableFuture<JobResult> completeFuture =
                    CompletableFuture.supplyAsync(clientJobProxy::waitForJobCompleteV2);

            log.warn("Shutting down Worker {} with a sink writer parked in close()", heldAddress);
            workerToKill.shutdown();

            awaitWorkerLoss(heldVertex, pipeline, legacy, completeFuture);

            if (process) {
                long pid = Long.parseLong(Files.readString(closing));
                Assertions.assertNotEquals(ProcessHandle.current().pid(), pid);
                Awaitility.await()
                        .atMost(30, TimeUnit.SECONDS)
                        .until(() -> ProcessHandle.of(pid).map(p -> !p.isAlive()).orElse(true));
            } else {
                FinalCheckpointCloseHoldGate.release(holdKey);
            }

            replacementWorker = startWorker(testClusterName, process);
            awaitClusterSize(activeMaster, legacy ? 3 : 4);

            JobResult jobResult =
                    completeFuture.get(JOB_COMPLETE_TIMEOUT_MINUTES, TimeUnit.MINUTES);
            assertRecoveryResult(legacy, pipeline, jobResult);
            Assertions.assertEquals(
                    expectedRows,
                    FileUtils.getFileLineNumberFromDir(output.toString()),
                    "Worker loss must not change the output row count");
            Map<Object, Object> slots = activeMaster.getMap(Constant.IMAP_OWNED_SLOT_PROFILES);
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> !slots.containsKey(pipeline.getPipelineLocation()));

            List<String> restoreNpeEvents =
                    engineLogs.eventsContaining(NPE_SIGNATURE, RESTORE_CHECK_SIGNATURE);
            Assertions.assertTrue(
                    restoreNpeEvents.isEmpty(),
                    "The engine logged a NullPointerException from isNoErrorCompleted() during restore: "
                            + restoreNpeEvents);
            List<String> anyNpeEvents = engineLogs.eventsContaining(NPE_SIGNATURE);
            if (!anyNpeEvents.isEmpty()) {
                log.warn(
                        "Engine logged NullPointerException events during the test: {}",
                        anyNpeEvents);
            }
        } finally {
            FinalCheckpointCloseHoldGate.clear(firstRow);
            FinalCheckpointCloseHoldGate.clear(holdKey);
            engineLogs.detach();

            Files.deleteIfExists(hold);
            if (engineClient != null) {
                engineClient.close();
            }
            shutdownQuietly(masterNode1);
            shutdownQuietly(masterNode2);
            shutdownQuietly(workerNode1);
            shutdownQuietly(workerNode2);
            shutdownQuietly(replacementWorker);
        }
    }

    private static PhysicalVertex awaitFinalCheckpoint(
            HazelcastInstanceImpl activeMaster,
            JobMaster jobMaster,
            SubPlan pipeline,
            Scenario scenario,
            String holdKey,
            Path closing) {
        CheckpointCoordinator coordinator =
                jobMaster.getCheckpointManager().getCheckpointCoordinator(pipeline.getPipelineId());

        // The final checkpoint has completed, the writer is parked in
        // close(), and the held task is the only task of the pipeline that is still RUNNING.
        Awaitility.await()
                .atMost(WINDOW_TIMEOUT_MINUTES, TimeUnit.MINUTES)
                .pollInterval(500, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertTrue(
                                    coordinator.isCompleted(),
                                    "The final checkpoint has not been completed on the master yet");
                            if (scenario == Scenario.PROCESS) {
                                Assertions.assertTrue(
                                        Files.exists(closing), "Child writer not in close()");
                            } else {
                                Assertions.assertEquals(
                                        1, FinalCheckpointCloseHoldGate.holdingWriters(holdKey));
                            }
                            Assertions.assertEquals(
                                    1,
                                    runningVertices(pipeline).size(),
                                    "Exactly one task must still be RUNNING after the final checkpoint");
                        });
        PhysicalVertex heldVertex = runningVertices(pipeline).get(0);
        Assertions.assertTrue(
                pipeline.getPhysicalVertexList().contains(heldVertex),
                "The task still RUNNING after the final checkpoint must be the held sink task");
        Assertions.assertEquals(
                PipelineStatus.RUNNING,
                pipeline.getPipelineState(),
                "The held task must keep the pipeline in RUNNING");
        Object coordinatorStateEntry =
                activeMaster
                        .<Object, Object>getMap(Constant.IMAP_RUNNING_JOB_STATE)
                        .get(coordinator.getCheckpointStateImapKey());
        Object handover =
                activeMaster
                        .getMap(Constant.IMAP_RUNNING_JOB_STATE)
                        .get(coordinator.getHandoverKey());
        if (scenario == Scenario.LEGACY_TAKEOVER) {
            Assertions.assertNull(handover);
        } else {
            assertPhase(handover, "CONFIRMED");
        }
        Assertions.assertNull(coordinatorStateEntry);
        Assertions.assertFalse(coordinator.isNoErrorCompleted());
        Assertions.assertEquals(scenario != Scenario.LEGACY_TAKEOVER, coordinator.preventsRetry());
        Assertions.assertEquals(0, pipeline.getPipelineRestoreNum());
        // WARN on purpose: the module's test logging keeps the root logger at WARN.
        log.warn(
                "Window open for job {}: final checkpoint completed, coordinator state entry {} is {}, held task {} on {}",
                jobMaster.getJobId(),
                coordinator.getCheckpointStateImapKey(),
                coordinatorStateEntry,
                heldVertex.getTaskFullName(),
                heldVertex.getCurrentExecutionAddress());

        return heldVertex;
    }

    private static void awaitWorkerLoss(
            PhysicalVertex heldVertex,
            SubPlan pipeline,
            boolean legacy,
            CompletableFuture<JobResult> completeFuture) {
        // Keep the writer parked until the Master decides whether a retry is safe.
        Awaitility.await()
                .atMost(WORKER_LOSS_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertNotEquals(
                                    ExecutionState.RUNNING,
                                    heldVertex.getExecutionState(),
                                    "The master has not noticed the lost worker yet");
                            if (legacy) {
                                Assertions.assertTrue(pipeline.getPipelineRestoreNum() >= 1);
                            } else {
                                Assertions.assertTrue(completeFuture.isDone());
                            }
                        });
    }

    private static void assertRecoveryResult(
            boolean legacy, SubPlan pipeline, JobResult jobResult) {
        if (legacy) {
            Assertions.assertEquals(
                    JobStatus.FINISHED, jobResult.getStatus(), jobResult.getError());
            Assertions.assertNull(jobResult.getError());
            Assertions.assertTrue(pipeline.getPipelineRestoreNum() >= 1);
        } else {
            Assertions.assertEquals(JobStatus.FAILED, jobResult.getStatus(), jobResult.getError());
            Assertions.assertEquals(0, pipeline.getPipelineRestoreNum());
            Assertions.assertTrue(jobResult.getError().contains("offline"), jobResult.getError());
        }
    }

    private static HazelcastInstanceImpl startWorker(String name, boolean process) {
        SeaTunnelConfig config = getSeaTunnelConfig(name);
        if (process) {
            config.getEngineConfig().setJobProcessLimit(1);
        }
        return SeaTunnelServerStarter.createWorkerHazelcastInstance(config);
    }

    /**
     * Reproduce the pre-upgrade map while the source is still emitting, before any final barrier.
     */
    private static void takeOverLegacyJob(
            HazelcastInstanceImpl active,
            HazelcastInstanceImpl standby,
            long jobId,
            String firstRow) {
        Awaitility.await()
                .atMost(JOB_RUNNING_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .until(() -> FinalCheckpointCloseHoldGate.holdingWriters(firstRow) == 1);
        JobMaster master = awaitRunningJobMaster(active, jobId);
        SubPlan pipeline = master.getPhysicalPlan().getPipelineList().get(0);
        CheckpointCoordinator coordinator =
                master.getCheckpointManager().getCheckpointCoordinator(pipeline.getPipelineId());
        Assertions.assertFalse(coordinator.isCompleted());
        Map<Object, Object> state = active.getMap(Constant.IMAP_RUNNING_JOB_STATE);
        String key = coordinator.getHandoverKey();
        // The writer can run before the last start reply reaches the Master. Wait for its
        // conditional write before removing the key, or that reply could fail the old attempt.
        List<String> executions = pipeline.finalCheckpointExecutions();
        Assertions.assertFalse(executions.isEmpty());
        Object previous =
                Awaitility.await()
                        .atMost(JOB_RUNNING_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                        .until(
                                () -> state.get(key),
                                value ->
                                        value instanceof List
                                                && ((List<?>) value).containsAll(executions));
        assertPhase(previous, "OPEN");
        Assertions.assertTrue(
                state.remove(key, previous), "Final checkpoint raced with legacy fixture");
        active.shutdown();
        awaitActiveMaster(standby);
        awaitRunningJobMaster(standby, jobId);
        FinalCheckpointCloseHoldGate.release(firstRow);
    }

    private static void assertPhase(Object record, String phase) {
        Assertions.assertNotNull(record);
        // The running-job map encodes the phase after the owner and write IDs.
        Assertions.assertEquals(phase, ((List<?>) record).get(2));
    }

    private static SeaTunnelConfig getSeaTunnelConfig(String testClusterName) {
        SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        seaTunnelConfig
                .getHazelcastConfig()
                .setClusterName(TestUtils.getClusterName(testClusterName));
        seaTunnelConfig.getEngineConfig().getHttpConfig().setEnabled(false);
        return seaTunnelConfig;
    }

    private static void awaitClusterSize(HazelcastInstanceImpl node, int expectedMembers) {
        Awaitility.await()
                .atMost(CLUSTER_FORMATION_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expectedMembers, node.getCluster().getMembers().size()));
    }

    private static SeaTunnelServer getSeaTunnelServer(HazelcastInstanceImpl node) {
        return node.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
    }

    /**
     * Returns the master node whose coordinator service is active, i.e. the one running the job.
     */
    private static HazelcastInstanceImpl awaitActiveMaster(HazelcastInstanceImpl... masters) {
        return Awaitility.await()
                .atMost(CLUSTER_FORMATION_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .until(
                        () ->
                                Stream.of(masters)
                                        .filter(
                                                SplitClusterWorkerRestartAfterFinalCheckpointIT
                                                        ::isActiveMaster)
                                        .findFirst()
                                        .orElse(null),
                        Objects::nonNull);
    }

    private static boolean isActiveMaster(HazelcastInstanceImpl master) {
        try {
            return getSeaTunnelServer(master).getCoordinatorService().isCoordinatorActive();
        } catch (SeaTunnelEngineException notReady) {
            return false;
        }
    }

    /** Waits until the running job master of the job is visible on the active master. */
    private static JobMaster awaitRunningJobMaster(HazelcastInstanceImpl activeMaster, long jobId) {
        Awaitility.await()
                .atMost(JOB_RUNNING_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            JobMaster jobMaster =
                                    getSeaTunnelServer(activeMaster)
                                            .getCoordinatorService()
                                            .getJobMaster(jobId);
                            Assertions.assertNotNull(jobMaster, "JobMaster not registered yet");
                            Assertions.assertNotNull(
                                    jobMaster.getPhysicalPlan(), "Physical plan not created yet");
                            Assertions.assertNotNull(
                                    jobMaster.getCheckpointManager(),
                                    "Checkpoint manager not created yet");
                        });
        return getSeaTunnelServer(activeMaster).getCoordinatorService().getJobMaster(jobId);
    }

    private static List<PhysicalVertex> runningVertices(SubPlan pipeline) {
        return Stream.concat(
                        pipeline.getCoordinatorVertexList().stream(),
                        pipeline.getPhysicalVertexList().stream())
                .filter(vertex -> ExecutionState.RUNNING.equals(vertex.getExecutionState()))
                .collect(Collectors.toList());
    }

    private static HazelcastInstanceImpl findWorker(
            Address address, HazelcastInstanceImpl... workers) {
        return Stream.of(workers)
                .filter(worker -> worker.getCluster().getLocalMember().getAddress().equals(address))
                .findFirst()
                .orElseThrow(
                        () ->
                                new AssertionError(
                                        "No worker node owns the address of the held task: "
                                                + address));
    }

    private static void shutdownQuietly(HazelcastInstanceImpl node) {
        if (node != null) {
            node.shutdown();
        }
    }

    /**
     * Log4j2 appender attached to the engine server loggers for the duration of the test, so the
     * assertion can prove that the restore did not log the NullPointerException of
     * apache/seatunnel#11563 (the master logs it from {@code SubPlan#restorePipeline} as "Restore
     * pipeline ... error with exception" together with the stack trace).
     */
    private static final class CapturedEngineLogs extends AbstractAppender {

        /** Logger name every relevant engine-server class logs under, used as the attach point. */
        private static final String ENGINE_SERVER_LOGGER = "org.apache.seatunnel.engine.server";

        /** Formatted log lines captured while this appender is attached. */
        private final List<String> events = new CopyOnWriteArrayList<>();

        /** The logger config this appender was registered on, needed again to detach. */
        private LoggerConfig loggerConfig;

        /**
         * Whether {@link #attach(String)} had to create {@link #loggerConfig} itself, so {@link
         * #detach()} knows whether to remove it again instead of only unregistering the appender.
         */
        private boolean loggerConfigCreated;

        private CapturedEngineLogs(String name) {
            super(name, null, PatternLayout.createDefaultLayout(), true, Property.EMPTY_ARRAY);
        }

        static CapturedEngineLogs attach(String name) {
            LoggerContext context = (LoggerContext) LogManager.getContext(false);
            Configuration configuration = context.getConfiguration();
            CapturedEngineLogs appender = new CapturedEngineLogs("captured-engine-logs-" + name);
            appender.start();
            configuration.addAppender(appender);
            LoggerConfig existing = configuration.getLoggerConfig(ENGINE_SERVER_LOGGER);
            if (ENGINE_SERVER_LOGGER.equals(existing.getName())) {
                appender.loggerConfig = existing;
            } else {
                appender.loggerConfig = new LoggerConfig(ENGINE_SERVER_LOGGER, Level.WARN, true);
                configuration.addLogger(ENGINE_SERVER_LOGGER, appender.loggerConfig);
                appender.loggerConfigCreated = true;
            }
            appender.loggerConfig.addAppender(appender, Level.WARN, null);
            context.updateLoggers();
            return appender;
        }

        void detach() {
            LoggerContext context = (LoggerContext) LogManager.getContext(false);
            loggerConfig.removeAppender(getName());
            if (loggerConfigCreated) {
                context.getConfiguration().removeLogger(ENGINE_SERVER_LOGGER);
            }
            context.updateLoggers();
            stop();
        }

        @Override
        public void append(LogEvent event) {
            StringBuilder text =
                    new StringBuilder(event.getLoggerName())
                            .append(" - ")
                            .append(event.getMessage().getFormattedMessage());
            if (event.getThrown() != null) {
                text.append(System.lineSeparator())
                        .append(ExceptionUtils.getMessage(event.getThrown()));
            }
            events.add(text.toString());
        }

        /** Returns the captured events that contain every one of the given fragments. */
        List<String> eventsContaining(String... fragments) {
            return events.stream()
                    .filter(event -> Stream.of(fragments).allMatch(event::contains))
                    .collect(Collectors.toList());
        }
    }
}
