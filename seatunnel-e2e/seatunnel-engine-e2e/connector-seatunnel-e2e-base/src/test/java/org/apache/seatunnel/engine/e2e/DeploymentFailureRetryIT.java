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

import org.apache.seatunnel.common.config.Common;
import org.apache.seatunnel.common.config.DeployMode;
import org.apache.seatunnel.engine.client.SeaTunnelClient;
import org.apache.seatunnel.engine.client.job.ClientJobProxy;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.server.ScheduleStrategy;
import org.apache.seatunnel.engine.common.job.JobResult;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.e2e.deploymentretry.DeploymentFailureProbe;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManager;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import lombok.extern.slf4j.Slf4j;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * End-to-end coverage for the pipeline restore budget when the sink of a pipeline cannot even be
 * constructed.
 *
 * <p><b>Why this is a boundary with real regression risk.</b> {@code SinkWriter} creation happens
 * inside {@code SinkFlowLifeCycle#restoreState}, which the master calls for the initial deployment
 * (with an empty state) and again after every pipeline restore. A throw here is a deployment-time
 * failure: the task group never reaches {@code RUNNING}, so no data was processed and no checkpoint
 * can prove progress. The engine must treat it exactly like any other recoverable pipeline failure
 * and spend one {@code job.retry.times} attempt per redeployment. Two easy regressions are
 * invisible to every functional E2E test: a deployment failure that is classified as terminal fails
 * the job on the first attempt even though the budget is unused, and a failure that is retried
 * without releasing the pipeline's fixed slots leaks capacity on every attempt until the pool is
 * empty.
 *
 * <p>The test drives the two sides of the same contract with a sink whose writer creation fails for
 * a configured number of leading attempts:
 *
 * <ul>
 *   <li>with {@code job.retry.times=3} and two injected failures the job must survive both
 *       redeployments, consume exactly three deployment attempts (the initial one plus two
 *       restores), open exactly one writer, keep the job-level status {@code RUNNING} instead of
 *       {@code CANCELING}/{@code FAILED}, never own more than the pipeline's two fixed slots, and
 *       then cancel cleanly with the whole pool released;
 *   <li>with {@code job.retry.times=2} and a failure budget larger than the retry budget the job
 *       must stop after exactly three attempts, resolve the client completion future as {@code
 *       FAILED} with the deployment error, end the job as {@code FAILED}, and release every fixed
 *       slot instead of retrying forever.
 * </ul>
 *
 * <p><b>Why the existing coverage does not reach it.</b> {@code
 * JobClientJobProxyIT#testJobRetryTimes} only checks restore log lines for a source that throws
 * while emitting rows, i.e. after a task group deployed successfully. {@code
 * ClusterFaultToleranceTwoPipelineIT}, {@code SaturatedSlotPoolRestoreIT} and the sibling-restore
 * tests inject failures after the pipeline is already running. {@code SeaTunnelSlotIT} covers a
 * submission that never gets enough slots, and the cancel-during-deployment guard stops a
 * deployment that is parked in writer creation. None of them fails the writer creation itself and
 * then observes how the retry budget and the fixed-slot pool behave across the redeployments.
 *
 * <p>The fixture sink is only a deterministic failure injector: every assertion is about the
 * engine's deployment, retry accounting, job lifecycle and slot accounting, never about connector
 * or transform semantics.
 */
@Slf4j
public class DeploymentFailureRetryIT {

    private static final String TEMPLATE_CONF =
            "deployment-retry/stream_fake_to_deployment_failure_sink_template.conf";

    /**
     * Fixed slots of the single hybrid node. A parallel-1 streaming pipeline needs exactly two (the
     * split enumerator task group plus the chained source/sink task group), so the pool leaves room
     * for the pipeline itself but not for a second copy of it.
     */
    private static final int WORKER_SLOTS = 4;

    /** Slots a parallel-1 streaming pipeline owns while it runs. */
    private static final int PIPELINE_SLOTS = 2;

    private static final long CLUSTER_FORMATION_TIMEOUT_SECONDS = 60;
    private static final long JOB_TIMEOUT_SECONDS = 180;
    private static final long JOB_CLEANUP_TIMEOUT_SECONDS = 60;

    /** How long the terminal or recovered state must stay stable to prove the engine settled. */
    private static final int STABILITY_SAMPLES = 15;

    private static final long STABILITY_SAMPLE_MILLIS = 200;

    @Test
    public void testDeploymentFailureRecoversWithinRetryBudget() throws Exception {
        runScenario(
                "testDeploymentFailureRecoversWithinRetryBudget",
                3,
                2,
                (node, jobProxy) -> {
                    // The first deployment fails, so the pipeline must be redeployed. The job-level
                    // status is derived from the pipeline's state machine and must stay RUNNING
                    // while the failure is recovered in place.
                    Awaitility.await()
                            .atMost(JOB_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                            .pollInterval(50, TimeUnit.MILLISECONDS)
                            .untilAsserted(
                                    () -> {
                                        Assertions.assertTrue(
                                                DeploymentFailureProbe.createWriterAttempts() >= 1,
                                                "the initial deployment did not reach the sink");
                                        Assertions.assertNotEquals(
                                                JobStatus.FAILED,
                                                jobProxy.getJobStatus(),
                                                "the first deployment failure ended the job instead"
                                                        + " of consuming a retry attempt");
                                    });

                    // Recovering from two failures is the whole point: exactly three attempts,
                    // no slot leak across the release/re-acquire pairs, and a job that is still
                    // RUNNING once the third writer is open.
                    Awaitility.await()
                            .atMost(JOB_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                            .pollInterval(50, TimeUnit.MILLISECONDS)
                            .untilAsserted(
                                    () -> {
                                        int attempts =
                                                DeploymentFailureProbe.createWriterAttempts();
                                        int assigned = assignedSlots(node);
                                        JobStatus status = jobProxy.getJobStatus();
                                        Assertions.assertTrue(
                                                attempts <= 3,
                                                "the engine made "
                                                        + attempts
                                                        + " deployment attempts for a retry budget"
                                                        + " of 3");
                                        Assertions.assertTrue(
                                                assigned <= PIPELINE_SLOTS,
                                                "fixed slots leaked across deployment retries: "
                                                        + assigned
                                                        + " slots are assigned after attempt "
                                                        + attempts);
                                        Assertions.assertFalse(
                                                status == JobStatus.FAILED
                                                        || status == JobStatus.CANCELING
                                                        || status == JobStatus.CANCELED,
                                                "the job left RUNNING while the deployment failure"
                                                        + " was being recovered, status: "
                                                        + status
                                                        + ", attempts: "
                                                        + attempts);
                                        Assertions.assertEquals(
                                                3,
                                                attempts,
                                                "two injected failures plus the successful attempt"
                                                        + " must be exactly three deployments");
                                        Assertions.assertEquals(
                                                1,
                                                DeploymentFailureProbe.liveWriters(),
                                                "exactly one writer must be open after the"
                                                        + " recovery");
                                        Assertions.assertTrue(
                                                DeploymentFailureProbe.rowsWritten() > 0,
                                                "the recovered pipeline never consumed a row");
                                        Assertions.assertEquals(
                                                JobStatus.RUNNING,
                                                status,
                                                "the recovered job must be RUNNING");
                                        // The master can show an older slot count until the next
                                        // worker heartbeat, so wait for both slots here.
                                        Assertions.assertEquals(
                                                PIPELINE_SLOTS,
                                                assigned,
                                                "the master does not show both fixed slots of the"
                                                        + " recovered pipeline");
                                    });

                    log.warn(
                            "Recovered from two deployment failures: attempts={}, assignedSlots={},"
                                    + " liveWriters={}, rows={}, failures={}",
                            DeploymentFailureProbe.createWriterAttempts(),
                            assignedSlots(node),
                            DeploymentFailureProbe.liveWriters(),
                            DeploymentFailureProbe.rowsWritten(),
                            DeploymentFailureProbe.failureMessages());
                    Assertions.assertEquals(
                            2,
                            DeploymentFailureProbe.failureMessages().size(),
                            "the two armed failures must both have been injected before the"
                                    + " successful deployment");

                    long rowsAfterRecovery = DeploymentFailureProbe.rowsWritten();
                    assertRecoveredStateIsStable(node, jobProxy, 3);
                    Assertions.assertTrue(
                            DeploymentFailureProbe.rowsWritten() >= rowsAfterRecovery,
                            "the recovered pipeline stopped consuming rows");

                    jobProxy.cancelJob();
                    Awaitility.await()
                            .atMost(JOB_CLEANUP_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                            .pollInterval(100, TimeUnit.MILLISECONDS)
                            .untilAsserted(
                                    () ->
                                            Assertions.assertEquals(
                                                    JobStatus.CANCELED,
                                                    jobProxy.getJobStatus(),
                                                    "the recovered job did not cancel cleanly"));
                    Awaitility.await()
                            .atMost(JOB_CLEANUP_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                            .pollInterval(100, TimeUnit.MILLISECONDS)
                            .untilAsserted(
                                    () ->
                                            Assertions.assertEquals(
                                                    0,
                                                    assignedSlots(node),
                                                    "cancelling the recovered job did not release"
                                                            + " its fixed slots"));
                    Assertions.assertEquals(
                            3,
                            DeploymentFailureProbe.createWriterAttempts(),
                            "cancelling the job must not trigger another deployment");
                    Assertions.assertEquals(
                            1,
                            DeploymentFailureProbe.openedGenerations().size(),
                            "only the post-recovery attempt may open a writer");
                });
    }

    @Test
    public void testExhaustedDeploymentRetryBudgetFailsTheJob() throws Exception {
        runScenario(
                "testExhaustedDeploymentRetryBudgetFailsTheJob",
                2,
                1000,
                (node, jobProxy) -> {
                    CompletableFuture<JobResult> completion =
                            CompletableFuture.supplyAsync(jobProxy::waitForJobCompleteV2);
                    JobResult result = completion.get(JOB_TIMEOUT_SECONDS, TimeUnit.SECONDS);

                    Assertions.assertEquals(
                            JobStatus.FAILED,
                            result.getStatus(),
                            "a job whose pipeline cannot be deployed within job.retry.times must end"
                                    + " FAILED, but the client completion future reported "
                                    + result.getStatus());
                    Assertions.assertNotNull(
                            result.getError(),
                            "the terminal FAILED result must carry the deployment error");
                    log.warn("Job failed with the deployment error: {}", result.getError());

                    // Two restores are allowed, so the initial deployment plus two redeployments
                    // must be the complete set of attempts. Waiting past the terminal state also
                    // proves that no late retry resurrects the pipeline.
                    Assertions.assertEquals(
                            3,
                            DeploymentFailureProbe.createWriterAttempts(),
                            "job.retry.times=2 must allow exactly three deployment attempts");
                    log.warn(
                            "Exhausted the retry budget: status={}, attempts={}, error={}",
                            result.getStatus(),
                            DeploymentFailureProbe.createWriterAttempts(),
                            result.getError());
                    assertFailedStateIsStable(node, jobProxy);

                    Awaitility.await()
                            .atMost(JOB_CLEANUP_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                            .pollInterval(100, TimeUnit.MILLISECONDS)
                            .untilAsserted(
                                    () ->
                                            Assertions.assertEquals(
                                                    0,
                                                    assignedSlots(node),
                                                    "the failed job leaked fixed slots"));
                    Assertions.assertEquals(
                            0,
                            DeploymentFailureProbe.liveWriters(),
                            "no writer may stay open after the failed deployments");
                    Assertions.assertEquals(
                            3,
                            DeploymentFailureProbe.failureMessages().size(),
                            "every budgeted deployment attempt must fail on writer creation");
                });
    }

    /** Waits for the cluster to publish its single hybrid worker. */
    private void awaitWorkerRegistered(HazelcastInstanceImpl node) {
        Awaitility.await()
                .atMost(CLUSTER_FORMATION_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        1,
                                        resourceManager(node).getRegisterWorker().size(),
                                        "the hybrid node did not register its worker"));
    }

    /**
     * Asserts that the recovered pipeline stays on the successful attempt and keeps the fixed pool
     * at its expected size for a stability window.
     */
    private void assertRecoveredStateIsStable(
            HazelcastInstanceImpl node, ClientJobProxy jobProxy, int expectedAttempts)
            throws InterruptedException {
        for (int sample = 0; sample < STABILITY_SAMPLES; sample++) {
            Thread.sleep(STABILITY_SAMPLE_MILLIS);
            Assertions.assertEquals(
                    expectedAttempts,
                    DeploymentFailureProbe.createWriterAttempts(),
                    "the engine redeployed the pipeline after the successful attempt, so the retry"
                            + " loop did not settle");
            Assertions.assertEquals(
                    JobStatus.RUNNING,
                    jobProxy.getJobStatus(),
                    "the recovered job left RUNNING without a request");
            Assertions.assertEquals(
                    PIPELINE_SLOTS,
                    assignedSlots(node),
                    "the recovered pipeline must own exactly its two fixed slots");
            Assertions.assertEquals(
                    1,
                    DeploymentFailureProbe.liveWriters(),
                    "the recovered pipeline must keep exactly one live writer");
        }
    }

    /** Asserts that the failed job stays terminal and does not allocate a late deployment. */
    private void assertFailedStateIsStable(HazelcastInstanceImpl node, ClientJobProxy jobProxy)
            throws InterruptedException {
        for (int sample = 0; sample < STABILITY_SAMPLES; sample++) {
            Thread.sleep(STABILITY_SAMPLE_MILLIS);
            Assertions.assertEquals(
                    3,
                    DeploymentFailureProbe.createWriterAttempts(),
                    "the engine kept deploying after the retry budget was exhausted");
            Assertions.assertEquals(
                    JobStatus.FAILED,
                    jobProxy.getJobStatus(),
                    "the failed job did not stay FAILED");
        }
    }

    /**
     * Starts a single hybrid Zeta node with a fixed-slot pool, submits the template conf with the
     * given retry budget and runs the scenario body against the live job.
     */
    private void runScenario(
            String testCaseName, int retryTimes, int injectedDeployFailures, Scenario scenario)
            throws Exception {
        String clusterName =
                "DeploymentFailureRetryIT_" + testCaseName + "_" + System.currentTimeMillis();
        Path confFile =
                Paths.get("/tmp/test_conf", testCaseName + "-" + System.nanoTime() + ".conf");
        Files.createDirectories(confFile.getParent());

        Map<String, String> values = new HashMap<>();
        values.put("dynamic_retry_times", String.valueOf(retryTimes));
        TestUtils.createTestConfigFileFromTemplate(TEMPLATE_CONF, values, confFile.toString());

        HazelcastInstanceImpl node = null;
        SeaTunnelClient engineClient = null;
        try {
            SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
            seaTunnelConfig
                    .getHazelcastConfig()
                    .setClusterName(TestUtils.getClusterName(clusterName));
            seaTunnelConfig.getEngineConfig().getHttpConfig().setEnabled(false);
            seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setDynamicSlot(false);
            seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setSlotNum(WORKER_SLOTS);
            seaTunnelConfig.getEngineConfig().setScheduleStrategy(ScheduleStrategy.WAIT);

            node = SeaTunnelServerStarter.createHazelcastInstance(seaTunnelConfig);
            awaitWorkerRegistered(node);

            // Arm the failure budget before the first deployment can happen.
            DeploymentFailureProbe.arm(injectedDeployFailures);

            Common.setDeployMode(DeployMode.CLIENT);
            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(TestUtils.getClusterName(clusterName));
            engineClient = new SeaTunnelClient(clientConfig);

            JobConfig jobConfig = new JobConfig();
            jobConfig.setName(testCaseName);
            ClientJobProxy jobProxy =
                    engineClient
                            .createExecutionContext(confFile.toString(), jobConfig, seaTunnelConfig)
                            .execute();
            scenario.run(node, jobProxy);
        } finally {
            if (engineClient != null) {
                engineClient.close();
            }
            if (node != null) {
                node.shutdown();
            }
        }
    }

    private static int assignedSlots(HazelcastInstanceImpl node) {
        return resourceManager(node).getRegisterWorker().values().stream()
                .mapToInt(worker -> worker.getAssignedSlots().length)
                .sum();
    }

    private static ResourceManager resourceManager(HazelcastInstanceImpl node) {
        SeaTunnelServer server = node.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
        return server.getCoordinatorService().getResourceManager();
    }

    /** Body of one scenario, executed while the cluster and the submitted job are alive. */
    @FunctionalInterface
    private interface Scenario {
        void run(HazelcastInstanceImpl node, ClientJobProxy jobProxy) throws Exception;
    }
}
