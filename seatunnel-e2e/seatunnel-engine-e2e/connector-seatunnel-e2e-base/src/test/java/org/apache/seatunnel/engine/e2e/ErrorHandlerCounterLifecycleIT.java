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
import org.apache.seatunnel.engine.client.job.JobClient;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.job.JobPipelineCheckpointData;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.e2e.errorhandlercounter.ErrorHandlerCounterProbeSinkWriter;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.common.statestore.EngineStateStoreNames;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import com.hazelcast.map.IMap;
import lombok.extern.slf4j.Slf4j;

import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/**
 * End-to-end regression coverage for the lifecycle of the row-level error-handler threshold
 * counters the Zeta engine keeps for a job in its cluster state store ({@code
 * engine_error-handler-counter-map}).
 *
 * <p><b>The contract under test.</b> A stage with an enabled error handler ({@code
 * env.sink_error_handler} or {@code env.transform_error_handler}) owns two counters in the state
 * store, its total and its error count, keyed by {@code jobId:pipelineId:actionId:stage}. They are
 * cluster state, not task state: every parallel subtask of the stage updates the same entries, so
 * that stage-wide limits such as {@code max_error_records} are enforced against the shared total.
 * That makes them owned by the pipeline exactly like the checkpoint-id counter and the slot
 * profiles, and the same lifecycle rules apply:
 *
 * <ol>
 *   <li>the counters exist while the pipeline runs, even if no row has failed;
 *   <li>a non-terminal pipeline restore keeps them, because the restored attempt is the same
 *       running job and must not get a fresh budget;
 *   <li>when the pipeline reaches an end state the counters are released, whatever the outcome
 *       ({@code FINISHED}, {@code CANCELED} or {@code FAILED}) and whether or not the job has
 *       checkpointing enabled;
 *   <li>the release is scoped to the pipeline that ended: it never touches the counters of a
 *       sibling pipeline that is still running, nor those of another running job.
 * </ol>
 *
 * <p><b>Why this is a boundary with real regression risk.</b> The store is a single cluster-wide
 * IMap whose key embeds the job id. The engine removes the checkpoint-id counter in the pipeline
 * end hook ({@code CheckpointManager#listenPipeline}) and the slot profiles in {@code
 * JobMaster#releasePipelineResource}, but nothing removed these counters: every job with an error
 * handler left its entries behind forever. Nothing fails when that happens. The entries are
 * replicated to the backups, survive a master switch and are written to the persistence when the
 * IMap is persisted, so a long-lived cluster that runs scheduled jobs grows the map without bound,
 * one pair of entries per job per handled stage, and the map is also exported as a cluster health
 * metric, which drifts away from the live jobs. A release that is placed wrongly fails in the
 * opposite direction: removing the counters on every task close resets the budget of a job on each
 * pipeline restore, and releasing by job id alone from any pipeline of a multi-pipeline job would
 * drop the counters of a sibling pipeline that is still running.
 *
 * <p><b>Why the existing coverage does not reach it.</b> {@code SinkErrorToMysqlIT} and {@code
 * TransformErrorToMysqlIT} drive the error-handling semantics of a single job (modes, thresholds,
 * queue policies) through a containerised cluster and never look at the state store after the job
 * ends. {@code ErrorHandlerTest} covers the counter with an in-memory store. No test observes which
 * entries a job leaves in the cluster state store.
 *
 * <p><b>How the oracles were chosen.</b> The store is read directly from the in-process member,
 * which is the same instance the engine writes to, so the assertions see the exact entries the
 * cluster keeps rather than a client-side view. A long-running streaming job with one handled row
 * error acts as a live tenant: after every other job ends, its two entries must still be there with
 * the same error count, which turns the scoping rule into a deterministic check instead of a race
 * against a cleanup that runs asynchronously. The pipeline scope is pinned by a two-pipeline batch
 * job whose short pipeline ends while the long one still runs: at that moment exactly the long
 * pipeline's two entries may remain. The restore phase pins the budget continuity with an exact
 * error count of one that the restored attempt cannot reach by itself, since only the first attempt
 * was targeted with a row-level failure, so a release on the failed attempt's close would show up
 * as a zero. Because the tenant keeps receiving rows, every failure is aimed at the serial number
 * of the writer it must hit rather than at "the next row", which the tenant would consume.
 */
@Slf4j
public class ErrorHandlerCounterLifecycleIT {

    private static final String STREAM_CONF_FILE =
            "error-handler-counter/stream_fake_to_error_handler_counter_probe.conf";

    private static final String BATCH_CONF_FILE =
            "error-handler-counter/batch_fake_to_error_handler_counter_probe.conf";

    private static final String TWO_PIPELINE_CONF_FILE =
            "error-handler-counter/batch_two_pipeline_fake_to_error_handler_counter_probe.conf";

    private static final String JOB_NAME = "ErrorHandlerCounterLifecycleIT";

    /**
     * {@code job.retry.times} in the streaming fixture: a persistent failure must be attempted
     * three times (the initial deployment plus two restores) before the job ends FAILED.
     */
    private static final int DEPLOYMENTS_ON_PERMANENT_FAILURE = 3;

    private static final long STATE_TIMEOUT_SECONDS = 180;

    /** The release runs in the pipeline end hook, so it is awaited rather than assumed instant. */
    private static final long RELEASE_TIMEOUT_SECONDS = 60;

    private static final long TERMINAL_STABILITY_SECONDS = 5;

    @Test
    public void testErrorHandlerCountersFollowTheOwningPipelineLifecycle() throws Exception {
        String testClusterName = JOB_NAME + "_" + System.currentTimeMillis();

        HazelcastInstanceImpl node = null;
        SeaTunnelClient engineClient = null;

        SeaTunnelConfig clusterConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        clusterConfig
                .getHazelcastConfig()
                .setClusterName(TestUtils.getClusterName(testClusterName));
        clusterConfig.getEngineConfig().getHttpConfig().setEnabled(false);

        ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
        clientConfig.setClusterName(TestUtils.getClusterName(testClusterName));

        ErrorHandlerCounterProbeSinkWriter.reset();
        try {
            node = SeaTunnelServerStarter.createHazelcastInstance(clusterConfig);
            IMap<String, Long> counters = node.getMap(EngineStateStoreNames.ERROR_HANDLER_COUNTER);
            Assertions.assertTrue(
                    counters.isEmpty(),
                    "A fresh member must start with no error-handler threshold counter, found: "
                            + counters.keySet());

            Common.setDeployMode(DeployMode.CLIENT);
            String streamConf = TestUtils.getResource(STREAM_CONF_FILE);
            String batchConf = TestUtils.getResource(BATCH_CONF_FILE);
            String twoPipelineConf = TestUtils.getResource(TWO_PIPELINE_CONF_FILE);

            engineClient = new SeaTunnelClient(clientConfig);
            JobClient jobClient = engineClient.createJobClient();

            // The live tenant: a streaming job with one handled row error. Every other job in
            // this test ends while it keeps running, and its counters must not move. The failure
            // is aimed at the writer the tenant is about to get, so no later job can consume it.
            int tenantWriterInstance = ErrorHandlerCounterProbeSinkWriter.nextWriterInstance();
            ErrorHandlerCounterProbeSinkWriter.armRowLevelFailure(tenantWriterInstance);
            ClientJobProxy tenant =
                    submitJob(engineClient, streamConf, JOB_NAME + "-tenant", clusterConfig);
            long tenantJobId = tenant.getJobId();
            awaitJobStatus(tenant, JobStatus.RUNNING);
            awaitCounterKeys(counters, tenantJobId, true);
            awaitErrorCount(counters, tenantJobId, 1L);
            Set<String> tenantKeys = counterKeys(counters, tenantJobId);
            log.info("Tenant job {} owns error-handler counters {}", tenantJobId, tenantKeys);

            // 1. A FINISHED job releases its counters, also when checkpointing is disabled.
            ClientJobProxy finishedJob =
                    submitJob(engineClient, batchConf, JOB_NAME + "-finished", clusterConfig);
            long finishedJobId = finishedJob.getJobId();
            awaitJobStatus(finishedJob, JobStatus.RUNNING);
            awaitCounterKeys(counters, finishedJobId, true);
            awaitJobStatus(finishedJob, JobStatus.FINISHED);
            awaitCounterKeys(counters, finishedJobId, false);
            assertCountersUntouched(counters, tenantJobId, tenantKeys);
            log.info("FINISHED job {} released its error-handler counters", finishedJobId);

            // 2. A CANCELED job releases its counters.
            ClientJobProxy canceledJob =
                    submitJob(engineClient, streamConf, JOB_NAME + "-canceled", clusterConfig);
            long canceledJobId = canceledJob.getJobId();
            awaitJobStatus(canceledJob, JobStatus.RUNNING);
            awaitCounterKeys(counters, canceledJobId, true);
            engineClient.cancelJob(canceledJobId);
            awaitJobStatus(canceledJob, JobStatus.CANCELED);
            awaitCounterKeys(counters, canceledJobId, false);
            assertCountersUntouched(counters, tenantJobId, tenantKeys);
            log.info("CANCELED job {} released its error-handler counters", canceledJobId);

            // 3. A non-terminal pipeline restore keeps the counters; the job's end releases them.
            // The row-level failure is aimed at the writer of the first attempt before the job is
            // submitted, so the attempt cannot start without it.
            int firstAttemptWriterInstance =
                    ErrorHandlerCounterProbeSinkWriter.nextWriterInstance();
            ErrorHandlerCounterProbeSinkWriter.armRowLevelFailure(firstAttemptWriterInstance);
            ClientJobProxy restoredJob =
                    submitJob(engineClient, streamConf, JOB_NAME + "-restored", clusterConfig);
            long restoredJobId = restoredJob.getJobId();
            awaitJobStatus(restoredJob, JobStatus.RUNNING);
            awaitCounterKeys(counters, restoredJobId, true);
            long checkpointBeforeFailure = awaitCompletedCheckpoint(jobClient, restoredJobId);
            awaitErrorCount(counters, restoredJobId, 1L);
            long totalBeforeFailure = totalCount(counters, restoredJobId);

            // The one-shot system failure fails the current attempt; the restored attempt gets a
            // new writer that is not targeted, so it runs and checkpoints normally.
            ErrorHandlerCounterProbeSinkWriter.armSystemFailure(firstAttemptWriterInstance, false);
            Awaitility.await()
                    .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(500, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertTrue(
                                            ErrorHandlerCounterProbeSinkWriter.WRITER_INSTANCES
                                                            .get()
                                                    > firstAttemptWriterInstance,
                                            "The failed pipeline must be restored, i.e. a new sink writer must be deployed"));
            long checkpointAfterRestore =
                    awaitCompletedCheckpointAfter(
                            jobClient, restoredJobId, checkpointBeforeFailure);
            log.info(
                    "Job {} was restored and completed checkpoint {} after checkpoint {}",
                    restoredJobId,
                    checkpointAfterRestore,
                    checkpointBeforeFailure);
            awaitCounterKeys(counters, restoredJobId, true);
            Assertions.assertEquals(
                    1L,
                    errorCount(counters, restoredJobId),
                    "A non-terminal restore must not reset the running job's error budget");
            Assertions.assertTrue(
                    totalCount(counters, restoredJobId) >= totalBeforeFailure,
                    "A non-terminal restore must not reset the running job's row counter");
            assertCountersUntouched(counters, tenantJobId, tenantKeys);

            engineClient.cancelJob(restoredJobId);
            awaitJobStatus(restoredJob, JobStatus.CANCELED);
            awaitCounterKeys(counters, restoredJobId, false);
            assertCountersUntouched(counters, tenantJobId, tenantKeys);
            log.info("Restored job {} released its error-handler counters", restoredJobId);

            // 4. A permanently FAILED job releases its counters once the retry budget is spent.
            ClientJobProxy failedJob =
                    submitJob(engineClient, streamConf, JOB_NAME + "-failed", clusterConfig);
            long failedJobId = failedJob.getJobId();
            awaitJobStatus(failedJob, JobStatus.RUNNING);
            awaitCounterKeys(counters, failedJobId, true);
            // No other job is deployed in between, so the latest writer is this job's attempt.
            int firstFailedAttemptWriterInstance =
                    ErrorHandlerCounterProbeSinkWriter.WRITER_INSTANCES.get();
            try {
                ErrorHandlerCounterProbeSinkWriter.armSystemFailure(
                        firstFailedAttemptWriterInstance, true);
                awaitJobStatus(failedJob, JobStatus.FAILED);
            } finally {
                ErrorHandlerCounterProbeSinkWriter.disarmSystemFailure();
            }
            Assertions.assertEquals(
                    firstFailedAttemptWriterInstance + DEPLOYMENTS_ON_PERMANENT_FAILURE - 1,
                    ErrorHandlerCounterProbeSinkWriter.WRITER_INSTANCES.get(),
                    "job.retry.times=2 must allow exactly two restores, i.e. three deployments");
            awaitCounterKeys(counters, failedJobId, false);
            assertCountersUntouched(counters, tenantJobId, tenantKeys);
            log.info("FAILED job {} released its error-handler counters", failedJobId);

            // 5. In a multi-pipeline job the release is scoped to the pipeline that ended: when
            // the short pipeline FINISHES only its two counters go, the long pipeline keeps its
            // own two while it runs, and the end of the job releases those.
            ClientJobProxy twoPipelineJob =
                    submitJob(
                            engineClient,
                            twoPipelineConf,
                            JOB_NAME + "-two-pipeline",
                            clusterConfig);
            long twoPipelineJobId = twoPipelineJob.getJobId();
            awaitJobStatus(twoPipelineJob, JobStatus.RUNNING);
            awaitPipelineCount(counters, twoPipelineJobId, 2);
            Awaitility.await()
                    .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(500, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(
                                        1,
                                        pipelineIds(counters, twoPipelineJobId).size(),
                                        "Once the short pipeline ended, only the long pipeline may"
                                                + " still own counters, found: "
                                                + counterKeys(counters, twoPipelineJobId));
                                Assertions.assertEquals(
                                        2,
                                        counterKeys(counters, twoPipelineJobId).size(),
                                        "The still-running long pipeline must keep both of its"
                                                + " counters");
                                Assertions.assertEquals(
                                        JobStatus.RUNNING,
                                        twoPipelineJob.getJobStatus(),
                                        "The long pipeline must still be running when the short"
                                                + " pipeline's counters are already gone");
                            });
            awaitJobStatus(twoPipelineJob, JobStatus.FINISHED);
            awaitCounterKeys(counters, twoPipelineJobId, false);
            assertCountersUntouched(counters, tenantJobId, tenantKeys);
            log.info(
                    "Two-pipeline job {} released its error-handler counters pipeline by pipeline",
                    twoPipelineJobId);

            // The tenant ends last: once it is canceled the store must be back to its baseline,
            // and it must stay there, so no late cleanup can repopulate or re-remove anything.
            engineClient.cancelJob(tenantJobId);
            awaitJobStatus(tenant, JobStatus.CANCELED);
            awaitCounterKeys(counters, tenantJobId, false);
            Awaitility.await()
                    .atMost(TERMINAL_STABILITY_SECONDS + 10, TimeUnit.SECONDS)
                    .during(TERMINAL_STABILITY_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(500, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertTrue(
                                            counters.isEmpty(),
                                            "After every job ended the store must be back to its pre-job state, found: "
                                                    + counters.keySet()));
        } finally {
            // Teardown is unconditional: a failed client close must still stop the member, and
            // the fixture's static controls are reset only after every job has stopped.
            try {
                if (engineClient != null) {
                    engineClient.close();
                }
            } finally {
                try {
                    if (node != null) {
                        node.shutdown();
                    }
                } finally {
                    ErrorHandlerCounterProbeSinkWriter.reset();
                }
            }
        }
    }

    private static ClientJobProxy submitJob(
            SeaTunnelClient engineClient,
            String confPath,
            String jobName,
            SeaTunnelConfig clusterConfig)
            throws Exception {
        JobConfig jobConfig = new JobConfig();
        jobConfig.setName(jobName);
        return engineClient.createExecutionContext(confPath, jobConfig, clusterConfig).execute();
    }

    private static void awaitJobStatus(ClientJobProxy jobProxy, JobStatus expectedStatus) {
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expectedStatus,
                                        jobProxy.getJobStatus(),
                                        "Unexpected job status for job " + jobProxy.getJobId()));
    }

    /** Returns the id of the job's latest completed checkpoint once it has at least one. */
    private static long awaitCompletedCheckpoint(JobClient jobClient, long jobId) {
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertFalse(
                                        jobClient
                                                .getCheckpointData(jobId, RestoreMode.CHECKPOINT)
                                                .isEmpty(),
                                        "Job " + jobId + " has no completed checkpoint yet"));
        return latestCompletedCheckpointId(jobClient, jobId);
    }

    /**
     * Returns the id of the job's latest completed checkpoint once it is newer than the given one.
     */
    private static long awaitCompletedCheckpointAfter(
            JobClient jobClient, long jobId, long checkpointId) {
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertTrue(
                                        latestCompletedCheckpointId(jobClient, jobId)
                                                > checkpointId,
                                        "Job "
                                                + jobId
                                                + " has not completed a checkpoint after "
                                                + checkpointId
                                                + " yet"));
        return latestCompletedCheckpointId(jobClient, jobId);
    }

    private static long latestCompletedCheckpointId(JobClient jobClient, long jobId) {
        List<JobPipelineCheckpointData> checkpoints =
                jobClient.getCheckpointData(jobId, RestoreMode.CHECKPOINT);
        return checkpoints.stream()
                .mapToLong(JobPipelineCheckpointData::getCheckpointId)
                .max()
                .orElse(-1L);
    }

    /** Keys of every threshold counter the job owns. */
    private static Set<String> counterKeys(IMap<String, Long> counters, long jobId) {
        String prefix = jobKeyPrefix(jobId);
        return counters.keySet().stream()
                .filter(key -> key.startsWith(prefix))
                .collect(Collectors.toCollection(TreeSet::new));
    }

    /** Ids of the job's pipelines that currently own a threshold counter. */
    private static Set<Integer> pipelineIds(IMap<String, Long> counters, long jobId) {
        return counterKeys(counters, jobId).stream()
                // v1:jobId:pipelineId:actionId:stage:counter
                .map(key -> Integer.parseInt(key.split(":")[2]))
                .collect(Collectors.toCollection(TreeSet::new));
    }

    private static void awaitPipelineCount(
            IMap<String, Long> counters, long jobId, int expectedPipelineCount) {
        Awaitility.await()
                .atMost(RELEASE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(500, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expectedPipelineCount,
                                        pipelineIds(counters, jobId).size(),
                                        "Job "
                                                + jobId
                                                + " must own threshold counters for "
                                                + expectedPipelineCount
                                                + " pipelines, found: "
                                                + counterKeys(counters, jobId)));
    }

    private static long errorCount(IMap<String, Long> counters, long jobId) {
        return counterKeys(counters, jobId).stream()
                .filter(key -> key.endsWith(":SINK:error"))
                .map(counters::get)
                .findFirst()
                .orElse(-1L);
    }

    private static long totalCount(IMap<String, Long> counters, long jobId) {
        return counterKeys(counters, jobId).stream()
                .filter(key -> key.endsWith(":SINK:total"))
                .map(counters::get)
                .findFirst()
                .orElse(-1L);
    }

    private static void awaitCounterKeys(IMap<String, Long> counters, long jobId, boolean present) {
        Awaitility.await()
                .atMost(RELEASE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(500, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            Set<String> keys = counterKeys(counters, jobId);
                            if (present) {
                                Assertions.assertEquals(
                                        2,
                                        keys.size(),
                                        "A running job with a handled sink stage must own exactly"
                                                + " its total and error counter, found: "
                                                + keys);
                                Assertions.assertTrue(
                                        keys.stream().anyMatch(key -> key.endsWith(":SINK:total")),
                                        "The sink stage's total counter is missing: " + keys);
                                Assertions.assertTrue(
                                        keys.stream().anyMatch(key -> key.endsWith(":SINK:error")),
                                        "The sink stage's error counter is missing: " + keys);
                            } else {
                                Assertions.assertTrue(
                                        keys.isEmpty(),
                                        "Job "
                                                + jobId
                                                + " must not keep any error-handler threshold"
                                                + " counter after its pipeline ended, found: "
                                                + keys);
                            }
                        });
    }

    private static void awaitErrorCount(
            IMap<String, Long> counters, long jobId, long expectedErrorCount) {
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(500, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expectedErrorCount,
                                        errorCount(counters, jobId),
                                        "Unexpected handled-error count for job " + jobId));
    }

    private static void assertCountersUntouched(
            IMap<String, Long> counters, long tenantJobId, Set<String> tenantKeys) {
        Assertions.assertEquals(
                tenantKeys,
                counterKeys(counters, tenantJobId),
                "Another job's lifecycle must not remove or add threshold counters of the running"
                        + " job");
        Assertions.assertEquals(
                1L,
                errorCount(counters, tenantJobId),
                "Another job's lifecycle must not change the handled-error count of the running"
                        + " job");
    }

    /**
     * Prefix shared by every threshold counter the job owns, whatever its pipelines and stages.
     * Mirrors the key layout of the engine's {@code StateStoreErrorHandlerCounter}, which is the
     * observable contract of the state store.
     */
    private static String jobKeyPrefix(long jobId) {
        return "v1:" + jobId + ":";
    }
}
