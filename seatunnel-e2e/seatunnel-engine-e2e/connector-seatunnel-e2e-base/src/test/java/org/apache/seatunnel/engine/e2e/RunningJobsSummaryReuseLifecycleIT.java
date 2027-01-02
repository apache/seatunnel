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
import org.apache.seatunnel.engine.client.job.ClientJobExecutionEnvironment;
import org.apache.seatunnel.engine.client.job.ClientJobProxy;
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.rest.RestConstant;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static io.restassured.RestAssured.given;

/**
 * Guards the lightweight {@code GET /running-jobs/summary} view across a job-id reuse boundary.
 *
 * <p><b>Why this is a boundary with real regression risk.</b> The summary endpoint is the list the
 * Web UI uses for its running-jobs page. It avoids decoding the DAG and metrics by caching the
 * decoded {@code jobName} and {@code createTime} per job id. That cache is keyed by the job id
 * only. Zeta allows a job id to be submitted again once terminal-state cleanup and the finished-job
 * history TTL have removed the previous job's state; a fresh job with the same id can then
 * legitimately carry a different name and creation time. A cache that answers from the previous
 * incarnation would show the old name/time while the full {@code GET /running-jobs} payload and the
 * engine state describe the new job. The two views of the same running job would disagree. The unit
 * tests around {@code JobInfoService} never go through a real job lifecycle or history expiry, so
 * they cannot catch this.
 *
 * <p><b>What this test proves.</b> One in-process Zeta member with HTTP enabled, a two-second
 * terminal-state cleanup delay and a one-minute finished-job history retention runs the same
 * explicit job id twice:
 *
 * <ol>
 *   <li>A STREAMING {@code FakeSource -> Console} job with id J is RUNNING. The summary returns the
 *       real name and creation time, and that creation time equals the one in the full {@code
 *       /running-jobs} payload.
 *   <li>After cancelling the job, the configured terminal-state cleanup and the one-minute history
 *       TTL run to completion: the running job-info, finished state and finished metrics entries
 *       for J have all expired, and the summary no longer lists J.
 *   <li>A second STREAMING job is submitted with the same id J and a different name. It reaches
 *       RUNNING. The full {@code /running-jobs} payload shows the new name, and the summary must
 *       show that same new name and the new creation time: the cache for J must not survive the
 *       previous job's lifetime.
 *   <li>A never-submitted id is still absent from the summary, so the check is about the reused id
 *       only.
 * </ol>
 */
@Slf4j
public class RunningJobsSummaryReuseLifecycleIT {

    private static final String CLUSTER_NAME = "RunningJobsSummaryReuseLifecycleIT";
    private static final String STREAM_CONF = "running-jobs-summary/stream_fake_to_console.conf";

    /** Short so the test can observe terminal-state cleanup without waiting for the default. */
    private static final long STATE_CLEANUP_DELAY_MS = TimeUnit.SECONDS.toMillis(2);

    /** The smallest positive value the engine accepts for history-job-expire-minutes. */
    private static final int HISTORY_EXPIRE_MINUTES = 1;

    private static final long CLUSTER_READY_TIMEOUT_SECONDS = 60;
    private static final long JOB_STATUS_TIMEOUT_SECONDS = 120;
    private static final long HISTORY_EXPIRY_TIMEOUT_SECONDS = 150;
    private static final long SUMMARY_ENTRY_TIMEOUT_SECONDS = 30;

    private HazelcastInstanceImpl node;
    private SeaTunnelClient engineClient;
    private SeaTunnelConfig seaTunnelConfig;
    private int httpPort;
    private final List<ClientJobProxy> submittedJobs = new ArrayList<>();

    @BeforeEach
    void setUp() throws Exception {
        String testClusterName = TestUtils.getClusterName(CLUSTER_NAME);
        seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        seaTunnelConfig.getHazelcastConfig().setClusterName(testClusterName);
        seaTunnelConfig.getEngineConfig().getHttpConfig().setEnabled(true);
        seaTunnelConfig.getEngineConfig().getHttpConfig().setEnableDynamicPort(false);
        httpPort = TestUtils.getAvailablePort(1);
        seaTunnelConfig.getEngineConfig().getHttpConfig().setPort(httpPort);
        seaTunnelConfig.getEngineConfig().setHistoryJobExpireMinutes(HISTORY_EXPIRE_MINUTES);
        seaTunnelConfig.getEngineConfig().setStateCleanupDelayMillis(STATE_CLEANUP_DELAY_MS);

        node = SeaTunnelServerStarter.createHazelcastInstance(seaTunnelConfig);
        Common.setDeployMode(DeployMode.CLIENT);
        ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
        clientConfig.setClusterName(testClusterName);
        engineClient = new SeaTunnelClient(clientConfig);

        awaitJetty();
    }

    @AfterEach
    void tearDown() {
        for (ClientJobProxy job : submittedJobs) {
            try {
                if (!job.getJobStatus().isEndState()) {
                    job.cancelJob();
                }
            } catch (Exception e) {
                log.warn(
                        "Failed to cancel job {} during cleanup: {}",
                        job.getJobId(),
                        e.getMessage());
            }
        }
        submittedJobs.clear();
        if (engineClient != null) {
            engineClient.close();
        }
        if (node != null) {
            node.shutdown();
        }
    }

    @Test
    void testSummaryJobIdentityAfterHistoryExpiryAndSameIdReuse() throws Exception {
        long jobId = engineClient.getJobClient().getNewJobId();
        String firstJobName = "running-jobs-summary-first";

        ClientJobProxy first = submitJob(jobId, firstJobName);
        awaitStatus(first, JobStatus.RUNNING);

        Map<String, Object> firstSummary = awaitSummaryEntry(jobId);
        Assertions.assertEquals(
                firstJobName,
                firstSummary.get(RestConstant.JOB_NAME),
                "the first job's summary entry must report its submitted name");
        Assertions.assertEquals(
                JobStatus.RUNNING.name(),
                firstSummary.get(RestConstant.JOB_STATUS),
                "the first job's summary entry must report RUNNING");
        Assertions.assertFalse(
                firstSummary.containsKey(RestConstant.JOB_DAG),
                "the lightweight summary must not include the job DAG");
        Assertions.assertFalse(
                firstSummary.containsKey(RestConstant.METRICS),
                "the lightweight summary must not include metrics");

        Map<String, Object> firstFull = awaitFullRunningJob(jobId);
        Assertions.assertEquals(
                firstJobName,
                firstFull.get(RestConstant.JOB_NAME),
                "the full running-jobs payload must agree with the summary name");
        Assertions.assertEquals(
                firstFull.get(RestConstant.CREATE_TIME),
                firstSummary.get(RestConstant.CREATE_TIME),
                "the summary createTime must equal the full payload createTime for the same job");

        first.cancelJob();
        awaitStatus(first, JobStatus.CANCELED);

        // Let terminal-state cleanup and the one-minute finished-job history TTL finish, so the
        // same job id is eligible for a fresh submission with fresh engine state.
        Awaitility.await()
                .atMost(HISTORY_EXPIRY_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(500, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertNull(
                                    node.getMap(Constant.IMAP_RUNNING_JOB_INFO).get(jobId),
                                    "terminal state cleanup must remove the running job-info");
                            Assertions.assertNull(
                                    node.getMap(Constant.IMAP_FINISHED_JOB_STATE).get(jobId),
                                    "the finished-job history state must expire after the TTL");
                            Assertions.assertNull(
                                    node.getMap(Constant.IMAP_FINISHED_JOB_METRICS).get(jobId),
                                    "the finished-job history metrics must expire after the TTL");
                        });
        Assertions.assertFalse(
                summaryJobIds().contains(jobId),
                "a terminal job must not remain in the running-jobs summary after cleanup");

        long unknownJobId = jobId + 1;
        Assertions.assertFalse(
                summaryJobIds().contains(unknownJobId),
                "a never-submitted id must not appear in the running-jobs summary");

        String secondJobName = "running-jobs-summary-second";
        ClientJobProxy second = submitJob(jobId, secondJobName);
        awaitStatus(second, JobStatus.RUNNING);

        Map<String, Object> secondFull = awaitFullRunningJob(jobId);
        Assertions.assertEquals(
                secondJobName,
                secondFull.get(RestConstant.JOB_NAME),
                "the full running-jobs payload must report the job that is running now");
        Assertions.assertEquals(
                JobStatus.RUNNING.name(),
                secondFull.get(RestConstant.JOB_STATUS),
                "the reused id must report the new job's RUNNING status");

        Map<String, Object> secondSummary = awaitSummaryEntry(jobId);
        Assertions.assertEquals(
                secondJobName,
                secondSummary.get(RestConstant.JOB_NAME),
                "the running-jobs summary must report the new job's name, not the cached name of"
                        + " the earlier job that used the same id");
        Assertions.assertEquals(
                secondFull.get(RestConstant.CREATE_TIME),
                secondSummary.get(RestConstant.CREATE_TIME),
                "the running-jobs summary must report the new job's createTime, not the cached"
                        + " value of the earlier job that used the same id");
        Assertions.assertEquals(
                JobStatus.RUNNING.name(),
                secondSummary.get(RestConstant.JOB_STATUS),
                "the summary must report the RUNNING status of the reused job id");
        Assertions.assertFalse(
                summaryJobIds().contains(unknownJobId),
                "the never-submitted id must still be absent after the job id is reused");
    }

    private ClientJobProxy submitJob(long jobId, String jobName) {
        JobConfig jobConfig = new JobConfig();
        jobConfig.setName(jobName);
        ClientJobExecutionEnvironment executionEnvironment =
                engineClient.createExecutionContext(
                        TestUtils.getResource(STREAM_CONF),
                        null,
                        jobConfig,
                        seaTunnelConfig,
                        jobId);
        try {
            ClientJobProxy jobProxy = executionEnvironment.execute();
            submittedJobs.add(jobProxy);
            return jobProxy;
        } catch (ExecutionException e) {
            throw new RuntimeException("Failed to submit job " + jobName, e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Interrupted while submitting job " + jobName, e);
        }
    }

    private void awaitStatus(ClientJobProxy job, JobStatus expectedStatus) {
        Awaitility.await()
                .atMost(JOB_STATUS_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expectedStatus,
                                        job.getJobStatus(),
                                        "job " + job.getJobId() + " must reach " + expectedStatus));
    }

    private void awaitJetty() {
        Awaitility.await()
                .atMost(CLUSTER_READY_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        200,
                                        given().get(baseUrl() + RestConstant.REST_URL_OVERVIEW)
                                                .statusCode(),
                                        "Jetty must be reachable on port " + httpPort));
    }

    private String baseUrl() {
        return "http://localhost:" + httpPort;
    }

    private List<Map<String, Object>> summary() {
        return given().get(baseUrl() + RestConstant.REST_URL_RUNNING_JOBS_SUMMARY)
                .then()
                .statusCode(200)
                .extract()
                .response()
                .jsonPath()
                .getList("$");
    }

    private List<Map<String, Object>> runningJobs() {
        return given().get(baseUrl() + RestConstant.REST_URL_RUNNING_JOBS)
                .then()
                .statusCode(200)
                .extract()
                .response()
                .jsonPath()
                .getList("$");
    }

    private Map<String, Object> awaitSummaryEntry(long jobId) {
        Awaitility.await()
                .atMost(SUMMARY_ENTRY_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertNotNull(
                                        findEntry(summary(), jobId),
                                        "the running-jobs summary must list job " + jobId));
        return findEntry(summary(), jobId);
    }

    private Map<String, Object> awaitFullRunningJob(long jobId) {
        Awaitility.await()
                .atMost(SUMMARY_ENTRY_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertNotNull(
                                        findEntry(runningJobs(), jobId),
                                        "the running-jobs payload must list job " + jobId));
        return findEntry(runningJobs(), jobId);
    }

    private List<Long> summaryJobIds() {
        List<Long> ids = new ArrayList<>();
        for (Map<String, Object> entry : summary()) {
            ids.add(Long.valueOf(String.valueOf(entry.get(RestConstant.JOB_ID))));
        }
        return ids;
    }

    private static Map<String, Object> findEntry(List<Map<String, Object>> entries, long jobId) {
        for (Map<String, Object> entry : entries) {
            if (String.valueOf(jobId).equals(String.valueOf(entry.get(RestConstant.JOB_ID)))) {
                return entry;
            }
        }
        return null;
    }
}
