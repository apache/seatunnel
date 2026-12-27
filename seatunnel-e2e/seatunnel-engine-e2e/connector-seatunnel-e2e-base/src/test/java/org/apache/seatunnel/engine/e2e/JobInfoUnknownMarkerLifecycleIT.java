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
import io.restassured.response.Response;
import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

import static io.restassured.RestAssured.given;

/**
 * Guards the explicit "this job id is unknown" marker on {@code GET /job-info/{jobId}} across the
 * job lifecycle and the finished-job history retention boundary.
 *
 * <p><b>Why this is a boundary with real regression risk.</b> An unknown id used to be answered
 * with HTTP 200 and a body containing only {@code jobId}. That is indistinguishable from a
 * successful lookup to anything that checks the status code, so a dashboard, CLI poller or Python
 * client could keep treating an expired or mistyped job as healthy. The additive {@code
 * found:false} marker is the contract those clients now rely on. It must be present only for
 * genuinely unknown ids: a running job, a completed job whose terminal state has already been
 * cleaned up but whose history is still retained, and a freshly cancelled job must all keep the
 * original successful payload without a {@code found} field. A refactor that moves the marker to
 * every response, forgets the finished-history lookup, or lets the history TTL turn a live job into
 * "not found" would pass the server-module unit test that only mocks individual map reads but break
 * every real client.
 *
 * <p><b>Why the existing coverage does not reach it.</b> PR #12904 added the marker with {@code
 * JobInfoServiceNullSafetyTest}, which stubs the four maps. No engine E2E asserts the shape of the
 * unknown response over HTTP, its stability while unrelated jobs run, its interaction with terminal
 * state cleanup, or its transition after the finished-job history TTL expires.
 *
 * <p><b>What this test proves.</b> One in-process Zeta node with HTTP enabled and a one-minute
 * finished-job history retention runs a real BATCH job to FINISHED and a real unbounded STREAMING
 * holder:
 *
 * <ol>
 *   <li>An id that was never submitted is answered with HTTP 200, exactly the id plus boolean
 *       {@code found:false}, and no status/name/metrics/DAG fields, both before any job exists and
 *       again after jobs have been submitted and processed.
 *   <li>While the holder is RUNNING and while the batch job is FINISHED, each known id returns its
 *       real {@code jobStatus}, {@code jobName}, metrics and DAG, and never carries a {@code found}
 *       field.
 *   <li>After the configured two-second terminal-state cleanup has removed the batch job's active
 *       job-info entry, the retained finished history still answers with FINISHED - cleanup must
 *       not make a recently completed job unknown.
 *   <li>Once the one-minute history TTL expires, the batch id becomes {@code found:false} with no
 *       status fields, while the still-RUNNING holder continues to answer as a full RUNNING
 *       payload. Expiry must be per-id and must never hide a live job.
 *   <li>Cancelling the holder produces a full CANCELED payload without {@code found}; the same
 *       never-submitted id is still unknown afterwards.
 * </ol>
 */
@Slf4j
public class JobInfoUnknownMarkerLifecycleIT {

    private static final String CLUSTER_NAME = "JobInfoUnknownMarkerLifecycleIT";
    private static final String BATCH_CONF = "job-info-found/batch_fake_to_console.conf";
    private static final String HOLDER_CONF = "job-info-found/stream_fake_to_console_holder.conf";
    private static final String CONTEXT_PATH = "/seatunnel";

    /** Short so the test can observe state cleanup without waiting for the default minute. */
    private static final long STATE_CLEANUP_DELAY_MS = TimeUnit.SECONDS.toMillis(2);

    /** The smallest positive value the engine accepts for history-job-expire-minutes. */
    private static final int HISTORY_EXPIRE_MINUTES = 1;

    private static final long CLUSTER_READY_TIMEOUT_SECONDS = 60;
    private static final long JOB_STATUS_TIMEOUT_SECONDS = 120;
    private static final long STATE_CLEANUP_TIMEOUT_SECONDS = 30;
    private static final long HISTORY_EXPIRY_TIMEOUT_SECONDS = 150;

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
        seaTunnelConfig.getEngineConfig().getHttpConfig().setContextPath(CONTEXT_PATH);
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
    void testUnknownMarkerAcrossJobLifecycleAndHistoryRetention() throws Exception {
        // A value that no submitted or cleaned-up job can accidentally share.
        long neverSubmittedId =
                9_000_000_000_000_000L + ThreadLocalRandom.current().nextLong(1_000_000L);
        assertUnknown(neverSubmittedId, "before any job has been submitted");

        String holderName = "job-info-holder";
        ClientJobProxy holder = submitJob(HOLDER_CONF, holderName);
        awaitStatus(holder, JobStatus.RUNNING);
        assertKnown(holder.getJobId(), JobStatus.RUNNING, holderName);

        String batchName = "job-info-batch";
        ClientJobProxy batch = submitJob(BATCH_CONF, batchName);
        awaitStatus(batch, JobStatus.FINISHED);
        assertKnown(batch.getJobId(), JobStatus.FINISHED, batchName);

        // The terminal state cleanup removes the active job-info entry after the configured delay.
        // The finished history is a separate retention layer and must still answer for the job.
        Awaitility.await()
                .atMost(STATE_CLEANUP_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertNull(
                                        node.getMap(Constant.IMAP_RUNNING_JOB_INFO)
                                                .get(batch.getJobId()),
                                        "terminal state cleanup must remove the active job-info"
                                                + " entry before the history assertion"));
        Assertions.assertNotNull(
                node.getMap(Constant.IMAP_FINISHED_JOB_STATE).get(batch.getJobId()),
                "the finished job state must still be retained after terminal state cleanup");
        assertKnown(batch.getJobId(), JobStatus.FINISHED, batchName);
        assertKnown(holder.getJobId(), JobStatus.RUNNING, holderName);

        // The happy-path server-module test never waits for a real TTL. Once it elapses the same
        // id must move from the full FINISHED payload to the explicit unknown marker.
        Awaitility.await()
                .atMost(HISTORY_EXPIRY_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                assertUnknown(
                                        batch.getJobId(),
                                        "after the finished-job history TTL elapsed"));

        // History expiry is per id: the live holder and an arbitrary unknown id are unaffected.
        assertKnown(holder.getJobId(), JobStatus.RUNNING, holderName);
        assertUnknown(neverSubmittedId, "after another job's history expired");

        holder.cancelJob();
        awaitStatus(holder, JobStatus.CANCELED);
        assertKnown(holder.getJobId(), JobStatus.CANCELED, holderName);
        assertUnknown(neverSubmittedId, "after the holder was cancelled");
    }

    private ClientJobProxy submitJob(String confFile, String jobName) {
        JobConfig jobConfig = new JobConfig();
        jobConfig.setName(jobName);
        ClientJobExecutionEnvironment executionEnvironment =
                engineClient.createExecutionContext(
                        TestUtils.getResource(confFile), jobConfig, seaTunnelConfig);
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
        return "http://localhost:" + httpPort + CONTEXT_PATH;
    }

    private Map<String, Object> getJobInfo(long jobId) {
        Response response =
                given().get(baseUrl() + RestConstant.REST_URL_JOB_INFO + "/" + jobId)
                        .then()
                        .statusCode(200)
                        .extract()
                        .response();
        return response.jsonPath().getMap("$");
    }

    private void assertUnknown(long jobId, String context) {
        Map<String, Object> body = getJobInfo(jobId);
        Assertions.assertEquals(
                String.valueOf(jobId),
                body.get(RestConstant.JOB_ID),
                "unknown job-id response must echo the requested id " + context);
        Assertions.assertEquals(
                Boolean.FALSE,
                body.get(RestConstant.FOUND),
                "unknown job-id response must carry boolean found=false " + context);
        Assertions.assertFalse(
                body.containsKey(RestConstant.JOB_STATUS),
                "an unknown job must not report a jobStatus " + context);
        Assertions.assertFalse(
                body.containsKey(RestConstant.JOB_NAME),
                "an unknown job must not report a jobName " + context);
        Assertions.assertFalse(
                body.containsKey(RestConstant.METRICS),
                "an unknown job must not report metrics " + context);
        Assertions.assertFalse(
                body.containsKey(RestConstant.JOB_DAG),
                "an unknown job must not report a jobDag " + context);
    }

    private void assertKnown(long jobId, JobStatus expectedStatus, String expectedName) {
        Map<String, Object> body = getJobInfo(jobId);
        Assertions.assertEquals(
                String.valueOf(jobId),
                body.get(RestConstant.JOB_ID),
                "known job-id response must echo the requested id");
        Assertions.assertEquals(
                expectedStatus.name(),
                body.get(RestConstant.JOB_STATUS),
                "known job-id response must report the current job status");
        Assertions.assertEquals(
                expectedName,
                body.get(RestConstant.JOB_NAME),
                "known job-id response must report the submitted job name");
        Assertions.assertFalse(
                body.containsKey(RestConstant.FOUND),
                "known jobs must keep the successful payload shape without a found marker");
        Assertions.assertTrue(
                body.containsKey(RestConstant.METRICS),
                "known job-info response must include metrics");
        Assertions.assertTrue(
                body.containsKey(RestConstant.JOB_DAG),
                "known job-info response must include the job DAG");
    }
}
