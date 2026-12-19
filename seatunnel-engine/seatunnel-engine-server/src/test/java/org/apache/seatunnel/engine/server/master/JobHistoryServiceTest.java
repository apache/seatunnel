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

package org.apache.seatunnel.engine.server.master;

import org.apache.seatunnel.common.utils.JsonUtils;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.common.job.JobStatusData;
import org.apache.seatunnel.engine.common.utils.PassiveCompletableFuture;
import org.apache.seatunnel.engine.core.dag.logical.LogicalDag;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;
import org.apache.seatunnel.engine.server.AbstractSeaTunnelServerTest;
import org.apache.seatunnel.engine.server.TestUtils;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.mockito.Mockito;

import com.hazelcast.internal.serialization.Data;
import com.hazelcast.map.IMap;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

import static org.awaitility.Awaitility.await;

@DisabledOnOs(OS.WINDOWS)
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class JobHistoryServiceTest extends AbstractSeaTunnelServerTest {

    private static final Long JOB_1 = System.currentTimeMillis() + 1L;
    private static final Long JOB_2 = System.currentTimeMillis() + 2L;
    private static final Long JOB_3 = System.currentTimeMillis() + 3L;

    /**
     * Exercises real Hazelcast predicate/paging, the finish-time boundary and overflow signal.
     * Non-Comparable history values require key paging, while future and missing finish times must
     * be excluded.
     */
    @Test
    void testJobStatusMetricsBoundsTerminalHistory() {
        IMap<Long, JobHistoryService.JobState> states =
                nodeEngine.getHazelcastInstance().getMap("telemetry-terminal-state-test");
        long cutoff = System.currentTimeMillis() - 1000;
        states.put(
                1L,
                new JobHistoryService.JobState(
                        1L, "old", JobStatus.FAILED, cutoff - 100, null, cutoff - 1, null, null));
        states.put(
                2L,
                new JobHistoryService.JobState(
                        2L, "same-name", JobStatus.FAILED, cutoff - 50, null, cutoff, null, null));
        states.put(
                3L,
                new JobHistoryService.JobState(
                        3L, "same-name", JobStatus.FINISHED, cutoff, null, cutoff + 1, null, null));
        states.put(
                4L,
                new JobHistoryService.JobState(
                        4L, "future", JobStatus.FAILED, cutoff, null, cutoff + 3, null, null));
        states.put(
                5L,
                new JobHistoryService.JobState(
                        5L, "missing-finish", JobStatus.FAILED, cutoff, null, null, null, null));
        Map<Long, JobMaster> owned = new HashMap<>();
        try (JobHistoryService history =
                new JobHistoryService(
                        nodeEngine,
                        nodeEngine.getHazelcastInstance().getMap("telemetry-running-state-test"),
                        LOGGER,
                        Collections.emptyMap(),
                        owned,
                        states,
                        nodeEngine.getHazelcastInstance().getMap("telemetry-finished-metrics-test"),
                        nodeEngine.getHazelcastInstance().getMap("telemetry-finished-dag-test"),
                        10)) {
            JobHistoryService.JobStatusMetrics complete =
                    history.getJobStatusMetrics(cutoff, cutoff + 2, 2);
            Assertions.assertFalse(complete.isTerminalJobsTruncated());
            Assertions.assertEquals(2, complete.getJobs().size());
            Assertions.assertEquals(2L, complete.getJobs().get(0).getJobId().longValue());
            Assertions.assertEquals(JobStatus.FAILED, complete.getJobs().get(0).getJobStatus());
            Assertions.assertEquals(3L, complete.getJobs().get(1).getJobId().longValue());
            Assertions.assertEquals(JobStatus.FINISHED, complete.getJobs().get(1).getJobStatus());
            JobHistoryService.JobStatusMetrics limited =
                    history.getJobStatusMetrics(cutoff, cutoff + 2, 1);
            Assertions.assertTrue(limited.isTerminalJobsTruncated());
            Assertions.assertEquals(1, limited.getJobs().size());
            Assertions.assertEquals(2L, limited.getJobs().get(0).getJobId().longValue());
            Assertions.assertEquals(5, states.size(), "Telemetry must not mutate REST history");

            // Delayed cleanup can keep terminal masters in the live map before archival.
            // Those records must share the same window and cap as distributed history.
            JobMaster terminalMaster = Mockito.mock(JobMaster.class);
            JobImmutableInformation information = Mockito.mock(JobImmutableInformation.class);
            Mockito.when(information.getJobId()).thenReturn(8L);
            Mockito.when(information.getJobName()).thenReturn("owned-terminal");
            Mockito.when(terminalMaster.getJobImmutableInformation()).thenReturn(information);
            Mockito.when(terminalMaster.getJobStatus()).thenReturn(JobStatus.FAILED);
            Mockito.when(terminalMaster.getStateTimestamp(JobStatus.FAILED)).thenReturn(cutoff + 1);
            owned.put(8L, terminalMaster);
            JobHistoryService.JobStatusMetrics ownedOverflow =
                    history.getJobStatusMetrics(cutoff, cutoff + 2, 2);
            Assertions.assertTrue(ownedOverflow.isTerminalJobsTruncated());
            Assertions.assertEquals(2, ownedOverflow.getJobs().size());
            Assertions.assertEquals(8L, ownedOverflow.getJobs().get(0).getJobId().longValue());
            for (Long finished : new Long[] {cutoff - 1, cutoff + 3, null}) {
                Mockito.when(terminalMaster.getStateTimestamp(JobStatus.FAILED))
                        .thenReturn(finished);
                JobHistoryService.JobStatusMetrics expiredOwner =
                        history.getJobStatusMetrics(cutoff, cutoff + 2, 2);
                Assertions.assertFalse(expiredOwner.isTerminalJobsTruncated());
                Assertions.assertEquals(2, expiredOwner.getJobs().size());
                Assertions.assertEquals(2L, expiredOwner.getJobs().get(0).getJobId().longValue());
            }
        }
    }

    @Test
    public void testlistJobState() throws Exception {
        startJob(JOB_1, "fake_to_console.conf");

        // waiting for JOB_1 status turn to RUNNING
        await().atMost(60000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            List<JobStatusData> jobStatusData = listJob();
                            Optional<JobStatusData> job =
                                    jobStatusData.stream()
                                            .filter(jobStatus -> jobStatus.getJobId().equals(JOB_1))
                                            .findFirst();
                            Assertions.assertTrue(job.isPresent());
                            Assertions.assertEquals(JobStatus.RUNNING, job.get().getJobStatus());
                            Assertions.assertEquals("Test", job.get().getJobName());
                            Assertions.assertNotNull(job.get().getStartTime());
                            Assertions.assertNotNull(
                                    job.get().getStartTime() > job.get().getSubmitTime());
                        });

        // waiting for JOB_1 status turn to FINISHED
        await().atMost(60000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            List<JobStatusData> jobStatusData = listJob();
                            Optional<JobStatusData> job =
                                    jobStatusData.stream()
                                            .filter(jobStatus -> jobStatus.getJobId().equals(JOB_1))
                                            .findFirst();
                            Assertions.assertTrue(job.isPresent());
                            Assertions.assertEquals(JobStatus.FINISHED, job.get().getJobStatus());
                            Assertions.assertEquals("Test", job.get().getJobName());
                            Assertions.assertNotNull(job.get().getStartTime());
                            Assertions.assertNotNull(job.get().getFinishTime());
                            Assertions.assertNotNull(
                                    job.get().getFinishTime() > job.get().getStartTime());
                        });

        startJob(JOB_2, "fake_to_console.conf");
        // waiting for JOB_2 status turn to FINISHED and JOB_2 status turn to RUNNING
        await().atMost(60000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            List<JobStatusData> jobStatusData = listJob();
                            Optional<JobStatusData> job1 =
                                    jobStatusData.stream()
                                            .filter(jobStatus -> jobStatus.getJobId().equals(JOB_1))
                                            .findFirst();
                            Assertions.assertTrue(job1.isPresent());
                            Assertions.assertEquals(JobStatus.FINISHED, job1.get().getJobStatus());
                            Assertions.assertEquals("Test", job1.get().getJobName());
                            Assertions.assertNotNull(job1.get().getStartTime());
                            Assertions.assertNotNull(job1.get().getFinishTime());
                            Optional<JobStatusData> job2 =
                                    jobStatusData.stream()
                                            .filter(jobStatus -> jobStatus.getJobId().equals(JOB_2))
                                            .findFirst();
                            Assertions.assertTrue(job2.isPresent());
                            Assertions.assertEquals(JobStatus.RUNNING, job2.get().getJobStatus());
                            Assertions.assertEquals("Test", job2.get().getJobName());
                            Assertions.assertNotNull(job2.get().getStartTime());
                            Assertions.assertNotNull(
                                    job2.get().getStartTime() > job2.get().getSubmitTime());
                        });
    }

    @Test
    public void testGetJobStatus() throws Exception {
        startJob(JOB_3, "fake_to_console.conf");
        // waiting for JOB_3 status turn to RUNNING
        await().atMost(60000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertTrue(
                                        server.getCoordinatorService()
                                                        .getJobHistoryService()
                                                        .getJobDetailStateAsString(JOB_3)
                                                        .contains("TaskGroupLocation")
                                                && server.getCoordinatorService()
                                                        .getJobHistoryService()
                                                        .getJobDetailStateAsString(JOB_3)
                                                        .contains("RUNNING")));

        // waiting for job1 status turn to FINISHED
        await().atMost(60000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertTrue(
                                        server.getCoordinatorService()
                                                        .getJobHistoryService()
                                                        .getJobDetailStateAsString(JOB_3)
                                                        .contains("TaskGroupLocation")
                                                && server.getCoordinatorService()
                                                        .getJobHistoryService()
                                                        .getJobDetailStateAsString(JOB_3)
                                                        .contains("FINISHED")));
    }

    @Test
    void testFinishedJobCountsMatchHistory() {
        long jobId = System.currentTimeMillis() + 10L;
        startJob(jobId, "fake_to_console.conf");
        await().atMost(60, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            long listed =
                                    listJob().stream()
                                            .filter(job -> job.getJobStatus() == JobStatus.FINISHED)
                                            .count();
                            Assertions.assertEquals(
                                    JobStatus.FINISHED,
                                    server.getCoordinatorService()
                                            .getJobHistoryService()
                                            .getJobDetailState(jobId)
                                            .getJobStatus());
                            Assertions.assertEquals(
                                    listed,
                                    server.getCoordinatorService()
                                            .getJobCountMetrics()
                                            .getFinishedJobCount());
                        });
    }

    private void startJob(Long jobid, String path) {
        LogicalDag testLogicalDag = TestUtils.createTestLogicalPlan(path, jobid.toString(), jobid);

        JobImmutableInformation jobImmutableInformation =
                new JobImmutableInformation(
                        jobid,
                        "Test",
                        nodeEngine.getSerializationService(),
                        testLogicalDag,
                        Collections.emptyList(),
                        Collections.emptyList());

        Data data = nodeEngine.getSerializationService().toData(jobImmutableInformation);

        PassiveCompletableFuture<Void> voidPassiveCompletableFuture =
                server.getCoordinatorService()
                        .submitJob(jobid, data, jobImmutableInformation.isStartWithSavePoint());
        voidPassiveCompletableFuture.join();
    }

    private List<JobStatusData> listJob() {
        String listAllJob = server.getCoordinatorService().getJobHistoryService().listAllJob();
        return JsonUtils.toList(listAllJob, JobStatusData.class);
    }
}
