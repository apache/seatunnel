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

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;

import org.apache.seatunnel.common.config.Common;
import org.apache.seatunnel.common.config.DeployMode;
import org.apache.seatunnel.engine.client.SeaTunnelClient;
import org.apache.seatunnel.engine.client.job.ClientJobExecutionEnvironment;
import org.apache.seatunnel.engine.client.job.ClientJobProxy;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.e2e.restoremetrics.RestoreMetricsProbe;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;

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
import java.util.concurrent.TimeUnit;

/**
 * Guards the runtime metrics of a pipeline that the engine restored after a task failure.
 *
 * <p>A restored pipeline reuses the task group locations of the failed attempt, and the worker
 * keeps serving metrics for those locations until the failed attempt's task-group contexts are
 * cleaned. If the metrics are not cleared before the replacement attempt is deployed, the restored
 * pipeline reports the failed attempt's counters and keeps counting from them: a source that read
 * 20 rows in the failed attempt keeps reporting 20+ rows even though the new attempt has only just
 * started. That is silently wrong - the job itself stays {@code RUNNING}, every request succeeds,
 * and only the numbers are inflated - so it cannot be caught from the job status.
 *
 * <p>The test makes the failure and the observation deterministic: the probe sink fails once after
 * a fixed number of rows and then paces every later write, so the written-row metric of the
 * restored attempt can be sampled while it is still small.
 */
@Slf4j
public class RestoreMetricsResetIT {

    private static final String CLUSTER_NAME = "RestoreMetricsResetIT";
    private static final String JOB_FILE =
            "restore-metrics/stream_fake_to_restore_metrics_probe.conf";
    private static final String SINK_LABEL = "restore_metrics_probe";
    private static final int FAIL_AFTER_ROWS = 20;
    private static final long SAMPLE_INTERVAL_MS = 50L;
    private static final long OBSERVATION_TIMEOUT_MS = TimeUnit.MINUTES.toMillis(3);

    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    private HazelcastInstanceImpl node;
    private SeaTunnelClient engineClient;
    private SeaTunnelConfig seaTunnelConfig;
    private ClientJobProxy jobProxy;

    @BeforeEach
    void setUp() {
        RestoreMetricsProbe.reset();
        String testClusterName = TestUtils.getClusterName(CLUSTER_NAME);
        seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        seaTunnelConfig.getHazelcastConfig().setClusterName(testClusterName);
        node = SeaTunnelServerStarter.createHazelcastInstance(seaTunnelConfig);

        Common.setDeployMode(DeployMode.CLIENT);
        ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
        clientConfig.setClusterName(testClusterName);
        engineClient = new SeaTunnelClient(clientConfig);
    }

    @AfterEach
    void tearDown() {
        try {
            if (jobProxy != null && !jobProxy.getJobStatus().isEndState()) {
                engineClient.getJobClient().cancelJob(jobProxy.getJobId());
            }
        } catch (Exception e) {
            log.warn("Failed to cancel the probe job: {}", e.getMessage());
        }
        if (engineClient != null) {
            engineClient.close();
        }
        if (node != null) {
            node.shutdown();
        }
    }

    @Test
    void testRestoredPipelineDoesNotKeepTheFailedAttemptMetrics() throws Exception {
        RestoreMetricsProbe.SinkState probe = RestoreMetricsProbe.of(SINK_LABEL);

        jobProxy = submitJob();
        Awaitility.await()
                .atMost(2, TimeUnit.MINUTES)
                .untilAsserted(
                        () -> Assertions.assertEquals(JobStatus.RUNNING, jobProxy.getJobStatus()));

        Awaitility.await()
                .atMost(2, TimeUnit.MINUTES)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        1,
                                        probe.failedAttemptCount(),
                                        "The probe sink must have failed the first attempt once"));

        // The first attempt failed; the engine now restores the pipeline. Sample the
        // written-row metric of the restored attempt from the moment its sink writer is
        // deployed until it has grown past the failure point.
        List<Long> samples = new ArrayList<>();
        long minWrittenAfterRestore = Long.MAX_VALUE;
        long maxWrittenAfterRestore = -1L;
        long deadline = System.currentTimeMillis() + OBSERVATION_TIMEOUT_MS;
        while (System.currentTimeMillis() < deadline) {
            if (probe.writerOpenCount() >= 2) {
                long writtenRows = readSinkWriteCount();
                if (writtenRows >= 0) {
                    samples.add(writtenRows);
                    minWrittenAfterRestore = Math.min(minWrittenAfterRestore, writtenRows);
                    maxWrittenAfterRestore = Math.max(maxWrittenAfterRestore, writtenRows);
                    if (minWrittenAfterRestore <= FAIL_AFTER_ROWS / 2
                            && maxWrittenAfterRestore > FAIL_AFTER_ROWS) {
                        break;
                    }
                }
            }
            Thread.sleep(SAMPLE_INTERVAL_MS);
        }

        Assertions.assertTrue(
                probe.writerOpenCount() >= 2,
                String.format(
                        "The pipeline must have been restored after the task failure, but only %s "
                                + "sink writer(s) were deployed",
                        probe.writerOpenCount()));
        Assertions.assertEquals(
                JobStatus.RUNNING,
                jobProxy.getJobStatus(),
                "The job must stay RUNNING while the restored pipeline is writing");
        Assertions.assertTrue(
                minWrittenAfterRestore <= FAIL_AFTER_ROWS / 2,
                String.format(
                        "The metrics of the restored pipeline must start from the new attempt, but "
                                + "the lowest written-row count observed after the restore was %s "
                                + "(the failed attempt wrote %s rows before failing). "
                                + "Samples: %s",
                        minWrittenAfterRestore, FAIL_AFTER_ROWS, describe(samples)));
        Assertions.assertTrue(
                maxWrittenAfterRestore > FAIL_AFTER_ROWS,
                String.format(
                        "The restored pipeline must make progress past the failed attempt's rows, "
                                + "but the highest written-row count observed was %s. Samples: %s",
                        maxWrittenAfterRestore, describe(samples)));
    }

    private ClientJobProxy submitJob() throws Exception {
        JobConfig jobConfig = new JobConfig();
        jobConfig.setName("restore_metrics_reset");
        ClientJobExecutionEnvironment jobExecutionEnv =
                engineClient.createExecutionContext(
                        TestUtils.getResource(JOB_FILE), jobConfig, seaTunnelConfig);
        return jobExecutionEnv.execute();
    }

    /**
     * Reads the written-row metric of the job.
     *
     * @return the sum of the {@code SinkWriteCount} measurements, or -1 when the engine has no
     *     measurement for the job right now
     */
    private long readSinkWriteCount() {
        String metrics;
        try {
            metrics = engineClient.getJobClient().getJobMetrics(jobProxy.getJobId());
        } catch (Exception e) {
            log.warn("Failed to read the job metrics: {}", e.getMessage());
            return -1L;
        }
        if (metrics == null || metrics.isEmpty()) {
            return -1L;
        }
        try {
            JsonNode measurements = OBJECT_MAPPER.readTree(metrics).get("SinkWriteCount");
            if (measurements == null || !measurements.isArray() || measurements.size() == 0) {
                return -1L;
            }
            long total = 0L;
            for (JsonNode measurement : measurements) {
                JsonNode value = measurement.get("value");
                if (value == null) {
                    return -1L;
                }
                total += value.asLong();
            }
            return total;
        } catch (Exception e) {
            log.warn("Failed to parse the job metrics: {}", e.getMessage());
            return -1L;
        }
    }

    /** Keeps failure messages readable while still showing the observed trajectory. */
    private static String describe(List<Long> samples) {
        int edge = 8;
        if (samples.size() <= edge * 2) {
            return String.format("%s (%s samples)", samples, samples.size());
        }
        return String.format(
                "%s ... %s (%s samples)",
                samples.subList(0, edge),
                samples.subList(samples.size() - edge, samples.size()),
                samples.size());
    }
}
