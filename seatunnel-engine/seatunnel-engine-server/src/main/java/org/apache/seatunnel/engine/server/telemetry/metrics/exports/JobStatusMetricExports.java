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

package org.apache.seatunnel.engine.server.telemetry.metrics.exports;

import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.common.job.JobStatusData;
import org.apache.seatunnel.engine.server.CoordinatorService;
import org.apache.seatunnel.engine.server.master.JobHistoryService;
import org.apache.seatunnel.engine.server.master.JobHistoryService.JobStatusMetrics;
import org.apache.seatunnel.engine.server.telemetry.metrics.AbstractCollector;

import com.hazelcast.instance.impl.Node;
import io.prometheus.client.Collector;
import io.prometheus.client.GaugeMetricFamily;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Opt-in per-submission state, independent of the aggregate job_count history contract. Recent
 * terminal records have an explicit window and cap; job names are display labels only.
 */
public class JobStatusMetricExports extends AbstractCollector implements Collector.Describable {

    // Keep history series independent of the potentially much longer REST history retention.
    private static final long TERMINAL_WINDOW_MILLIS = TimeUnit.MINUTES.toMillis(5);
    private static final int MAX_TERMINAL_JOBS = 1000;

    public JobStatusMetricExports(Node node) {
        super(node);
    }

    /**
     * Never run the distributed terminal-history query from CollectorRegistry.register(). Explicit
     * descriptions reserve names even while collection is disabled or the master is unready.
     */
    @Override
    public List<MetricFamilySamples> describe() {
        return Arrays.asList(
                new MetricFamilySamples(
                        "seatunnel_job_status",
                        Type.GAUGE,
                        "Job status code; see the telemetry status code table",
                        Collections.emptyList()),
                new MetricFamilySamples(
                        "seatunnel_job_submit_time_seconds",
                        Type.GAUGE,
                        "Job submission Unix time in seconds",
                        Collections.emptyList()),
                new MetricFamilySamples(
                        "seatunnel_job_terminal_metrics_truncated",
                        Type.GAUGE,
                        "Whether recent terminal job metrics exceeded their 1000-record limit",
                        Collections.emptyList()));
    }

    /**
     * Exports fresh values only from an active coordinator, with no cross-scrape job cache.
     * Retained records are selected by the current time window on every scrape.
     */
    @Override
    public List<MetricFamilySamples> collect() {
        List<MetricFamilySamples> samples = new ArrayList<>();
        if (!isMaster()
                || !isCoordinatorReady()
                || !getServer()
                        .getSeaTunnelConfig()
                        .getEngineConfig()
                        .getTelemetryConfig()
                        .getMetric()
                        .isJobStatusEnabled()) {
            return samples;
        }
        CoordinatorService coordinator = getReadyCoordinatorService();
        if (coordinator == null) {
            return samples;
        }
        JobHistoryService history = coordinator.getJobHistoryService();
        if (history == null) {
            return samples;
        }
        long now = System.currentTimeMillis();
        JobStatusMetrics snapshot =
                history.getJobStatusMetrics(now - TERMINAL_WINDOW_MILLIS, now, MAX_TERMINAL_JOBS);
        GaugeMetricFamily status =
                new GaugeMetricFamily(
                        "seatunnel_job_status",
                        "Job status code; see the telemetry status code table",
                        clusterLabelNames("job_id", "job_name"));
        GaugeMetricFamily submitted =
                new GaugeMetricFamily(
                        "seatunnel_job_submit_time_seconds",
                        "Job submission Unix time in seconds",
                        clusterLabelNames("job_id", "job_name"));
        for (JobStatusData job : snapshot.getJobs()) {
            List<String> labels =
                    labelValues(
                            String.valueOf(job.getJobId()),
                            job.getJobName() == null ? "" : job.getJobName());
            status.addMetric(labels, statusCode(job.getJobStatus()));
            submitted.addMetric(labels, job.getSubmitTime() / 1000.0);
        }
        samples.add(status);
        samples.add(submitted);
        GaugeMetricFamily truncated =
                new GaugeMetricFamily(
                        "seatunnel_job_terminal_metrics_truncated",
                        "Whether recent terminal job metrics exceeded their 1000-record limit",
                        clusterLabelNames());
        truncated.addMetric(labelValues(), snapshot.isTerminalJobsTruncated() ? 1 : 0);
        samples.add(truncated);
        return isMaster() && isCoordinatorReady() ? samples : new ArrayList<>();
    }

    /**
     * Stable wire values deliberately do not depend on enum ordinal or declaration order. Adding an
     * engine state must not silently change codes used by existing alert rules.
     */
    private int statusCode(JobStatus status) {
        if (status == null) {
            return 0;
        }
        switch (status) {
            case INITIALIZING:
                return 1;
            case CREATED:
                return 2;
            case PENDING:
                return 3;
            case SCHEDULED:
                return 4;
            case RUNNING:
                return 5;
            case FAILING:
                return 6;
            case FAILED:
                return 7;
            case DOING_SAVEPOINT:
                return 8;
            case SAVEPOINT_DONE:
                return 9;
            case CANCELING:
                return 10;
            case CANCELED:
                return 11;
            case FINISHED:
                return 12;
            default:
                return 0;
        }
    }
}
