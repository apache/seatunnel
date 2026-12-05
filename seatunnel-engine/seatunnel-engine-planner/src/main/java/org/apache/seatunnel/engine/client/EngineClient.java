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

package org.apache.seatunnel.engine.client;

import org.apache.seatunnel.engine.common.config.JobSettings;
import org.apache.seatunnel.engine.common.config.MemberConfiguration;
import org.apache.seatunnel.engine.common.job.JobResult;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointHistoryEntry;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointOverview;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointStatus;
import org.apache.seatunnel.engine.core.job.Job;
import org.apache.seatunnel.engine.core.job.RestoreMode;

import java.util.List;
import java.util.concurrent.ExecutionException;

/** Engine client operations consumed by the job CLI and application launchers. */
public interface EngineClient extends AutoCloseable {
    /**
     * Job management and observation through a connected engine client. Job IDs refer to the
     * connected cluster.
     */
    interface Jobs {
        /**
         * Lists job statuses using CLI formatting when requested.
         *
         * @param format whether to format the response for display
         */
        String listJobStatus(boolean format);

        /** Returns the cluster's metrics response for currently running jobs. */
        String getRunningJobMetrics();

        /** Returns the detailed status response for the identified job. */
        String getJobDetailStatus(Long jobId);

        /** Returns the serialized metrics response for the identified job. */
        String getJobMetrics(Long jobId);

        /** Requests cancellation using the engine's normal shutdown path. */
        void cancelJob(Long jobId);

        /**
         * Requests cancellation, optionally forcing the job to stop.
         *
         * @param force whether to use forced cancellation
         */
        void cancelJob(Long jobId, boolean force);

        /**
         * Requests the final savepoint for the job. A successful savepoint stops execution with its
         * state available for restore.
         */
        void savePointJob(Long jobId);

        /**
         * Returns the retained checkpoint monitoring overview for this job, or null when none is
         * available.
         */
        CheckpointOverview getCheckpointOverview(Long jobId);

        /**
         * Returns retained entries in descending trigger time, up to the requested limit. A null
         * pipeline or status includes all values of that field.
         */
        List<CheckpointHistoryEntry> getCheckpointHistory(
                Long jobId, Integer pipelineId, int limit, CheckpointStatus status);
    }

    /**
     * Handle for an accepted submission. It provides the job ID, completion operations and the most
     * recently cached result.
     */
    interface SubmittedJob extends Job {
        /**
         * Returns the result already observed by this handle, or null if it has not observed
         * completion.
         */
        JobResult getJobResultCache();
    }

    /**
     * Record counts reported by sources and sinks for a job. Written records can still be awaiting
     * a sink commit.
     */
    interface MetricsSummary {
        /** Returns the number of records reported as read by sources. */
        long getSourceReadCount();

        /** Returns the number of records reported as written by sinks. */
        long getSinkWriteCount();

        /** Returns the number of records reported as committed by sinks. */
        long getSinkCommittedCount();
    }

    /** Returns the job-control operations for this client connection. */
    Jobs getJobClient();

    /**
     * Plans and submits a job from the given configuration file and substitutions. The returned
     * handle can be used to wait for the job to finish.
     *
     * @param sourceJobId job whose state is used when restoring from a checkpoint
     * @param jobId requested submission ID, or null to allocate one
     * @throws ExecutionException if submission fails asynchronously
     * @throws InterruptedException if interrupted while waiting for submission
     */
    SubmittedJob submit(
            String path,
            List<String> variables,
            JobSettings settings,
            MemberConfiguration configuration,
            RestoreMode mode,
            Long sourceJobId,
            Long jobId)
            throws ExecutionException, InterruptedException;

    /** Returns the source, written and committed record counts reported for the job. */
    MetricsSummary getJobMetricsSummary(Long jobId);

    /** Creates a reporting task for this job. The caller controls when it runs. */
    Runnable metricsReporter(long jobId);

    /** Creates a task that reports the status of this job when invoked. */
    Runnable statusReporter(long jobId);

    /**
     * Releases this client's connections and local resources. Submitted jobs have their own cluster
     * lifecycle.
     */
    @Override
    void close();
}
