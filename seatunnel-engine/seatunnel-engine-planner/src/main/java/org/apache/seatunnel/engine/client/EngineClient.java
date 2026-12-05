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
    interface Jobs {
        String listJobStatus(boolean format);

        String getRunningJobMetrics();

        String getJobDetailStatus(Long jobId);

        String getJobMetrics(Long jobId);

        void cancelJob(Long jobId);

        void cancelJob(Long jobId, boolean force);

        void savePointJob(Long jobId);

        CheckpointOverview getCheckpointOverview(Long jobId);

        List<CheckpointHistoryEntry> getCheckpointHistory(
                Long jobId, Integer pipelineId, int limit, CheckpointStatus status);
    }

    interface SubmittedJob extends Job {
        JobResult getJobResultCache();
    }

    interface MetricsSummary {
        long getSourceReadCount();

        long getSinkWriteCount();

        long getSinkCommittedCount();
    }

    Jobs getJobClient();

    SubmittedJob submit(
            String path,
            List<String> variables,
            JobSettings settings,
            MemberConfiguration configuration,
            RestoreMode mode,
            Long sourceJobId,
            Long jobId)
            throws ExecutionException, InterruptedException;

    MetricsSummary getJobMetricsSummary(Long jobId);

    Runnable metricsReporter(long jobId);

    Runnable statusReporter(long jobId);

    @Override
    void close();
}
