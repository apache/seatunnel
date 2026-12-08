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

import org.apache.seatunnel.engine.client.job.ClientJobExecutionEnvironment;
import org.apache.seatunnel.engine.client.job.JobClient;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;

import lombok.NonNull;

import java.util.List;

/**
 * The 3.1 client entry points for creating or restoring a job execution environment. Creating an
 * environment prepares the submission. The environment performs execution separately.
 */
public interface SeaTunnelClientInstance {

    /**
     * Prepares a new submission from a job configuration file using the supplied engine settings.
     */
    ClientJobExecutionEnvironment createExecutionContext(
            @NonNull String filePath,
            @NonNull JobConfig config,
            @NonNull SeaTunnelConfig seaTunnelConfig);

    /**
     * Prepares a new submission after applying the command-line variables to the job configuration.
     */
    ClientJobExecutionEnvironment createExecutionContext(
            @NonNull String filePath,
            List<String> variables,
            @NonNull JobConfig config,
            @NonNull SeaTunnelConfig seaTunnelConfig);

    /** Prepares a new submission with an optional requested job ID and configuration variables. */
    ClientJobExecutionEnvironment createExecutionContext(
            @NonNull String filePath,
            List<String> variables,
            @NonNull JobConfig config,
            @NonNull SeaTunnelConfig seaTunnelConfig,
            Long jobId);

    /** Prepares a submission that resumes the specified job from its savepoint. */
    ClientJobExecutionEnvironment restoreExecutionContext(
            @NonNull String filePath,
            @NonNull JobConfig config,
            @NonNull SeaTunnelConfig seaTunnelConfig,
            @NonNull Long jobId);

    /** Prepares a savepoint restore with configuration variables for the supplied job ID. */
    ClientJobExecutionEnvironment restoreExecutionContext(
            @NonNull String filePath,
            List<String> variables,
            @NonNull JobConfig config,
            @NonNull SeaTunnelConfig seaTunnelConfig,
            @NonNull Long jobId);

    /**
     * Prepares a submission that reads checkpoints from sourceJobId. The optional jobId identifies
     * the new submission.
     */
    ClientJobExecutionEnvironment restoreFromCheckpointExecutionContext(
            @NonNull String filePath,
            List<String> variables,
            @NonNull JobConfig config,
            @NonNull SeaTunnelConfig seaTunnelConfig,
            @NonNull Long sourceJobId,
            Long jobId);

    /** Returns the job-management client for this connection. */
    JobClient createJobClient();

    /** Releases the resources owned by this client instance. */
    void close();
}
