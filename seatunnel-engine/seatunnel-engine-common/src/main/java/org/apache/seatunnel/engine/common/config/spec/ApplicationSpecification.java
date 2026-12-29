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

package org.apache.seatunnel.engine.common.config.spec;

import org.apache.seatunnel.engine.common.config.server.ApplicationOptions;

import lombok.Builder;
import lombok.Getter;

import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * Immutable, platform-independent settings for one application and its native jobs.
 *
 * <p>The submitter resolves these fields once. The platform carries them to the master, which
 * injects the specification into the job runner and resource manager. This object contains no
 * original file paths, platform options, configuration lookup or process lifecycle logic.
 */
@Getter
public final class ApplicationSpecification {
    private final String name;
    /** All submitted jobs, or only the additions when resuming an application. */
    private final List<JobSpecification> jobs;

    private final String restoreApplicationId;
    /** Fixed application capacity; this is not an autoscaling policy. */
    private final int workerCount;

    private final WorkerSpecification workerSpecification;
    private final int masterMemoryMb;
    private final int masterCpuCores;
    private final int masterPort;
    private final long startupTimeoutMillis;

    /**
     * Validates resolved application settings without reading configuration or allocating
     * resources.
     */
    public ApplicationSpecification(
            String name,
            String jobConfig,
            long jobId,
            Long restoreJobId,
            int workerCount,
            WorkerSpecification workerSpecification,
            int masterMemoryMb,
            int masterCpuCores,
            int masterPort,
            long startupTimeoutMillis) {
        this(
                name,
                List.of(new JobSpecification(jobId, jobConfig, restoreJobId)),
                null,
                workerCount,
                workerSpecification,
                masterMemoryMb,
                masterCpuCores,
                masterPort,
                startupTimeoutMillis);
    }

    /** Adapts the original single-job builder at the API boundary. */
    @Builder
    private static ApplicationSpecification create(
            String name,
            String jobConfig,
            long jobId,
            Long restoreJobId,
            List<JobSpecification> jobs,
            String restoreApplicationId,
            int workerCount,
            WorkerSpecification workerSpecification,
            int masterMemoryMb,
            int masterCpuCores,
            int masterPort,
            long startupTimeoutMillis) {
        if (jobs == null) {
            jobs = List.of(new JobSpecification(jobId, jobConfig, restoreJobId));
        } else if (jobId != 0 || jobConfig != null || restoreJobId != null) {
            throw new IllegalArgumentException(
                    "Cannot combine jobs with single-job builder fields");
        }
        return new ApplicationSpecification(
                name,
                jobs,
                restoreApplicationId,
                workerCount,
                workerSpecification,
                masterMemoryMb,
                masterCpuCores,
                masterPort,
                startupTimeoutMillis);
    }

    private ApplicationSpecification(
            String name,
            List<JobSpecification> jobs,
            String restoreApplicationId,
            int workerCount,
            WorkerSpecification workerSpecification,
            int masterMemoryMb,
            int masterCpuCores,
            int masterPort,
            long startupTimeoutMillis) {
        if (name == null || name.trim().isEmpty()) {
            throw new IllegalArgumentException("Application name must not be empty");
        }
        if (restoreApplicationId != null && restoreApplicationId.isBlank()) {
            throw new IllegalArgumentException("--restore-application-id must not be blank");
        }
        if (jobs.isEmpty() && restoreApplicationId == null) {
            throw new IllegalArgumentException(
                    "An application needs at least one job or a restore source");
        }
        this.jobs = List.copyOf(jobs);
        this.restoreApplicationId = restoreApplicationId;
        validateJobs(this.jobs);
        if (workerCount <= 0) {
            throw new IllegalArgumentException(
                    ApplicationOptions.WORKER_COUNT.key() + " must be positive");
        }
        if (startupTimeoutMillis <= 0 || masterMemoryMb <= 0 || masterCpuCores <= 0) {
            throw new IllegalArgumentException(
                    "Application startup timeout and master resources must be positive");
        }
        if (masterPort < 1 || masterPort > 65535) {
            throw new IllegalArgumentException(
                    ApplicationOptions.MASTER_PORT.key() + " must be between 1 and 65535");
        }
        this.name = name;
        this.workerCount = workerCount;
        this.workerSpecification =
                Objects.requireNonNull(workerSpecification, "workerSpecification");
        this.masterMemoryMb = masterMemoryMb;
        this.masterCpuCores = masterCpuCores;
        this.masterPort = masterPort;
        this.startupTimeoutMillis = startupTimeoutMillis;
    }

    /** A destination must never overwrite another job's checkpoint source. */
    private static void validateJobs(List<JobSpecification> jobs) {
        Set<Long> ids = new HashSet<>();
        for (JobSpecification job : jobs) {
            if (!ids.add(job.getJobId())) {
                throw new IllegalArgumentException(
                        "Duplicate application job ID: " + job.getJobId());
            }
        }
        for (JobSpecification job : jobs) {
            if (ids.contains(job.getRestoreJobId())) {
                throw new IllegalArgumentException(
                        "A restore source is also a submitted job ID: " + job.getRestoreJobId());
            }
        }
    }

    private JobSpecification singleJob() {
        if (jobs.size() != 1 || restoreApplicationId != null) {
            throw new IllegalStateException(
                    "Use getJobs() for an application with multiple jobs or a restore source");
        }
        return jobs.get(0);
    }

    public String getJobConfig() {
        return singleJob().getJobConfig();
    }

    public long getJobId() {
        return singleJob().getJobId();
    }

    public Long getRestoreJobId() {
        return singleJob().getRestoreJobId();
    }

    public static class ApplicationSpecificationBuilder {
        /** Replace all jobs, including a single job copied by toBuilder(). */
        public ApplicationSpecificationBuilder jobs(List<JobSpecification> jobs) {
            this.jobs = Objects.requireNonNull(jobs, "jobs");
            this.jobConfig = null;
            this.jobId = 0;
            this.restoreJobId = null;
            return this;
        }
    }

    /** Retains the original single-job builder contract including toBuilder().jobConfig(...). */
    public ApplicationSpecificationBuilder toBuilder() {
        ApplicationSpecificationBuilder builder =
                builder()
                        .name(name)
                        .workerCount(workerCount)
                        .workerSpecification(workerSpecification)
                        .masterMemoryMb(masterMemoryMb)
                        .masterCpuCores(masterCpuCores)
                        .masterPort(masterPort)
                        .startupTimeoutMillis(startupTimeoutMillis);
        if (jobs.size() == 1 && restoreApplicationId == null) {
            return builder.jobId(getJobId())
                    .jobConfig(getJobConfig())
                    .restoreJobId(getRestoreJobId());
        }
        return builder.jobs(jobs).restoreApplicationId(restoreApplicationId);
    }
}
