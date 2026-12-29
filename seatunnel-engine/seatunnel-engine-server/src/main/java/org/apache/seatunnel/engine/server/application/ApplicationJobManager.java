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

package org.apache.seatunnel.engine.server.application;

import org.apache.seatunnel.shade.com.google.common.util.concurrent.ThreadFactoryBuilder;
import org.apache.seatunnel.shade.com.typesafe.config.Config;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigFactory;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigParseOptions;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigSyntax;

import org.apache.seatunnel.api.options.EnvCommonOptions;
import org.apache.seatunnel.common.utils.ExceptionUtils;
import org.apache.seatunnel.core.starter.utils.ConfigShadeUtils;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.spec.ApplicationSpecification;
import org.apache.seatunnel.engine.common.config.spec.JobSpecification;
import org.apache.seatunnel.engine.common.job.JobResult;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.common.runtime.ApplicationStatus;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.common.statestore.application.ApplicationJobStateStore;
import org.apache.seatunnel.engine.server.resourcemanager.ApplicationResourceManager;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Coordinates the jobs in one application and owns their shared worker pool.
 *
 * <p>The master calls {@link #run()} once. Each {@link ApplicationJobExecutionEnvironment} prepares
 * and submits one native job. The manager decides when the application can start, which jobs to
 * recover and when it is safe to release the workers.
 *
 * <p>Only the application thread changes the environment registry. Preparation threads and
 * coordinator callbacks report completions through a queue, so a long-running stream cannot hide a
 * later job's failure.
 */
@Slf4j
public final class ApplicationJobManager {

    private static final int MAX_PREPARATION_THREADS = 8;
    // A worker failure wakes the same waiter as a job completion. Native job IDs are positive.
    private static final long RESOURCE_FAILURE = 0L;

    private final SeaTunnelServer server;
    private final ApplicationSpecification specification;

    // A prepared environment stays here until its result is consumed or the application shuts down.
    private final Map<Long, ApplicationJobExecutionEnvironment> environments = new HashMap<>();
    private ApplicationJobStateStore store;

    /**
     * @param server running application master, owned by the platform entry point
     * @param specification jobs and shared resources supplied by the submitter
     */
    public ApplicationJobManager(SeaTunnelServer server, ApplicationSpecification specification) {
        this.server = server;
        this.specification = specification;
    }

    /**
     * Waits for worker registration, prepares every job and submits them for concurrent execution.
     *
     * <p>A failed job, resource failure or interruption cancels unfinished jobs before cleanup. The
     * caller retains ownership of the master and shuts it down after this method returns.
     *
     * @throws Exception if startup, execution, cancellation or resource cleanup fails
     */
    public void run() throws Exception {
        // The application has no external caller to retry coordinator activation. Give the master
        // the full application startup timeout before declaring startup a failure.
        ApplicationResourceManager<?> resources =
                (ApplicationResourceManager<?>)
                        server.awaitCoordinatorService(specification.getStartupTimeoutMillis())
                                .getResourceManager();
        Throwable failure = null;
        try {
            resources.awaitWorkerRegistration();
            executeJobs(resources);
        } catch (Throwable e) {
            failure = e;
        } finally {
            // Let cleanup wait for native job termination, then restore the caller's interrupt.
            boolean interrupted = Thread.interrupted() || failure instanceof InterruptedException;
            try {
                cancelUnfinishedJobs();
            } catch (Exception cleanup) {
                failure = ExceptionUtils.collect(failure, cleanup);
            }
            try {
                recordCompletedJobs(resources.getApplicationId());
            } catch (Exception cleanup) {
                failure = ExceptionUtils.collect(failure, cleanup);
            }
            try {
                completed(resources, failure);
            } finally {
                if (interrupted) {
                    Thread.currentThread().interrupt();
                }
            }
        }
    }

    /**
     * Resolves the jobs to launch in submission order. Fresh jobs and explicit per-job checkpoint
     * restores already contain everything needed to start. Only {@code --restore-application-id}
     * reads a previous application's job list and results from the state store.
     *
     * <p>A previous master or its platform resources may already be gone. The stored application ID
     * and native job ID identify each result even when job names are missing or repeated. Completed
     * batches are skipped. New jobs are appended after the recovered jobs.
     */
    static List<JobSpecification> resolveJobs(
            ApplicationSpecification submission, ApplicationJobStateStore store)
            throws IOException {
        String restoreApplicationId = submission.getRestoreApplicationId();
        if (restoreApplicationId == null) {
            return submission.getJobs();
        }
        List<JobSpecification> original = store.getJobs(restoreApplicationId);
        if (original.isEmpty()) {
            throw new IOException(
                    "Cannot load jobs for application "
                            + restoreApplicationId
                            + ". Check the application ID and persistent IMap namespace.");
        }
        List<JobSpecification> jobs = new ArrayList<>();
        Set<Long> previousIds = new HashSet<>();
        for (JobSpecification job : original) {
            long id = job.getJobId();
            if (!previousIds.add(id)) {
                throw new IOException(
                        "Duplicate job " + id + " in application " + restoreApplicationId);
            }
            JobStatus result = store.getResult(restoreApplicationId, id);
            if (result == JobStatus.SAVEPOINT_DONE) {
                jobs.add(job.resumeFromSavepoint());
            } else if (result == null) {
                // Only successful outcomes are recorded. An interrupted job must recover from
                // its last eligible checkpoint, with a new ID to protect the original state.
                long newId = JobSpecification.newJobId();
                jobs.add(new JobSpecification(newId, job.getJobConfig(), id));
            } else if (result != JobStatus.FINISHED) {
                throw new IOException(
                        "Invalid result for job " + id + " in application " + restoreApplicationId);
            }
        }
        for (JobSpecification addition : submission.getJobs()) {
            if (previousIds.contains(addition.getJobId())) {
                throw new IllegalArgumentException(
                        "Job ID already belongs to "
                                + restoreApplicationId
                                + ": "
                                + addition.getJobId());
            }
            jobs.add(addition);
        }
        if (jobs.isEmpty()) {
            throw new IllegalArgumentException(
                    "All jobs in " + restoreApplicationId + " already finished");
        }
        return List.copyOf(jobs);
    }

    /**
     * Publishes the ordered job list before submitting the first job. Each successful outcome is
     * recorded as it arrives so recovery can skip committed work even if a sibling fails later.
     */
    private void executeJobs(ApplicationResourceManager<?> resources) throws Exception {
        store = server.getEngineContext().getStateStores().applicationJobStateStore();
        List<JobSpecification> jobs = resolveJobs(specification, store);
        CompletableFuture<Void> workerFailure = resources.getFailureFuture();
        // Preparation consumes every ready notification before the first submission. Keeping one
        // queue across both phases also preserves a worker failure between them.
        BlockingQueue<Long> completed = new LinkedBlockingQueue<>();
        workerFailure.whenComplete((ignored, error) -> completed.add(RESOURCE_FAILURE));
        prepareJobs(jobs, completed, workerFailure);
        store.saveJobs(resources.getApplicationId(), jobs);
        // Submission order is stable even when the environments finish preparing out of order.
        for (JobSpecification job : jobs) {
            if (workerFailure.isDone()) {
                workerFailure.get();
                throw new IllegalStateException("Application workers stopped unexpectedly");
            }
            long id = job.getJobId();
            environments
                    .get(id)
                    .execute(new CompletableFuture<>())
                    .whenComplete((result, error) -> completed.add(id));
        }
        while (!environments.isEmpty()) {
            long id = awaitCompletion(completed, workerFailure);
            JobResult result = environments.remove(id).getResultFuture().get();
            if (!isSuccessful(result)) {
                throw createFailure(resources, id, result);
            }
            store.recordResult(resources.getApplicationId(), id, result.getStatus());
        }
    }

    /**
     * Prepares all native submissions in a bounded pool. A missing checkpoint or invalid DAG aborts
     * the whole group before any job reaches the coordinator.
     *
     * <p>Each completion carries the job ID. Reading that job's future propagates its original
     * failure and makes the prepared payload visible to the application thread.
     */
    private void prepareJobs(
            List<JobSpecification> jobs,
            BlockingQueue<Long> completed,
            CompletableFuture<Void> workerFailure)
            throws Exception {
        int processors = Runtime.getRuntime().availableProcessors();
        // Overlap checkpoint I/O even on a single core. Limit simultaneous DAGs on larger masters.
        int threads = Math.min(MAX_PREPARATION_THREADS, Math.max(2, processors));
        ExecutorService executor =
                Executors.newFixedThreadPool(
                        threads,
                        new ThreadFactoryBuilder()
                                .setNameFormat("seatunnel-application-prepare-%d")
                                .setDaemon(true)
                                .build());
        try {
            Map<Long, CompletableFuture<ApplicationJobExecutionEnvironment>> preparing =
                    new HashMap<>();
            for (JobSpecification job : jobs) {
                long id = job.getJobId();
                if (preparing.containsKey(id)) {
                    throw new IllegalArgumentException("Duplicate application job ID: " + id);
                }
                CompletableFuture<ApplicationJobExecutionEnvironment> future =
                        CompletableFuture.supplyAsync(() -> prepareJob(job), executor);
                preparing.put(id, future);
                future.whenComplete((environment, error) -> completed.add(id));
            }
            while (!preparing.isEmpty()) {
                long id = awaitCompletion(completed, workerFailure);
                environments.put(id, preparing.remove(id).get());
            }
        } finally {
            // Interrupt outstanding reads and discard queued jobs on the first preparation failure.
            executor.shutdownNow();
            if (!executor.awaitTermination(10, TimeUnit.SECONDS)) {
                log.warn(
                        "Timed out stopping job preparation for application {}",
                        specification.getName());
            }
        }
    }

    /**
     * Resolves placeholders on the current master so a restart can use updated Secret values.
     * Persisting the original job document keeps these resolved values out of the job list.
     */
    private ApplicationJobExecutionEnvironment prepareJob(JobSpecification job) {
        Config config =
                ConfigShadeUtils.decryptConfig(
                        ConfigFactory.parseString(
                                        job.getJobConfig(),
                                        ConfigParseOptions.defaults().setSyntax(ConfigSyntax.CONF))
                                .resolve());
        // The application name is the display fallback. Recovery always uses the native job ID.
        String key = EnvCommonOptions.JOB_NAME.key();
        String name = specification.getName();
        if (config.hasPath("env") && config.getConfig("env").hasPath(key)) {
            name = config.getConfig("env").getString(key);
        }
        JobConfig jobConfig = new JobConfig();
        jobConfig.setName(name);

        // Construct the environment in the pool because its parent scans the plugin directory.
        ApplicationJobExecutionEnvironment environment =
                new ApplicationJobExecutionEnvironment(
                        jobConfig, config, server, job.getJobId(), job.getRestoreJobId());
        environment.prepare();
        return environment;
    }

    /** Report resource failures immediately during both preparation and execution. */
    private long awaitCompletion(
            BlockingQueue<Long> completed, CompletableFuture<Void> workerFailure) throws Exception {
        long id = completed.take();
        if (id == RESOURCE_FAILURE) {
            workerFailure.get();
            throw new IllegalStateException("Application workers stopped unexpectedly");
        }
        return id;
    }

    /**
     * Captures successful jobs whose notifications were still queued when the manager stopped
     * waiting. A sibling may have committed a batch or finished a savepoint during cancellation.
     */
    private void recordCompletedJobs(String applicationId) {
        if (store == null) {
            return;
        }
        for (ApplicationJobExecutionEnvironment environment : environments.values()) {
            CompletableFuture<JobResult> result = environment.getResultFuture();
            if (result != null && result.isDone() && !result.isCompletedExceptionally()) {
                JobResult job = result.getNow(null);
                if (isSuccessful(job)) {
                    store.recordResult(applicationId, environment.getJobId(), job.getStatus());
                }
            }
        }
    }

    /**
     * Signals all submitted jobs before waiting for termination. The timeout is shared across the
     * application so shutdown time does not grow by one timeout per job.
     */
    private void cancelUnfinishedJobs() throws Exception {
        List<CompletableFuture<JobResult>> pending = new ArrayList<>();
        for (ApplicationJobExecutionEnvironment environment : environments.values()) {
            CompletableFuture<JobResult> result = environment.getResultFuture();
            if (result != null && !result.isDone()) {
                pending.add(result);
                environment.cancel();
            }
        }
        if (!pending.isEmpty()) {
            CompletableFuture.allOf(pending.toArray(new CompletableFuture<?>[0]))
                    .get(10, TimeUnit.SECONDS);
        }
    }

    /**
     * Releases workers, publishes the application outcome and closes the driver, in that order. The
     * master stays alive throughout cleanup to drain late worker allocations.
     *
     * <p>Once all jobs have succeeded, reporting a worker release failure as an application failure
     * could cause an orchestrator to repeat committed work. Log that failure and keep the
     * successful outcome. If execution already failed, attach cleanup errors to the original cause.
     */
    private void completed(ApplicationResourceManager<?> resources, Throwable executionFailure)
            throws Exception {
        Throwable outcome = ExceptionUtils.unwrap(executionFailure);
        ApplicationStatus status = determineStatus(outcome);

        try {
            runCleanup(
                    () -> {
                        try {
                            resources.stopApplicationWorkers();
                        } catch (Exception e) {
                            throw new RuntimeException(e);
                        }
                    },
                    60,
                    "stop application workers");
        } catch (Exception failure) {
            Exception cleanupFailure = ExceptionUtils.unwrap(failure);
            if (status == ApplicationStatus.SUCCEEDED) {
                log.warn(
                        "Application {} finished but worker cleanup failed",
                        resources.getApplicationId(),
                        cleanupFailure);
            } else {
                outcome = ExceptionUtils.collect(outcome, cleanupFailure);
                status = ApplicationStatus.FAILED;
            }
        }

        String diagnostics = Objects.toString(outcome, "");
        try {
            ApplicationStatus finalStatus = status;
            runCleanup(
                    () -> {
                        try {
                            resources.finish(finalStatus, diagnostics);
                        } catch (Exception e) {
                            throw new RuntimeException(e);
                        }
                    },
                    10,
                    "finish application");
        } catch (Exception failure) {
            outcome = ExceptionUtils.collect(outcome, ExceptionUtils.unwrap(failure));
        }

        try {
            runCleanup(resources::close, 20, "close application resources");
        } catch (Exception failure) {
            outcome = ExceptionUtils.collect(outcome, ExceptionUtils.unwrap(failure));
        }

        if (outcome instanceof Error) {
            throw (Error) outcome;
        }
        if (outcome instanceof Exception) {
            throw (Exception) outcome;
        }
        if (outcome != null) {
            throw new IllegalStateException(outcome);
        }
    }

    /** Isolate each driver call so a stuck cleanup step cannot block the remaining steps. */
    private void runCleanup(Runnable action, long timeoutSeconds, String operation)
            throws Exception {
        ExecutorService cleanupExecutor =
                Executors.newSingleThreadExecutor(
                        runnable -> {
                            Thread thread =
                                    new Thread(runnable, "seatunnel-application-resources-cleanup");
                            thread.setDaemon(true);
                            return thread;
                        });
        try {
            cleanupExecutor.submit(action).get(timeoutSeconds, TimeUnit.SECONDS);
        } catch (ExecutionException e) {
            throw ExceptionUtils.unwrap(e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw e;
        } catch (TimeoutException e) {
            throw new TimeoutException("Timed out while trying to " + operation);
        } finally {
            cleanupExecutor.shutdownNow();
        }
    }

    private ApplicationStatus determineStatus(Throwable outcome) {
        if (outcome == null) {
            return ApplicationStatus.SUCCEEDED;
        }

        if (outcome.getSuppressed().length == 0
                && (outcome instanceof InterruptedException
                        || outcome instanceof CancellationException)) {
            return ApplicationStatus.CANCELED;
        }

        return ApplicationStatus.FAILED;
    }

    private Exception createFailure(
            ApplicationResourceManager<?> resources, long jobId, JobResult result) {
        if (result != null && result.getStatus() == JobStatus.CANCELED) {
            return new CancellationException(
                    "Application " + resources.getApplicationId() + " was canceled");
        }

        String error = "job did not complete";
        if (result != null) {
            error = result.getError();
        }
        return new IllegalStateException(
                "Application "
                        + resources.getApplicationId()
                        + " job "
                        + jobId
                        + " failed: "
                        + error);
    }

    /** A savepoint stop succeeds for this run and remains eligible for a later restart. */
    private static boolean isSuccessful(JobResult result) {
        if (result == null) {
            return false;
        }
        JobStatus status = result.getStatus();
        return status == JobStatus.FINISHED || status == JobStatus.SAVEPOINT_DONE;
    }
}
