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

package org.apache.seatunnel.core.starter.seatunnel.command;

import org.apache.seatunnel.shade.com.google.common.util.concurrent.ThreadFactoryBuilder;
import org.apache.seatunnel.shade.org.apache.commons.lang3.StringUtils;

import org.apache.seatunnel.common.utils.DateTimeUtils;
import org.apache.seatunnel.common.utils.JsonUtils;
import org.apache.seatunnel.common.utils.StringFormatUtils;
import org.apache.seatunnel.core.starter.command.Command;
import org.apache.seatunnel.core.starter.enums.DryRun;
import org.apache.seatunnel.core.starter.enums.MasterType;
import org.apache.seatunnel.core.starter.exception.CommandExecuteException;
import org.apache.seatunnel.core.starter.seatunnel.args.ClientCommandArgs;
import org.apache.seatunnel.core.starter.utils.FileUtils;
import org.apache.seatunnel.engine.client.SeaTunnelClient;
import org.apache.seatunnel.engine.client.job.ClientJobExecutionEnvironment;
import org.apache.seatunnel.engine.client.job.ClientJobProxy;
import org.apache.seatunnel.engine.client.job.JobMetricsRunner;
import org.apache.seatunnel.engine.client.job.JobStatusRunner;
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.DryRunSampleConfig;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.exception.SeaTunnelEngineException;
import org.apache.seatunnel.engine.common.job.JobResult;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.common.runtime.ExecutionMode;
import org.apache.seatunnel.engine.common.utils.ExceptionUtil;
import org.apache.seatunnel.engine.common.utils.PassiveCompletableFuture;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointHistoryEntry;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointOverview;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointStatus;
import org.apache.seatunnel.engine.server.SeaTunnelNodeContext;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.instance.impl.HazelcastInstanceFactory;
import com.hazelcast.internal.util.ConcurrencyUtil;
import lombok.extern.slf4j.Slf4j;

import java.nio.file.Path;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Random;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.apache.seatunnel.core.starter.utils.FileUtils.checkConfigExist;

/** This command is used to execute the SeaTunnel engine job by SeaTunnel API. */
@Slf4j
public class ClientExecuteCommand implements Command<ClientCommandArgs> {

    private final ClientCommandArgs clientCommandArgs;

    private JobStatus jobStatus;
    // Set once the sample timeout has asked the job to cancel; the shutdown hook must not ask
    // again.
    private volatile boolean sampleCancelRequested;
    private SeaTunnelClient engineClient;
    private HazelcastInstance instance;
    private ScheduledExecutorService executorService;

    public ClientExecuteCommand(ClientCommandArgs clientCommandArgs) {
        this.clientCommandArgs = clientCommandArgs;
    }

    @Override
    public void execute() throws CommandExecuteException {
        JobMetricsRunner.JobMetricsSummary jobMetricsSummary = null;
        LocalDateTime startTime = LocalDateTime.now();
        LocalDateTime endTime = LocalDateTime.now();
        SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        try {
            String clusterName = clientCommandArgs.getClusterName();
            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            //  get running mode
            boolean isLocalMode = clientCommandArgs.getMasterType().equals(MasterType.LOCAL);
            if (isLocalMode) {
                clusterName =
                        creatRandomClusterName(
                                StringUtils.isNotEmpty(clusterName)
                                        ? clusterName
                                        : Constant.DEFAULT_SEATUNNEL_CLUSTER_NAME);
                instance = createServerInLocal(clusterName, seaTunnelConfig);
                int port = instance.getCluster().getLocalMember().getSocketAddress().getPort();
                clientConfig
                        .getNetworkConfig()
                        .setAddresses(Collections.singletonList("localhost:" + port));
            }
            if (StringUtils.isNotEmpty(clusterName)) {
                seaTunnelConfig.getHazelcastConfig().setClusterName(clusterName);
                clientConfig.setClusterName(clusterName);
            }
            engineClient = new SeaTunnelClient(clientConfig);
            if (clientCommandArgs.isListJob()) {
                String jobStatus = engineClient.getJobClient().listJobStatus(true);
                System.out.println(jobStatus);
            } else if (clientCommandArgs.isGetRunningJobMetrics()) {
                String runningJobMetrics = engineClient.getJobClient().getRunningJobMetrics();
                System.out.println(runningJobMetrics);
            } else if (null != clientCommandArgs.getJobId()) {
                String jobState =
                        engineClient
                                .getJobClient()
                                .getJobDetailStatus(Long.parseLong(clientCommandArgs.getJobId()));
                System.out.println(jobState);
            } else if (null != clientCommandArgs.getCancelJobId()) {
                List<String> cancelJobIds = clientCommandArgs.getCancelJobId();
                for (String cancelJobId : cancelJobIds) {
                    engineClient.getJobClient().cancelJob(Long.parseLong(cancelJobId));
                }
            } else if (null != clientCommandArgs.getForceCancelJobId()) {
                List<String> forceCancelJobIds = clientCommandArgs.getForceCancelJobId();
                for (String cancelJobId : forceCancelJobIds) {
                    engineClient.getJobClient().cancelJob(Long.parseLong(cancelJobId), true);
                }
            } else if (null != clientCommandArgs.getMetricsJobId()) {
                String jobMetrics =
                        engineClient
                                .getJobClient()
                                .getJobMetrics(Long.parseLong(clientCommandArgs.getMetricsJobId()));
                System.out.println(jobMetrics);
            } else if (null != clientCommandArgs.getCheckpointOverviewJobId()) {
                CheckpointOverview overview =
                        engineClient
                                .getJobClient()
                                .getCheckpointOverview(
                                        Long.parseLong(
                                                clientCommandArgs.getCheckpointOverviewJobId()));
                System.out.println(JsonUtils.toJsonString(overview));
            } else if (null != clientCommandArgs.getCheckpointHistoryJobId()) {
                Long historyJobId = Long.parseLong(clientCommandArgs.getCheckpointHistoryJobId());
                Integer pipelineId = clientCommandArgs.getCheckpointHistoryPipeline();
                int limit =
                        clientCommandArgs.getCheckpointHistoryLimit() == null
                                ? 20
                                : clientCommandArgs.getCheckpointHistoryLimit();
                CheckpointStatus status = null;
                if (clientCommandArgs.getCheckpointHistoryStatus() != null) {
                    try {
                        status =
                                parseCheckpointStatus(
                                        clientCommandArgs.getCheckpointHistoryStatus());
                    } catch (IllegalArgumentException ex) {
                        throw new CommandExecuteException(
                                String.format(
                                        "Unsupported checkpoint history status %s",
                                        clientCommandArgs.getCheckpointHistoryStatus()),
                                ex);
                    }
                }
                List<CheckpointHistoryEntry> history =
                        engineClient
                                .getJobClient()
                                .getCheckpointHistory(historyJobId, pipelineId, limit, status);
                System.out.println(JsonUtils.toJsonString(history));
            } else if (null != clientCommandArgs.getSavePointJobId()) {
                engineClient
                        .getJobClient()
                        .savePointJob(Long.parseLong(clientCommandArgs.getSavePointJobId()));
            } else {
                Path configFile = FileUtils.getConfigPath(clientCommandArgs);
                checkConfigExist(configFile);
                JobConfig jobConfig = new JobConfig();
                ClientJobExecutionEnvironment jobExecutionEnv;
                jobConfig.setName(clientCommandArgs.getJobName());
                if (clientCommandArgs.getDryRun() == DryRun.SAMPLE) {
                    DryRunSampleConfig.configure(
                            jobConfig,
                            clientCommandArgs.getSampleLimit(),
                            clientCommandArgs.isSamplePrintData());
                }
                if (null != clientCommandArgs.getRestoreJobId()) {
                    jobExecutionEnv =
                            engineClient.restoreExecutionContext(
                                    configFile.toString(),
                                    clientCommandArgs.getVariables(),
                                    jobConfig,
                                    seaTunnelConfig,
                                    Long.parseLong(clientCommandArgs.getRestoreJobId()));
                } else if (null != clientCommandArgs.getRestoreWithCheckpointJobId()) {
                    jobExecutionEnv =
                            engineClient.restoreFromCheckpointExecutionContext(
                                    configFile.toString(),
                                    clientCommandArgs.getVariables(),
                                    jobConfig,
                                    seaTunnelConfig,
                                    Long.parseLong(
                                            clientCommandArgs.getRestoreWithCheckpointJobId()),
                                    clientCommandArgs.getCustomJobId() != null
                                            ? Long.parseLong(clientCommandArgs.getCustomJobId())
                                            : null);
                } else {
                    jobExecutionEnv =
                            engineClient.createExecutionContext(
                                    configFile.toString(),
                                    clientCommandArgs.getVariables(),
                                    jobConfig,
                                    seaTunnelConfig,
                                    clientCommandArgs.getCustomJobId() != null
                                            ? Long.parseLong(clientCommandArgs.getCustomJobId())
                                            : null);
                }

                // get job start time
                startTime = LocalDateTime.now();
                // create job proxy
                ClientJobProxy clientJobProxy = jobExecutionEnv.execute();
                long submittedAtNanos = System.nanoTime();
                if (clientCommandArgs.isAsync()) {
                    if (isLocalMode) {
                        log.warn("The job is running in local mode, can not use async mode.");
                    } else {
                        return;
                    }
                }
                // register cancelJob hook
                Runtime.getRuntime()
                        .addShutdownHook(
                                new Thread(
                                        () -> {
                                            CompletableFuture<Void> future =
                                                    CompletableFuture.runAsync(
                                                            () -> {
                                                                log.info(
                                                                        "run shutdown hook because get close signal");
                                                                shutdownHook(clientJobProxy);
                                                            });
                                            try {
                                                future.get(15, TimeUnit.SECONDS);
                                            } catch (Exception e) {
                                                log.error("Cancel job failed.", e);
                                            }
                                        }));
                // get job id
                long jobId = clientJobProxy.getJobId();
                JobMetricsRunner jobMetricsRunner = new JobMetricsRunner(engineClient, jobId);
                executorService =
                        Executors.newScheduledThreadPool(
                                2,
                                new ThreadFactoryBuilder()
                                        .setNameFormat("job-metrics-runner-%d")
                                        .setDaemon(true)
                                        .build());
                executorService.scheduleAtFixedRate(
                        jobMetricsRunner,
                        0,
                        seaTunnelConfig.getEngineConfig().getPrintJobMetricsInfoInterval(),
                        TimeUnit.SECONDS);

                if (!isLocalMode) {
                    // LOCAL mode does not require running the job status runner
                    executorService.schedule(
                            new JobStatusRunner(engineClient.getJobClient(), jobId),
                            0,
                            TimeUnit.SECONDS);
                }
                // wait for job complete
                JobResult jobResult = waitForJobResult(clientJobProxy, submittedAtNanos);
                jobStatus = jobResult.getStatus();
                if (StringUtils.isNotEmpty(jobResult.getError())
                        || jobResult.getStatus().equals(JobStatus.FAILED)) {
                    throw new SeaTunnelEngineException(jobResult.getError());
                }
                // get job end time
                endTime = LocalDateTime.now();
                // get job statistic information when job finished
                jobMetricsSummary = engineClient.getJobMetricsSummary(jobId);
            }
        } catch (SampleDryRunTimeoutException e) {
            sampleCancelRequested = true;
            jobStatus = e.getFinalStatus();
            throw e;
        } catch (Exception e) {
            throw new CommandExecuteException("SeaTunnel job executed failed", e);
        } finally {
            if (jobMetricsSummary != null) {
                // print job statistics information when job finished
                log.info(
                        StringFormatUtils.formatTable(
                                "Job Statistic Information",
                                "Start Time",
                                DateTimeUtils.toString(
                                        startTime, DateTimeUtils.Formatter.YYYY_MM_DD_HH_MM_SS),
                                "End Time",
                                DateTimeUtils.toString(
                                        endTime, DateTimeUtils.Formatter.YYYY_MM_DD_HH_MM_SS),
                                "Total Time(s)",
                                Duration.between(startTime, endTime).getSeconds(),
                                "Total Read Count",
                                jobMetricsSummary.getSourceReadCount(),
                                "Total Write Count",
                                jobMetricsSummary.getSinkWriteCount(),
                                "Total Failed Count",
                                Math.max(
                                        0,
                                        jobMetricsSummary.getSourceReadCount()
                                                - jobMetricsSummary.getSinkWriteCount())));
            }
            closeClient();
        }
    }

    /** How long the client waits for a cancelled sample job to reach an end state. */
    static final Duration SAMPLE_CANCEL_GRACE = Duration.ofSeconds(30);

    private JobResult waitForJobResult(ClientJobProxy clientJobProxy, long submittedAtNanos)
            throws SampleDryRunTimeoutException {
        Integer timeoutSeconds = clientCommandArgs.getSampleTimeoutSeconds();
        if (clientCommandArgs.getDryRun() != DryRun.SAMPLE || timeoutSeconds == null) {
            return clientJobProxy.waitForJobCompleteV2();
        }
        return waitForSampleJob(
                clientJobProxy,
                Duration.ofSeconds(timeoutSeconds),
                submittedAtNanos,
                SAMPLE_CANCEL_GRACE);
    }

    /**
     * Waits for a sample dry-run job and cancels it once {@code timeout} has elapsed since {@code
     * submittedAtNanos}.
     *
     * <p>The deadline is measured with {@link System#nanoTime()}, so wall-clock changes do not move
     * it. Like {@link ClientJobProxy#waitForJobCompleteV2()}, the blocking wait is re-issued when
     * Hazelcast reports a retryable failure, which happens whenever the job outlives the client
     * invocation timeout. A job that finishes at the deadline wins over the cancel: when the end
     * state read after the cancel request is {@code FINISHED} or {@code FAILED}, that result is
     * returned as if the deadline had not passed.
     *
     * @throws SampleDryRunTimeoutException after the cancel request when the deadline passed; it
     *     carries the end state the job reached within {@code cancelGrace}, or {@code null}
     */
    static JobResult waitForSampleJob(
            ClientJobProxy clientJobProxy,
            Duration timeout,
            long submittedAtNanos,
            Duration cancelGrace)
            throws SampleDryRunTimeoutException {
        long deadlineNanos = submittedAtNanos + timeout.toNanos();
        PassiveCompletableFuture<JobResult> jobFuture = null;
        while (true) {
            long remainingNanos = deadlineNanos - System.nanoTime();
            try {
                if (jobFuture == null) {
                    jobFuture = clientJobProxy.doWaitForJobComplete();
                }
                JobResult jobResult =
                        jobFuture.get(Math.max(remainingNanos, 0L), TimeUnit.NANOSECONDS);
                if (jobResult == null) {
                    throw new SeaTunnelEngineException("failed to fetch job result");
                }
                log.info(
                        "Job ({}) end with state {}",
                        clientJobProxy.getJobId(),
                        jobResult.getStatus());
                return jobResult;
            } catch (TimeoutException e) {
                break;
            } catch (ExecutionException | RuntimeException e) {
                if (!ExceptionUtil.isOperationNeedRetryException(e)) {
                    throw new SeaTunnelEngineException(
                            "failed to wait for the sample dry-run job",
                            e instanceof ExecutionException ? e.getCause() : e);
                }
                long remainingMillis =
                        TimeUnit.NANOSECONDS.toMillis(deadlineNanos - System.nanoTime());
                if (remainingMillis <= 0) {
                    break;
                }
                sleepQuietly(Math.min(remainingMillis, Constant.OPERATION_RETRY_SLEEP));
                jobFuture = null;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new SeaTunnelEngineException(
                        "interrupted while waiting for the sample dry-run job", e);
            }
        }
        long jobId = clientJobProxy.getJobId();
        log.warn(
                "Sample dry-run job {} did not finish within {} seconds; cancelling it.",
                jobId,
                timeout.getSeconds());
        JobStatus finalStatus = null;
        try {
            clientJobProxy.cancelJob();
            // The pending wait above is left to the client shutdown; a fresh wait reads the end
            // state.
            JobResult jobResult =
                    clientJobProxy
                            .doWaitForJobComplete()
                            .get(cancelGrace.toNanos(), TimeUnit.NANOSECONDS);
            finalStatus = jobResult == null ? null : jobResult.getStatus();
            if (finalStatus == JobStatus.FINISHED || finalStatus == JobStatus.FAILED) {
                log.info(
                        "Job ({}) reached {} at the sample deadline; using that result.",
                        jobId,
                        finalStatus);
                return jobResult;
            }
        } catch (TimeoutException e) {
            log.warn(
                    "Job {} had not reached an end state {} seconds after the cancel request.",
                    jobId,
                    cancelGrace.getSeconds());
        } catch (ExecutionException | RuntimeException e) {
            log.warn("Could not cancel job {} or read its end state after the timeout.", jobId, e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        throw new SampleDryRunTimeoutException(timeout, finalStatus);
    }

    private static void sleepQuietly(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Parses the value of {@code --checkpoint-history-status} without going through the JVM default
     * locale.
     *
     * <p>{@code "failed".toUpperCase()} yields {@code FAİLED} (dotted {@code İ}, {@code U+0130})
     * under a Turkish default locale, so {@link CheckpointStatus#valueOf} stops recognising a value
     * that is valid everywhere else and the command reports {@code Unsupported checkpoint history
     * status}. {@link Locale#ROOT} keeps the fold independent of the machine's language.
     */
    static CheckpointStatus parseCheckpointStatus(String status) {
        return CheckpointStatus.valueOf(status.toUpperCase(Locale.ROOT));
    }

    private void closeClient() {
        if (engineClient != null) {
            engineClient.close();
            log.info("Closed SeaTunnel client......");
        }
        if (instance != null) {
            instance.shutdown();
            log.info("Closed HazelcastInstance ......");
        }
        if (executorService != null) {
            executorService.shutdownNow();
            log.info("Closed metrics executor service ......");
        }
    }

    private HazelcastInstance createServerInLocal(
            String clusterName, SeaTunnelConfig seaTunnelConfig) {
        seaTunnelConfig.getHazelcastConfig().setClusterName(clusterName);
        // local mode only support MASTER_AND_WORKER role
        seaTunnelConfig
                .getEngineConfig()
                .setClusterRole(EngineConfig.ClusterRole.MASTER_AND_WORKER);
        // set local mode
        seaTunnelConfig.getEngineConfig().setMode(ExecutionMode.LOCAL);
        seaTunnelConfig.getHazelcastConfig().getNetworkConfig().setPortAutoIncrement(true);

        // Ensure the local mode can expose REST/UI endpoints by default when users didn't provide
        // a custom seatunnel.yaml. If users explicitly provide a config (system property:
        // `seatunnel.config`), respect their choice.
        boolean userProvidedSeatunnelConfig = System.getProperty("seatunnel.config") != null;
        if (!userProvidedSeatunnelConfig
                && seaTunnelConfig.getEngineConfig().getHttpConfig() != null
                && !seaTunnelConfig.getEngineConfig().getHttpConfig().isEnabled()
                && !seaTunnelConfig.getEngineConfig().getHttpConfig().isEnableHttps()) {
            seaTunnelConfig.getEngineConfig().getHttpConfig().setEnabled(true);
        }
        if (seaTunnelConfig.getEngineConfig().getHttpConfig() != null) {
            log.info(
                    "Local mode REST config: enableHttp={}, port={}, enableHttps={}, httpsPort={}",
                    seaTunnelConfig.getEngineConfig().getHttpConfig().isEnabled(),
                    seaTunnelConfig.getEngineConfig().getHttpConfig().getPort(),
                    seaTunnelConfig.getEngineConfig().getHttpConfig().isEnableHttps(),
                    seaTunnelConfig.getEngineConfig().getHttpConfig().getHttpsPort());
        }

        // set the default async executor for Hazelcast InvocationFuture
        ConcurrencyUtil.setDefaultAsyncExecutor(CompletableFuture.EXECUTOR);

        return HazelcastInstanceFactory.newHazelcastInstance(
                seaTunnelConfig.getHazelcastConfig(),
                Thread.currentThread().getName(),
                new SeaTunnelNodeContext(seaTunnelConfig));
    }

    private String creatRandomClusterName(String namePrefix) {
        Random random = new Random();
        return namePrefix + "-" + random.nextInt(1000000);
    }

    private void shutdownHook(ClientJobProxy clientJobProxy) {
        if (clientCommandArgs.isCloseJob() && !sampleCancelRequested) {
            if (clientJobProxy.getJobResultCache() == null
                    && (jobStatus == null || !jobStatus.isEndState())) {
                log.warn("Task will be closed due to client shutdown.");
                clientJobProxy.cancelJob();
            }
        }
    }
}
