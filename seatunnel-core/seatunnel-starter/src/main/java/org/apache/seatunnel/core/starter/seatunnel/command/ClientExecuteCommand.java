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
import org.apache.seatunnel.engine.client.EngineClient;
import org.apache.seatunnel.engine.client.EngineClientProvider;
import org.apache.seatunnel.engine.cluster.MemberEndpoint;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.config.EngineYaml;
import org.apache.seatunnel.engine.common.config.JobSettings;
import org.apache.seatunnel.engine.common.config.MemberConfiguration;
import org.apache.seatunnel.engine.common.config.SampleDryRunOptions;
import org.apache.seatunnel.engine.common.exception.EngineOperationException;
import org.apache.seatunnel.engine.common.job.JobResult;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.common.runtime.ExecutionMode;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointHistoryEntry;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointOverview;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointStatus;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.server.RunningSeaTunnelServer;
import org.apache.seatunnel.engine.server.ZetaMemberLauncher;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManagerDeployment;

import lombok.extern.slf4j.Slf4j;

import java.nio.file.Path;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Locale;
import java.util.Random;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import static org.apache.seatunnel.core.starter.utils.FileUtils.checkConfigExist;

/** This command is used to execute the SeaTunnel engine job by SeaTunnel API. */
@Slf4j
public class ClientExecuteCommand implements Command<ClientCommandArgs> {

    private final ClientCommandArgs clientCommandArgs;

    private JobStatus jobStatus;
    private EngineClient engineClient;
    private RunningSeaTunnelServer instance;
    private ScheduledExecutorService executorService;

    public ClientExecuteCommand(ClientCommandArgs clientCommandArgs) {
        this.clientCommandArgs = clientCommandArgs;
    }

    @Override
    public void execute() throws CommandExecuteException {
        EngineClient.MetricsSummary jobMetricsSummary = null;
        LocalDateTime startTime = LocalDateTime.now();
        LocalDateTime endTime = LocalDateTime.now();
        MemberConfiguration seaTunnelConfig = EngineYaml.load(null);
        try {
            String clusterName = clientCommandArgs.getClusterName();
            MemberEndpoint endpoint = null;
            //  get running mode
            boolean isLocalMode = clientCommandArgs.getMasterType().equals(MasterType.LOCAL);
            if (isLocalMode) {
                clusterName =
                        creatRandomClusterName(
                                StringUtils.isNotEmpty(clusterName) ? clusterName : "seatunnel");
                instance = createServerInLocal(clusterName, seaTunnelConfig);
                int port = instance.getServer().getClusterBackend().localEndpoint().getPort();
                endpoint = new MemberEndpoint("localhost", port);
            }
            engineClient =
                    EngineClientProvider.select(
                                    seaTunnelConfig.getEngineConfig().getClusterBackend())
                            .connect(clusterName, endpoint, null);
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
                JobSettings jobConfig = new JobSettings();
                jobConfig.setName(clientCommandArgs.getJobName());
                if (clientCommandArgs.getDryRun() == DryRun.SAMPLE) {
                    SampleDryRunOptions.configure(
                            jobConfig,
                            clientCommandArgs.getSampleLimit(),
                            clientCommandArgs.isSamplePrintData());
                }
                Long jobIdOverride =
                        clientCommandArgs.getCustomJobId() == null
                                ? null
                                : Long.valueOf(clientCommandArgs.getCustomJobId());
                RestoreMode restoreMode = RestoreMode.NONE;
                Long sourceJobId = null;
                if (clientCommandArgs.getRestoreJobId() != null) {
                    restoreMode = RestoreMode.SAVEPOINT;
                    sourceJobId = Long.valueOf(clientCommandArgs.getRestoreJobId());
                    jobIdOverride = sourceJobId;
                } else if (clientCommandArgs.getRestoreWithCheckpointJobId() != null) {
                    restoreMode = RestoreMode.CHECKPOINT;
                    sourceJobId = Long.valueOf(clientCommandArgs.getRestoreWithCheckpointJobId());
                }

                startTime = LocalDateTime.now();
                EngineClient.SubmittedJob clientJobProxy =
                        engineClient.submit(
                                configFile.toString(),
                                clientCommandArgs.getVariables(),
                                jobConfig,
                                seaTunnelConfig,
                                restoreMode,
                                sourceJobId,
                                jobIdOverride);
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
                Runnable jobMetricsRunner = engineClient.metricsReporter(jobId);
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
                            engineClient.statusReporter(jobId), 0, TimeUnit.SECONDS);
                }
                // wait for job complete
                JobResult jobResult = clientJobProxy.waitForJobCompleteV2();
                jobStatus = jobResult.getStatus();
                if (StringUtils.isNotEmpty(jobResult.getError())
                        || jobResult.getStatus().equals(JobStatus.FAILED)) {
                    throw new EngineOperationException(jobResult.getError());
                }
                // get job end time
                endTime = LocalDateTime.now();
                // get job statistic information when job finished
                jobMetricsSummary = engineClient.getJobMetricsSummary(jobId);
            }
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
            instance.close();
            log.info("Closed local engine member");
        }
        if (executorService != null) {
            executorService.shutdownNow();
            log.info("Closed metrics executor service ......");
        }
    }

    private RunningSeaTunnelServer createServerInLocal(
            String clusterName, MemberConfiguration seaTunnelConfig) {
        seaTunnelConfig.configureLocalMember(clusterName);
        // local mode only support MASTER_AND_WORKER role
        seaTunnelConfig
                .getEngineConfig()
                .setClusterRole(EngineConfig.ClusterRole.MASTER_AND_WORKER);
        // set local mode
        seaTunnelConfig.getEngineConfig().setMode(ExecutionMode.LOCAL);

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

        return ZetaMemberLauncher.start(
                seaTunnelConfig, Thread.currentThread().getName(), new ResourceManagerDeployment());
    }

    private String creatRandomClusterName(String namePrefix) {
        Random random = new Random();
        return namePrefix + "-" + random.nextInt(1000000);
    }

    private void shutdownHook(EngineClient.SubmittedJob clientJobProxy) {
        if (clientCommandArgs.isCloseJob()) {
            if (clientJobProxy.getJobResultCache() == null
                    && (jobStatus == null || !jobStatus.isEndState())) {
                log.warn("Task will be closed due to client shutdown.");
                clientJobProxy.cancelJob();
            }
        }
    }
}
