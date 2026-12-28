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

package org.apache.seatunnel.engine.common.config;

import org.apache.seatunnel.api.metadata.MetadataConfig;
import org.apache.seatunnel.engine.common.config.server.CheckpointConfig;
import org.apache.seatunnel.engine.common.config.server.ConnectorJarStorageConfig;
import org.apache.seatunnel.engine.common.config.server.CoordinatorServiceConfig;
import org.apache.seatunnel.engine.common.config.server.HttpConfig;
import org.apache.seatunnel.engine.common.config.server.QueueType;
import org.apache.seatunnel.engine.common.config.server.ScheduleStrategy;
import org.apache.seatunnel.engine.common.config.server.ServerConfigOptions;
import org.apache.seatunnel.engine.common.config.server.SlotServiceConfig;
import org.apache.seatunnel.engine.common.config.server.TelemetryConfig;
import org.apache.seatunnel.engine.common.config.server.ThreadShareMode;
import org.apache.seatunnel.engine.common.runtime.ExecutionMode;

import lombok.Data;

import java.util.Collections;
import java.util.Map;

import static com.hazelcast.internal.util.Preconditions.checkBackupCount;
import static com.hazelcast.internal.util.Preconditions.checkNotNull;
import static com.hazelcast.internal.util.Preconditions.checkPositive;

@Data
public class EngineConfig {

    private int backupCount =
            ServerConfigOptions.MasterServerConfigOptions.BACKUP_COUNT.defaultValue();
    private int printExecutionInfoInterval =
            ServerConfigOptions.MasterServerConfigOptions.PRINT_EXECUTION_INFO_INTERVAL
                    .defaultValue();

    private int printJobMetricsInfoInterval =
            ServerConfigOptions.MasterServerConfigOptions.PRINT_JOB_METRICS_INFO_INTERVAL
                    .defaultValue();

    private int jobMetricsBackupInterval =
            ServerConfigOptions.MasterServerConfigOptions.JOB_METRICS_BACKUP_INTERVAL
                    .defaultValue();

    private int jobMetricsPartitionCount =
            ServerConfigOptions.MasterServerConfigOptions.JOB_METRICS_PARTITION_COUNT
                    .defaultValue();

    private ThreadShareMode taskExecutionThreadShareMode =
            ServerConfigOptions.WorkerServerConfigOptions.TASK_EXECUTION_THREAD_SHARE_MODE
                    .defaultValue();

    private SlotServiceConfig slotServiceConfig =
            ServerConfigOptions.WorkerServerConfigOptions.SLOT_SERVICE.defaultValue();

    private CheckpointConfig checkpointConfig =
            ServerConfigOptions.MasterServerConfigOptions.CHECKPOINT.defaultValue();

    private CoordinatorServiceConfig coordinatorServiceConfig =
            ServerConfigOptions.MasterServerConfigOptions.COORDINATOR_SERVICE.defaultValue();

    private ConnectorJarStorageConfig connectorJarStorageConfig =
            ServerConfigOptions.MasterServerConfigOptions.CONNECTOR_JAR_STORAGE_CONFIG
                    .defaultValue();

    private boolean classloaderCacheMode =
            ServerConfigOptions.CLASSLOADER_CACHE_MODE.defaultValue();

    private QueueType queueType =
            ServerConfigOptions.WorkerServerConfigOptions.QUEUE_TYPE.defaultValue();

    // Zero keeps the worker on the existing thread-only execution path.
    private int jobProcessLimit =
            ServerConfigOptions.WorkerServerConfigOptions.JOB_PROCESS_LIMIT.defaultValue();
    private String jobProcessCgroupRoot =
            ServerConfigOptions.WorkerServerConfigOptions.JOB_PROCESS_CGROUP_ROOT.defaultValue();
    private int jobProcessCpuMillis =
            ServerConfigOptions.WorkerServerConfigOptions.JOB_PROCESS_CPU_MILLIS.defaultValue();
    private int jobProcessMemoryMb =
            ServerConfigOptions.WorkerServerConfigOptions.JOB_PROCESS_MEMORY_MB.defaultValue();
    // Total child memory budget in MiB per worker. Zero uses the process count alone for memory.
    private int jobProcessTotalMemoryMb =
            ServerConfigOptions.WorkerServerConfigOptions.JOB_PROCESS_TOTAL_MEMORY_MB
                    .defaultValue();
    // Aggregate child CPU budget in millicores. Zero disables the aggregate CPU cap.
    private int jobProcessTotalCpuMillis =
            ServerConfigOptions.WorkerServerConfigOptions.JOB_PROCESS_TOTAL_CPU_MILLIS
                    .defaultValue();
    // Maximum reserved or starting job JVMs. Zero uses the process limit.
    private int jobProcessMaxConcurrentStarts =
            ServerConfigOptions.WorkerServerConfigOptions.JOB_PROCESS_MAX_CONCURRENT_STARTS
                    .defaultValue();
    // Maximum assigned slots per job JVM. Zero uses the worker slot limits.
    private int jobProcessMaxSlots =
            ServerConfigOptions.WorkerServerConfigOptions.JOB_PROCESS_MAX_SLOTS.defaultValue();
    // Pause new process-mode allocations under worker load.
    private boolean workerLoadEnabled =
            ServerConfigOptions.WorkerServerConfigOptions.WORKER_LOAD_ENABLED.defaultValue();
    // Sustained system CPU fraction above which to pause allocations.
    private double workerLoadMaxSystemCpuUsage =
            ServerConfigOptions.WorkerServerConfigOptions.WORKER_LOAD_MAX_SYSTEM_CPU_USAGE
                    .defaultValue();
    // Maximum used fraction of host or cgroup memory.
    private double workerLoadMaxSystemMemoryUsage =
            ServerConfigOptions.WorkerServerConfigOptions.WORKER_LOAD_MAX_SYSTEM_MEMORY_USAGE
                    .defaultValue();
    // Sustained worker JVM heap fraction above which to pause allocations.
    private double workerLoadMaxJvmHeapUsage =
            ServerConfigOptions.WorkerServerConfigOptions.WORKER_LOAD_MAX_JVM_HEAP_USAGE
                    .defaultValue();
    // Maximum used fraction of the worker working directory filesystem.
    private double workerLoadMaxDiskUsage =
            ServerConfigOptions.WorkerServerConfigOptions.WORKER_LOAD_MAX_DISK_USAGE.defaultValue();
    // Additional free memory to retain after child allocations, in MiB.
    private int workerLoadMinAvailableMemoryMb =
            ServerConfigOptions.WorkerServerConfigOptions.WORKER_LOAD_MIN_AVAILABLE_MEMORY_MB
                    .defaultValue();
    private int jobProcessMaxHeapMb =
            ServerConfigOptions.WorkerServerConfigOptions.JOB_PROCESS_MAX_HEAP_MB.defaultValue();
    private int jobProcessHeapMb =
            ServerConfigOptions.WorkerServerConfigOptions.JOB_PROCESS_HEAP_MB.defaultValue();

    private int timerFlushPoolSize =
            ServerConfigOptions.WorkerServerConfigOptions.TIMER_FLUSH_POOL_SIZE.defaultValue();
    private int historyJobExpireMinutes =
            ServerConfigOptions.MasterServerConfigOptions.HISTORY_JOB_EXPIRE_MINUTES.defaultValue();

    private long stateCleanupDelayMillis =
            ServerConfigOptions.MasterServerConfigOptions.STATE_CLEANUP_DELAY_MILLIS.defaultValue();

    private ClusterRole clusterRole = ClusterRole.MASTER_AND_WORKER;

    private String eventReportHttpApi;
    private Map<String, String> eventReportHttpHeaders = Collections.emptyMap();
    private boolean reportNonTerminalJobState = false;

    private ExecutionMode mode = ExecutionMode.CLUSTER;

    private TelemetryConfig telemetryConfig = ServerConfigOptions.TELEMETRY.defaultValue();

    private ScheduleStrategy scheduleStrategy =
            ServerConfigOptions.MasterServerConfigOptions.JOB_SCHEDULE_STRATEGY.defaultValue();

    private HttpConfig httpConfig =
            ServerConfigOptions.MasterServerConfigOptions.HTTP.defaultValue();

    private int healthMetricsTimeoutSeconds =
            ServerConfigOptions.MasterServerConfigOptions.HEALTH_METRICS_TIMEOUT_SECONDS
                    .defaultValue();

    /**
     * Stain trace sampling and persistence knobs used by source, transform, sink, and reporters.
     */
    private boolean stainTraceEnabled = ServerConfigOptions.STAIN_TRACE_ENABLED.defaultValue();

    private int stainTraceSampleRate = ServerConfigOptions.STAIN_TRACE_SAMPLE_RATE.defaultValue();
    private int stainTraceMaxTracesPerSecondPerWorker =
            ServerConfigOptions.STAIN_TRACE_MAX_TRACES_PER_SECOND_PER_WORKER.defaultValue();
    private int stainTraceMaxEntriesPerTrace =
            ServerConfigOptions.STAIN_TRACE_MAX_ENTRIES_PER_TRACE.defaultValue();
    private boolean stainTracePropagateToAllSplits =
            ServerConfigOptions.STAIN_TRACE_PROPAGATE_TO_ALL_SPLITS.defaultValue();

    private String stainTraceFileBasePath = null;

    private int stainTraceFileMaxEventsPerFile =
            ServerConfigOptions.STAIN_TRACE_FILE_MAX_EVENTS_PER_FILE.defaultValue();

    private int stainTraceFileMaxSizeMb =
            ServerConfigOptions.STAIN_TRACE_FILE_MAX_SIZE_MB.defaultValue();

    private int stainTraceFileFlushIntervalSeconds =
            ServerConfigOptions.STAIN_TRACE_FILE_FLUSH_INTERVAL_SECONDS.defaultValue();

    private MetadataConfig metadataConfig = ServerConfigOptions.METADATA.defaultValue();

    public void setBackupCount(int newBackupCount) {
        checkBackupCount(newBackupCount, 0);
        this.backupCount = newBackupCount;
    }

    public void setScheduleStrategy(ScheduleStrategy scheduleStrategy) {
        this.scheduleStrategy = scheduleStrategy;
    }

    public void setPrintExecutionInfoInterval(int printExecutionInfoInterval) {
        checkPositive(
                printExecutionInfoInterval,
                ServerConfigOptions.MasterServerConfigOptions.PRINT_EXECUTION_INFO_INTERVAL
                        + " must be > 0");
        this.printExecutionInfoInterval = printExecutionInfoInterval;
    }

    public void setPrintJobMetricsInfoInterval(int printJobMetricsInfoInterval) {
        checkPositive(
                printJobMetricsInfoInterval,
                ServerConfigOptions.MasterServerConfigOptions.PRINT_JOB_METRICS_INFO_INTERVAL
                        + " must be > 0");
        this.printJobMetricsInfoInterval = printJobMetricsInfoInterval;
    }

    public void setHealthMetricsTimeoutSeconds(int healthMetricsTimeoutSeconds) {
        checkPositive(
                healthMetricsTimeoutSeconds,
                ServerConfigOptions.MasterServerConfigOptions.HEALTH_METRICS_TIMEOUT_SECONDS
                        + " must be > 0");
        this.healthMetricsTimeoutSeconds = healthMetricsTimeoutSeconds;
    }

    public void setJobMetricsBackupInterval(int jobMetricsBackupInterval) {
        checkPositive(
                jobMetricsBackupInterval,
                ServerConfigOptions.MasterServerConfigOptions.JOB_METRICS_BACKUP_INTERVAL
                        + " must be > 0");
        this.jobMetricsBackupInterval = jobMetricsBackupInterval;
    }

    public void setJobMetricsPartitionCount(int jobMetricsPartitionCount) {
        checkPositive(
                jobMetricsPartitionCount,
                ServerConfigOptions.MasterServerConfigOptions.JOB_METRICS_PARTITION_COUNT.key()
                        + " must be > 0");
        this.jobMetricsPartitionCount = jobMetricsPartitionCount;
    }

    public void setReportNonTerminalJobState(boolean reportNonTerminalJobState) {
        this.reportNonTerminalJobState = reportNonTerminalJobState;
    }

    public void setTaskExecutionThreadShareMode(ThreadShareMode taskExecutionThreadShareMode) {
        checkNotNull(queueType);
        this.taskExecutionThreadShareMode = taskExecutionThreadShareMode;
    }

    public void setHistoryJobExpireMinutes(int historyJobExpireMinutes) {
        checkPositive(
                historyJobExpireMinutes,
                ServerConfigOptions.MasterServerConfigOptions.HISTORY_JOB_EXPIRE_MINUTES
                        + " must be > 0");
        this.historyJobExpireMinutes = historyJobExpireMinutes;
    }

    public void setStateCleanupDelayMillis(long stateCleanupDelayMillis) {
        if (stateCleanupDelayMillis < 0) {
            throw new IllegalArgumentException(
                    ServerConfigOptions.MasterServerConfigOptions.STATE_CLEANUP_DELAY_MILLIS
                            + " must be >= 0");
        }
        this.stateCleanupDelayMillis = stateCleanupDelayMillis;
    }

    public EngineConfig setQueueType(QueueType queueType) {
        checkNotNull(queueType);
        this.queueType = queueType;
        return this;
    }

    public enum ClusterRole {
        MASTER_AND_WORKER,
        MASTER,
        WORKER
    }

    public EngineConfig setEventReportHttpApi(String eventReportHttpApi) {
        this.eventReportHttpApi = eventReportHttpApi;
        return this;
    }

    public EngineConfig setEventReportHttpHeaders(Map<String, String> eventReportHttpHeaders) {
        this.eventReportHttpHeaders = eventReportHttpHeaders;
        return this;
    }

    public void setJobProcessLimit(int limit) {
        if (limit < 0) {
            throw new IllegalArgumentException("job-process-limit must be non-negative");
        }
        this.jobProcessLimit = limit;
    }

    /** Existing workers keep their configured heap as the admission ceiling until opted in. */
    public int jobProcessHeapLimitMb() {
        if (jobProcessMaxHeapMb == 0) {
            return jobProcessHeapMb;
        }
        if (jobProcessMaxHeapMb < jobProcessHeapMb) {
            throw new IllegalArgumentException(
                    "job-process-max-heap-mb must be zero or at least job-process-heap-mb");
        }
        return jobProcessMaxHeapMb;
    }

    public void setJobProcessHeapMb(int heap) {
        checkPositive(heap, "job-process-heap-mb must be positive");
        this.jobProcessHeapMb = heap;
    }

    public void setTimerFlushPoolSize(int timerFlushPoolSize) {
        checkPositive(
                timerFlushPoolSize,
                ServerConfigOptions.WorkerServerConfigOptions.TIMER_FLUSH_POOL_SIZE.key()
                        + " must be > 0");
        this.timerFlushPoolSize = timerFlushPoolSize;
    }

    public void setStainTraceSampleRate(int stainTraceSampleRate) {
        checkPositive(
                stainTraceSampleRate, ServerConfigOptions.STAIN_TRACE_SAMPLE_RATE + " must be > 0");
        this.stainTraceSampleRate = stainTraceSampleRate;
    }

    public void setStainTraceMaxTracesPerSecondPerWorker(
            int stainTraceMaxTracesPerSecondPerWorker) {
        if (stainTraceMaxTracesPerSecondPerWorker < 0) {
            throw new IllegalArgumentException(
                    ServerConfigOptions.STAIN_TRACE_MAX_TRACES_PER_SECOND_PER_WORKER
                            + " must be >= 0");
        }
        this.stainTraceMaxTracesPerSecondPerWorker = stainTraceMaxTracesPerSecondPerWorker;
    }

    public void setStainTraceMaxEntriesPerTrace(int stainTraceMaxEntriesPerTrace) {
        checkPositive(
                stainTraceMaxEntriesPerTrace,
                ServerConfigOptions.STAIN_TRACE_MAX_ENTRIES_PER_TRACE + " must be > 0");
        this.stainTraceMaxEntriesPerTrace = stainTraceMaxEntriesPerTrace;
    }

    public void setStainTracePropagateToAllSplits(boolean stainTracePropagateToAllSplits) {
        this.stainTracePropagateToAllSplits = stainTracePropagateToAllSplits;
    }

    public String getStainTraceFileBasePath() {
        return stainTraceFileBasePath;
    }

    public void setStainTraceFileBasePath(String stainTraceFileBasePath) {
        this.stainTraceFileBasePath = stainTraceFileBasePath;
    }

    public void setStainTraceFileMaxEventsPerFile(int stainTraceFileMaxEventsPerFile) {
        checkPositive(
                stainTraceFileMaxEventsPerFile,
                ServerConfigOptions.STAIN_TRACE_FILE_MAX_EVENTS_PER_FILE + " must be > 0");
        this.stainTraceFileMaxEventsPerFile = stainTraceFileMaxEventsPerFile;
    }

    public void setStainTraceFileMaxSizeMb(int stainTraceFileMaxSizeMb) {
        checkPositive(
                stainTraceFileMaxSizeMb,
                ServerConfigOptions.STAIN_TRACE_FILE_MAX_SIZE_MB + " must be > 0");
        this.stainTraceFileMaxSizeMb = stainTraceFileMaxSizeMb;
    }

    public void setStainTraceFileFlushIntervalSeconds(int stainTraceFileFlushIntervalSeconds) {
        checkPositive(
                stainTraceFileFlushIntervalSeconds,
                ServerConfigOptions.STAIN_TRACE_FILE_FLUSH_INTERVAL_SECONDS + " must be > 0");
        this.stainTraceFileFlushIntervalSeconds = stainTraceFileFlushIntervalSeconds;
    }
}
