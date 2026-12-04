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

import org.apache.seatunnel.shade.org.apache.commons.lang3.StringUtils;

import org.apache.seatunnel.api.metadata.MetadataConfig;
import org.apache.seatunnel.api.metadata.MetadataOptions;
import org.apache.seatunnel.engine.common.config.cluster.ClusterBackend;
import org.apache.seatunnel.engine.common.config.cluster.ClusterConfig;
import org.apache.seatunnel.engine.common.config.cluster.ClusterDurations;
import org.apache.seatunnel.engine.common.config.cluster.ClusterWorkerConfig;
import org.apache.seatunnel.engine.common.config.cluster.ControllerConfig;
import org.apache.seatunnel.engine.common.config.cluster.ControllerVoter;
import org.apache.seatunnel.engine.common.config.server.AllocateStrategy;
import org.apache.seatunnel.engine.common.config.server.CheckpointConfig;
import org.apache.seatunnel.engine.common.config.server.CheckpointStorageConfig;
import org.apache.seatunnel.engine.common.config.server.ConnectorJarHAStorageConfig;
import org.apache.seatunnel.engine.common.config.server.ConnectorJarStorageConfig;
import org.apache.seatunnel.engine.common.config.server.ConnectorJarStorageMode;
import org.apache.seatunnel.engine.common.config.server.CoordinatorServiceConfig;
import org.apache.seatunnel.engine.common.config.server.DedicatedWorkerConfig;
import org.apache.seatunnel.engine.common.config.server.DedicatedWorkerOptions;
import org.apache.seatunnel.engine.common.config.server.HttpConfig;
import org.apache.seatunnel.engine.common.config.server.QueueType;
import org.apache.seatunnel.engine.common.config.server.ScheduleStrategy;
import org.apache.seatunnel.engine.common.config.server.ServerConfigOptions;
import org.apache.seatunnel.engine.common.config.server.SlotServiceConfig;
import org.apache.seatunnel.engine.common.config.server.TelemetryConfig;
import org.apache.seatunnel.engine.common.config.server.TelemetryLogsConfig;
import org.apache.seatunnel.engine.common.config.server.TelemetryMetricConfig;
import org.apache.seatunnel.engine.common.config.server.ThreadShareMode;
import org.apache.seatunnel.engine.common.config.server.WorkerMode;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.w3c.dom.NamedNodeMap;
import org.w3c.dom.Node;
import org.w3c.dom.NodeList;

import com.hazelcast.config.InvalidConfigurationException;
import com.hazelcast.internal.config.AbstractDomConfigProcessor;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import static com.hazelcast.internal.config.DomConfigHelper.childElements;
import static com.hazelcast.internal.config.DomConfigHelper.cleanNodeName;
import static com.hazelcast.internal.config.DomConfigHelper.getBooleanValue;
import static com.hazelcast.internal.config.DomConfigHelper.getIntegerValue;

/** Builds {@link SeaTunnelConfig} from the YAML DOM tree used by the engine startup path. */
public class YamlSeaTunnelDomConfigProcessor extends AbstractDomConfigProcessor {
    private static final Logger LOGGER =
            LoggerFactory.getLogger(YamlSeaTunnelDomConfigProcessor.class);

    private final SeaTunnelConfig config;

    YamlSeaTunnelDomConfigProcessor(boolean domLevel3, SeaTunnelConfig config) {
        super(domLevel3);
        this.config = config;
    }

    @Override
    public void buildConfig(Node rootNode) {
        for (Node node : childElements(rootNode)) {
            String nodeName = cleanNodeName(node);
            if (occurrenceSet.contains(nodeName)) {
                throw new InvalidConfigurationException(
                        "Duplicate '" + nodeName + "' definition found in the configuration.");
            }
            if (handleNode(node, nodeName)) {
                continue;
            }
            if (!SeaTunnelConfigSections.canOccurMultipleTimes(nodeName)) {
                occurrenceSet.add(nodeName);
            }
        }
    }

    private boolean handleNode(Node node, String name) {
        if (SeaTunnelConfigSections.ENGINE.isEqual(name)) {
            parseEngineConfig(node, config);
        } else {
            return true;
        }
        return false;
    }

    private SlotServiceConfig parseSlotServiceConfig(Node slotServiceNode) {
        SlotServiceConfig slotServiceConfig = new SlotServiceConfig();
        for (Node node : childElements(slotServiceNode)) {
            String name = cleanNodeName(node);
            if (ServerConfigOptions.WorkerServerConfigOptions.DYNAMIC_SLOT.key().equals(name)) {
                slotServiceConfig.setDynamicSlot(getBooleanValue(getTextContent(node)));
            } else if (ServerConfigOptions.WorkerServerConfigOptions.SLOT_NUM.key().equals(name)) {
                slotServiceConfig.setSlotNum(
                        getIntegerValue(
                                ServerConfigOptions.WorkerServerConfigOptions.SLOT_NUM.key(),
                                getTextContent(node)));
            } else if (ServerConfigOptions.MasterServerConfigOptions.SLOT_ALLOCATE_STRATEGY
                    .key()
                    .equals(name)) {
                slotServiceConfig.setAllocateStrategy(
                        AllocateStrategy.valueOf(getTextContent(node).toUpperCase()));
            } else {
                LOGGER.warn("Unrecognized element: " + name);
            }
        }
        return slotServiceConfig;
    }

    private CoordinatorServiceConfig parseCoordinatorServiceConfig(Node coordinatorServiceNode) {
        CoordinatorServiceConfig coordinatorServiceConfig = new CoordinatorServiceConfig();
        for (Node node : childElements(coordinatorServiceNode)) {
            String name = cleanNodeName(node);
            if (ServerConfigOptions.MasterServerConfigOptions.MAX_THREAD_NUM.key().equals(name)) {
                coordinatorServiceConfig.setMaxThreadNum(
                        getIntegerValue(
                                ServerConfigOptions.MasterServerConfigOptions.MAX_THREAD_NUM.key(),
                                getTextContent(node)));
            } else if (ServerConfigOptions.MasterServerConfigOptions.CORE_THREAD_NUM
                    .key()
                    .equals(name)) {
                coordinatorServiceConfig.setCoreThreadNum(
                        getIntegerValue(
                                ServerConfigOptions.MasterServerConfigOptions.CORE_THREAD_NUM.key(),
                                getTextContent(node)));
            } else {
                LOGGER.warn("Unrecognized element: " + name);
            }
        }
        return coordinatorServiceConfig;
    }

    /** Parses the dedicated-worker section, keeping cluster defaults for omitted keys. */
    private DedicatedWorkerConfig parseDedicatedWorkerConfig(Node dedicatedWorkerNode) {
        DedicatedWorkerConfig.DedicatedWorkerConfigBuilder builder =
                new DedicatedWorkerConfig().toBuilder();
        for (Node node : childElements(dedicatedWorkerNode)) {
            String name = cleanNodeName(node);
            String value = getTextContent(node);
            switch (name) {
                case "default-memory-mb":
                    builder.defaultMemoryMb(
                            getIntegerValue(DedicatedWorkerOptions.DEFAULT_MEMORY_MB.key(), value));
                    break;
                case "default-cpu-cores":
                    builder.defaultCpuCores(
                            getIntegerValue(DedicatedWorkerOptions.DEFAULT_CPU_CORES.key(), value));
                    break;
                case "default-slots":
                    builder.defaultSlots(
                            getIntegerValue(DedicatedWorkerOptions.DEFAULT_SLOTS.key(), value));
                    break;
                case "startup-timeout-millis":
                    builder.startupTimeoutMillis(Long.parseLong(value.trim()));
                    break;
                case "max-count-per-job":
                    builder.maxCountPerJob(
                            getIntegerValue(DedicatedWorkerOptions.MAX_COUNT_PER_JOB.key(), value));
                    break;
                case "max-memory-mb-per-worker":
                    builder.maxMemoryMbPerWorker(
                            getIntegerValue(
                                    DedicatedWorkerOptions.MAX_MEMORY_MB_PER_WORKER.key(), value));
                    break;
                case "max-memory-mb-per-host":
                    builder.maxMemoryMbPerHost(
                            getIntegerValue(
                                    DedicatedWorkerOptions.MAX_MEMORY_MB_PER_HOST.key(), value));
                    break;
                case "max-concurrent-launches-per-host":
                    builder.maxConcurrentLaunchesPerHost(
                            getIntegerValue(
                                    DedicatedWorkerOptions.MAX_CONCURRENT_LAUNCHES_PER_HOST.key(),
                                    value));
                    break;
                case "restart-backoff-millis":
                    builder.restartBackoffMillis(Long.parseLong(value.trim()));
                    break;
                case "restart-backoff-max-millis":
                    builder.restartBackoffMaxMillis(Long.parseLong(value.trim()));
                    break;
                case "max-consecutive-startup-failures":
                    builder.maxConsecutiveStartupFailures(
                            getIntegerValue(
                                    DedicatedWorkerOptions.MAX_CONSECUTIVE_STARTUP_FAILURES.key(),
                                    value));
                    break;
                case "port-range":
                    builder.portRange(value.trim());
                    break;
                default:
                    LOGGER.warn("Unrecognized element: dedicated-worker." + name);
            }
        }
        return builder.build();
    }

    /**
     * Parses the cluster section that selects the control plane and describes the quorum peers.
     *
     * <p>Omitted keys keep the defaults of {@link ClusterConfig}, so a deployment that never edits
     * this section continues to run the Hazelcast control plane.
     */
    private ClusterConfig parseClusterConfig(Node clusterNode) {
        ClusterConfig clusterConfig = new ClusterConfig();
        for (Node node : childElements(clusterNode)) {
            String name = cleanNodeName(node);
            String value = getTextContent(node);
            switch (name) {
                case "backend":
                    clusterConfig.setBackend(ClusterBackend.fromString(value));
                    break;
                case "name":
                    clusterConfig.setName(value);
                    break;
                case "node-id":
                    clusterConfig.setNodeId(value);
                    break;
                case "controller":
                    clusterConfig.setController(parseControllerConfig(node));
                    break;
                case "worker":
                    clusterConfig.setWorker(parseClusterWorkerConfig(node));
                    break;
                default:
                    LOGGER.warn("Unrecognized element: cluster." + name);
            }
        }
        return clusterConfig;
    }

    private ControllerConfig parseControllerConfig(Node controllerNode) {
        ControllerConfig controllerConfig = new ControllerConfig();
        for (Node node : childElements(controllerNode)) {
            String name = cleanNodeName(node);
            String value = getTextContent(node);
            switch (name) {
                case "voters":
                    controllerConfig.setVoters(parseVoters(node));
                    break;
                case "metadata-dir":
                    controllerConfig.setMetadataDirectory(value);
                    break;
                case "coordinator-eligible":
                    controllerConfig.setCoordinatorEligible(getBooleanValue(value));
                    break;
                case "election-timeout":
                    controllerConfig.setElectionTimeoutMillis(
                            ClusterDurations.parseMillis(
                                    value, "cluster.controller.election-timeout"));
                    break;
                case "rpc-port":
                    controllerConfig.setRpcPort(
                            getIntegerValue("cluster.controller.rpc-port", value));
                    break;
                default:
                    LOGGER.warn("Unrecognized element: cluster.controller." + name);
            }
        }
        return controllerConfig;
    }

    /**
     * Reads voters from a YAML sequence or from a comma-separated scalar.
     *
     * <p>Sequence elements have no node name in the YAML DOM adapter, so their text content is read
     * directly instead of going through {@code childElements}.
     */
    private List<ControllerVoter> parseVoters(Node votersNode) {
        List<String> values = new ArrayList<>();
        org.w3c.dom.NodeList children = votersNode.getChildNodes();
        if (children.getLength() == 0) {
            values.add(getTextContent(votersNode));
        } else {
            for (int i = 0; i < children.getLength(); i++) {
                values.add(getTextContent(children.item(i)));
            }
        }
        List<ControllerVoter> voters = new ArrayList<>();
        for (String value : values) {
            // A YAML sequence yields one entry per element; a scalar is accepted as a
            // comma-separated list for environments that render configuration as a string.
            for (String entry : value.split(",")) {
                if (entry != null && !entry.trim().isEmpty()) {
                    voters.add(ControllerVoter.parse(entry));
                }
            }
        }
        if (voters.isEmpty()) {
            throw new IllegalArgumentException(
                    "cluster.controller.voters must list at least one voter");
        }
        return voters;
    }

    private ClusterWorkerConfig parseClusterWorkerConfig(Node workerNode) {
        ClusterWorkerConfig workerConfig = new ClusterWorkerConfig();
        for (Node node : childElements(workerNode)) {
            String name = cleanNodeName(node);
            String value = getTextContent(node);
            switch (name) {
                case "heartbeat-interval":
                    workerConfig.setHeartbeatIntervalMillis(
                            ClusterDurations.parseMillis(
                                    value, "cluster.worker.heartbeat-interval"));
                    break;
                case "lease-timeout":
                    workerConfig.setLeaseTimeoutMillis(
                            ClusterDurations.parseMillis(value, "cluster.worker.lease-timeout"));
                    break;
                case "rpc-failure-threshold":
                    workerConfig.setRpcFailureThreshold(
                            getIntegerValue("cluster.worker.rpc-failure-threshold", value));
                    break;
                case "host":
                    workerConfig.setHost(value);
                    break;
                case "rpc-port":
                    workerConfig.setRpcPort(getIntegerValue("cluster.worker.rpc-port", value));
                    break;
                default:
                    LOGGER.warn("Unrecognized element: cluster.worker." + name);
            }
        }
        return workerConfig;
    }

    /**
     * Parses the top-level engine section, including stain trace sampling and file output options.
     */
    private void parseEngineConfig(Node engineNode, SeaTunnelConfig config) {
        final EngineConfig engineConfig = config.getEngineConfig();
        for (Node node : childElements(engineNode)) {
            String name = cleanNodeName(node);
            if (ServerConfigOptions.MasterServerConfigOptions.BACKUP_COUNT.key().equals(name)) {
                engineConfig.setBackupCount(
                        getIntegerValue(
                                ServerConfigOptions.MasterServerConfigOptions.BACKUP_COUNT.key(),
                                getTextContent(node)));
            } else if (ServerConfigOptions.WorkerServerConfigOptions.QUEUE_TYPE
                    .key()
                    .equals(name)) {
                engineConfig.setQueueType(
                        QueueType.valueOf(getTextContent(node).toUpperCase(Locale.ROOT)));
            } else if (ServerConfigOptions.MasterServerConfigOptions.PRINT_EXECUTION_INFO_INTERVAL
                    .key()
                    .equals(name)) {
                engineConfig.setPrintExecutionInfoInterval(
                        getIntegerValue(
                                ServerConfigOptions.MasterServerConfigOptions
                                        .PRINT_EXECUTION_INFO_INTERVAL
                                        .key(),
                                getTextContent(node)));
            } else if (ServerConfigOptions.MasterServerConfigOptions.PRINT_JOB_METRICS_INFO_INTERVAL
                    .key()
                    .equals(name)) {
                engineConfig.setPrintJobMetricsInfoInterval(
                        getIntegerValue(
                                ServerConfigOptions.MasterServerConfigOptions
                                        .PRINT_JOB_METRICS_INFO_INTERVAL
                                        .key(),
                                getTextContent(node)));
            } else if (ServerConfigOptions.MasterServerConfigOptions.JOB_METRICS_BACKUP_INTERVAL
                    .key()
                    .equals(name)) {
                engineConfig.setJobMetricsBackupInterval(
                        getIntegerValue(
                                ServerConfigOptions.MasterServerConfigOptions
                                        .JOB_METRICS_BACKUP_INTERVAL
                                        .key(),
                                getTextContent(node)));
            } else if (ServerConfigOptions.MasterServerConfigOptions.JOB_METRICS_PARTITION_COUNT
                    .key()
                    .equals(name)) {
                engineConfig.setJobMetricsPartitionCount(
                        getIntegerValue(
                                ServerConfigOptions.MasterServerConfigOptions
                                        .JOB_METRICS_PARTITION_COUNT
                                        .key(),
                                getTextContent(node)));
            } else if (ServerConfigOptions.WorkerServerConfigOptions
                    .TASK_EXECUTION_THREAD_SHARE_MODE
                    .key()
                    .equals(name)) {
                String mode = getTextContent(node).toUpperCase(Locale.ROOT);
                if (!Arrays.asList("ALL", "OFF", "PART").contains(mode)) {
                    throw new IllegalArgumentException(
                            ServerConfigOptions.WorkerServerConfigOptions
                                            .TASK_EXECUTION_THREAD_SHARE_MODE
                                    + " must in [ALL, OFF, PART]");
                }
                engineConfig.setTaskExecutionThreadShareMode(ThreadShareMode.valueOf(mode));
            } else if (ServerConfigOptions.WorkerServerConfigOptions.SLOT_SERVICE
                    .key()
                    .equals(name)) {
                engineConfig.setSlotServiceConfig(parseSlotServiceConfig(node));
            } else if (ServerConfigOptions.WorkerServerConfigOptions.TIMER_FLUSH_POOL_SIZE
                    .key()
                    .equals(name)) {
                engineConfig.setTimerFlushPoolSize(
                        getIntegerValue(
                                ServerConfigOptions.WorkerServerConfigOptions.TIMER_FLUSH_POOL_SIZE
                                        .key(),
                                getTextContent(node)));
            } else if (ServerConfigOptions.MasterServerConfigOptions.CHECKPOINT
                    .key()
                    .equals(name)) {
                engineConfig.setCheckpointConfig(parseCheckpointConfig(node));
            } else if (ServerConfigOptions.MasterServerConfigOptions.HISTORY_JOB_EXPIRE_MINUTES
                    .key()
                    .equals(name)) {
                engineConfig.setHistoryJobExpireMinutes(
                        getIntegerValue(
                                ServerConfigOptions.MasterServerConfigOptions
                                        .HISTORY_JOB_EXPIRE_MINUTES
                                        .key(),
                                getTextContent(node)));
            } else if (ServerConfigOptions.MasterServerConfigOptions.STATE_CLEANUP_DELAY_MILLIS
                    .key()
                    .equals(name)) {
                engineConfig.setStateCleanupDelayMillis(Long.parseLong(getTextContent(node)));
            } else if (ServerConfigOptions.MasterServerConfigOptions.HEALTH_METRICS_TIMEOUT_SECONDS
                    .key()
                    .equals(name)) {
                engineConfig.setHealthMetricsTimeoutSeconds(
                        getIntegerValue(
                                ServerConfigOptions.MasterServerConfigOptions
                                        .HEALTH_METRICS_TIMEOUT_SECONDS
                                        .key(),
                                getTextContent(node)));
            } else if (ServerConfigOptions.MasterServerConfigOptions.CONNECTOR_JAR_STORAGE_CONFIG
                    .key()
                    .equals(name)) {
                engineConfig.setConnectorJarStorageConfig(parseConnectorJarStorageConfig(node));
            } else if (ServerConfigOptions.CLASSLOADER_CACHE_MODE.key().equals(name)) {
                engineConfig.setClassloaderCacheMode(getBooleanValue(getTextContent(node)));
            } else if (ServerConfigOptions.STAIN_TRACE_ENABLED.key().equals(name)) {
                engineConfig.setStainTraceEnabled(getBooleanValue(getTextContent(node)));
            } else if (ServerConfigOptions.STAIN_TRACE_SAMPLE_RATE.key().equals(name)
                    || "stain-trace-sample-interval".equals(name)) {
                // "stain-trace-sample-interval" is accepted as a backward-compatible alias
                engineConfig.setStainTraceSampleRate(
                        getIntegerValue(
                                ServerConfigOptions.STAIN_TRACE_SAMPLE_RATE.key(),
                                getTextContent(node)));
            } else if (ServerConfigOptions.STAIN_TRACE_MAX_TRACES_PER_SECOND_PER_WORKER
                    .key()
                    .equals(name)) {
                engineConfig.setStainTraceMaxTracesPerSecondPerWorker(
                        getIntegerValue(
                                ServerConfigOptions.STAIN_TRACE_MAX_TRACES_PER_SECOND_PER_WORKER
                                        .key(),
                                getTextContent(node)));
            } else if (ServerConfigOptions.STAIN_TRACE_MAX_ENTRIES_PER_TRACE.key().equals(name)) {
                engineConfig.setStainTraceMaxEntriesPerTrace(
                        getIntegerValue(
                                ServerConfigOptions.STAIN_TRACE_MAX_ENTRIES_PER_TRACE.key(),
                                getTextContent(node)));
            } else if (ServerConfigOptions.STAIN_TRACE_PROPAGATE_TO_ALL_SPLITS.key().equals(name)) {
                engineConfig.setStainTracePropagateToAllSplits(
                        getBooleanValue(getTextContent(node)));
            } else if (ServerConfigOptions.STAIN_TRACE_FILE_BASE_PATH.key().equals(name)) {
                engineConfig.setStainTraceFileBasePath(getTextContent(node));
            } else if (ServerConfigOptions.STAIN_TRACE_FILE_MAX_EVENTS_PER_FILE
                    .key()
                    .equals(name)) {
                engineConfig.setStainTraceFileMaxEventsPerFile(
                        getIntegerValue(
                                ServerConfigOptions.STAIN_TRACE_FILE_MAX_EVENTS_PER_FILE.key(),
                                getTextContent(node)));
            } else if (ServerConfigOptions.STAIN_TRACE_FILE_MAX_SIZE_MB.key().equals(name)) {
                engineConfig.setStainTraceFileMaxSizeMb(
                        getIntegerValue(
                                ServerConfigOptions.STAIN_TRACE_FILE_MAX_SIZE_MB.key(),
                                getTextContent(node)));
            } else if (ServerConfigOptions.STAIN_TRACE_FILE_FLUSH_INTERVAL_SECONDS
                    .key()
                    .equals(name)) {
                engineConfig.setStainTraceFileFlushIntervalSeconds(
                        getIntegerValue(
                                ServerConfigOptions.STAIN_TRACE_FILE_FLUSH_INTERVAL_SECONDS.key(),
                                getTextContent(node)));
            } else if (ServerConfigOptions.MasterServerConfigOptions.EVENT_REPORT_HTTP
                    .equalsIgnoreCase(name)) {
                NamedNodeMap attributes = node.getAttributes();
                Node urlNode =
                        attributes.getNamedItem(
                                ServerConfigOptions.MasterServerConfigOptions
                                        .EVENT_REPORT_HTTP_URL);
                if (urlNode != null) {
                    engineConfig.setEventReportHttpApi(getTextContent(urlNode));
                    Node headersNode =
                            attributes.getNamedItem(
                                    ServerConfigOptions.MasterServerConfigOptions
                                            .EVENT_REPORT_HTTP_HEADERS);
                    if (headersNode != null) {
                        Map<String, String> headers = new LinkedHashMap<>();
                        NodeList nodeList = headersNode.getChildNodes();
                        for (int i = 0; i < nodeList.getLength(); i++) {
                            Node item = nodeList.item(i);
                            headers.put(cleanNodeName(item), getTextContent(item));
                        }
                        engineConfig.setEventReportHttpHeaders(headers);
                    }

                    Node reportNonTerminalJobStateNode =
                            attributes.getNamedItem(
                                    ServerConfigOptions.MasterServerConfigOptions
                                            .REPORT_NON_TERMINAL_JOB_STATE);
                    if (reportNonTerminalJobStateNode != null) {
                        engineConfig.setReportNonTerminalJobState(
                                getBooleanValue(getTextContent(reportNonTerminalJobStateNode)));
                    }
                }
            } else if (ServerConfigOptions.TELEMETRY.key().equals(name)) {
                engineConfig.setTelemetryConfig(parseTelemetryConfig(node));
            } else if (ServerConfigOptions.MasterServerConfigOptions.JOB_SCHEDULE_STRATEGY
                    .key()
                    .equals(name)) {
                engineConfig.setScheduleStrategy(
                        ScheduleStrategy.valueOf(getTextContent(node).toUpperCase(Locale.ROOT)));
            } else if (ServerConfigOptions.MasterServerConfigOptions.HTTP.key().equals(name)) {
                engineConfig.setHttpConfig(parseHttpConfig(node));
            } else if (ServerConfigOptions.METADATA.key().equals(name)) {
                engineConfig.setMetadataConfig(parseMetadataConfigConfig(node));
            } else if (ServerConfigOptions.MasterServerConfigOptions.COORDINATOR_SERVICE
                    .key()
                    .equals(name)) {
                engineConfig.setCoordinatorServiceConfig(parseCoordinatorServiceConfig(node));
            } else if (DedicatedWorkerOptions.WORKER_MODE.key().equals(name)) {
                engineConfig.setWorkerMode(WorkerMode.fromString(getTextContent(node)));
            } else if ("dedicated-worker".equals(name)) {
                engineConfig.setDedicatedWorkerConfig(parseDedicatedWorkerConfig(node));
            } else if ("cluster".equals(name)) {
                engineConfig.setClusterConfig(parseClusterConfig(node));
            } else {
                LOGGER.warn("Unrecognized element: " + name);
            }
        }

        if (engineConfig.getSlotServiceConfig().isDynamicSlot()) {
            // If dynamic slot is enabled, the schedule strategy must be REJECT
            LOGGER.info("Dynamic slot is enabled, the schedule strategy is set to REJECT");
            engineConfig.setScheduleStrategy(ScheduleStrategy.REJECT);
        }
    }

    private CheckpointConfig parseCheckpointConfig(Node checkpointNode) {
        CheckpointConfig checkpointConfig = new CheckpointConfig();
        for (Node node : childElements(checkpointNode)) {
            String name = cleanNodeName(node);
            if (ServerConfigOptions.MasterServerConfigOptions.CHECKPOINT_INTERVAL
                    .key()
                    .equals(name)) {
                checkpointConfig.setCheckpointInterval(
                        getIntegerValue(
                                ServerConfigOptions.MasterServerConfigOptions.CHECKPOINT_INTERVAL
                                        .key(),
                                getTextContent(node)));
            } else if (ServerConfigOptions.MasterServerConfigOptions.CHECKPOINT_TIMEOUT
                    .key()
                    .equals(name)) {
                checkpointConfig.setCheckpointTimeout(
                        getIntegerValue(
                                ServerConfigOptions.MasterServerConfigOptions.CHECKPOINT_TIMEOUT
                                        .key(),
                                getTextContent(node)));
            } else if (ServerConfigOptions.MasterServerConfigOptions.CHECKPOINT_MIN_PAUSE
                    .key()
                    .equals(name)) {
                checkpointConfig.setCheckpointMinPause(
                        getIntegerValue(
                                ServerConfigOptions.MasterServerConfigOptions.CHECKPOINT_MIN_PAUSE
                                        .key(),
                                getTextContent(node)));
            } else if (ServerConfigOptions.MasterServerConfigOptions.CHECKPOINT_MONITOR_HISTORY_SIZE
                    .key()
                    .equals(name)) {
                checkpointConfig.setMonitorHistorySize(
                        getIntegerValue(
                                ServerConfigOptions.MasterServerConfigOptions
                                        .CHECKPOINT_MONITOR_HISTORY_SIZE
                                        .key(),
                                getTextContent(node)));
            } else if (ServerConfigOptions.MasterServerConfigOptions
                    .SCHEMA_CHANGE_CHECKPOINT_TIMEOUT
                    .key()
                    .equals(name)) {
                checkpointConfig.setSchemaChangeCheckpointTimeout(
                        getIntegerValue(
                                ServerConfigOptions.MasterServerConfigOptions
                                        .SCHEMA_CHANGE_CHECKPOINT_TIMEOUT
                                        .key(),
                                getTextContent(node)));
            } else if (ServerConfigOptions.MasterServerConfigOptions.CHECKPOINT_STORAGE
                    .key()
                    .equals(name)) {
                checkpointConfig.setStorage(parseCheckpointStorageConfig(node));
            } else if (ServerConfigOptions.MasterServerConfigOptions
                    .CHECKPOINT_RETAIN_AFTER_JOB_CANCELLED
                    .key()
                    .equals(name)) {
                checkpointConfig.setRetainAfterJobCancelled(getBooleanValue(getTextContent(node)));
            } else {
                LOGGER.warn("Unrecognized element: " + name);
            }
        }

        return checkpointConfig;
    }

    private CheckpointStorageConfig parseCheckpointStorageConfig(Node checkpointStorageConfigNode) {
        CheckpointStorageConfig checkpointStorageConfig = new CheckpointStorageConfig();
        for (Node node : childElements(checkpointStorageConfigNode)) {
            String name = cleanNodeName(node);
            if (ServerConfigOptions.MasterServerConfigOptions.CHECKPOINT_STORAGE_TYPE
                    .key()
                    .equals(name)) {
                checkpointStorageConfig.setStorage(getTextContent(node));
            } else if (ServerConfigOptions.MasterServerConfigOptions.CHECKPOINT_STORAGE_MAX_RETAINED
                    .key()
                    .equals(name)) {
                checkpointStorageConfig.setMaxRetainedCheckpoints(
                        getIntegerValue(
                                ServerConfigOptions.MasterServerConfigOptions
                                        .CHECKPOINT_STORAGE_MAX_RETAINED
                                        .key(),
                                getTextContent(node)));
            } else if (ServerConfigOptions.MasterServerConfigOptions
                    .CHECKPOINT_STORAGE_PLUGIN_CONFIG
                    .key()
                    .equals(name)) {
                Map<String, String> pluginConfig = parseCheckpointPluginConfig(node);
                checkpointStorageConfig.setStoragePluginConfig(pluginConfig);
            } else {
                LOGGER.warn("Unrecognized element: " + name);
            }
        }
        return checkpointStorageConfig;
    }

    /**
     * Parse checkpoint plugin config.
     *
     * @param checkpointPluginConfigNode checkpoint plugin config node
     * @return checkpoint plugin config
     */
    private Map<String, String> parseCheckpointPluginConfig(Node checkpointPluginConfigNode) {
        Map<String, String> checkpointPluginConfig = new HashMap<>();
        for (Node node : childElements(checkpointPluginConfigNode)) {
            String name = node.getNodeName();
            checkpointPluginConfig.put(name, getTextContent(node));
        }
        return checkpointPluginConfig;
    }

    private ConnectorJarStorageConfig parseConnectorJarStorageConfig(
            Node connectorJarStorageConfigNode) {
        ConnectorJarStorageConfig connectorJarStorageConfig = new ConnectorJarStorageConfig();
        for (Node node : childElements(connectorJarStorageConfigNode)) {
            String name = cleanNodeName(node);
            if (ServerConfigOptions.MasterServerConfigOptions.ENABLE_CONNECTOR_JAR_STORAGE
                    .key()
                    .equals(name)) {
                connectorJarStorageConfig.setEnable(getBooleanValue(getTextContent(node)));
            } else if (ServerConfigOptions.MasterServerConfigOptions.CONNECTOR_JAR_STORAGE_MODE
                    .key()
                    .equals(name)) {
                String mode = getTextContent(node).toUpperCase();
                if (StringUtils.isNotBlank(mode)
                        && !Arrays.asList("SHARED", "ISOLATED").contains(mode)) {
                    throw new IllegalArgumentException(
                            ServerConfigOptions.MasterServerConfigOptions.CONNECTOR_JAR_STORAGE_MODE
                                    + " must in [SHARED, ISOLATED]");
                }
                connectorJarStorageConfig.setStorageMode(ConnectorJarStorageMode.valueOf(mode));
            } else if (ServerConfigOptions.MasterServerConfigOptions.CONNECTOR_JAR_STORAGE_PATH
                    .key()
                    .equals(name)) {
                connectorJarStorageConfig.setStoragePath(getTextContent(node));
            } else if (ServerConfigOptions.MasterServerConfigOptions
                    .CONNECTOR_JAR_CLEANUP_TASK_INTERVAL
                    .key()
                    .equals(name)) {
                connectorJarStorageConfig.setCleanupTaskInterval(
                        getIntegerValue(
                                ServerConfigOptions.MasterServerConfigOptions
                                        .CONNECTOR_JAR_CLEANUP_TASK_INTERVAL
                                        .key(),
                                getTextContent(node)));
            } else if (ServerConfigOptions.MasterServerConfigOptions.CONNECTOR_JAR_EXPIRY_TIME
                    .key()
                    .equals(name)) {
                connectorJarStorageConfig.setConnectorJarExpiryTime(
                        getIntegerValue(
                                ServerConfigOptions.MasterServerConfigOptions
                                        .CONNECTOR_JAR_EXPIRY_TIME
                                        .key(),
                                getTextContent(node)));
            } else if (ServerConfigOptions.MasterServerConfigOptions.CONNECTOR_JAR_HA_STORAGE_CONFIG
                    .key()
                    .equals(name)) {
                connectorJarStorageConfig.setConnectorJarHAStorageConfig(
                        parseConnectorJarHAStorageConfig(node));
            } else {
                LOGGER.warn("Unrecognized element: " + name);
            }
        }
        return connectorJarStorageConfig;
    }

    private ConnectorJarHAStorageConfig parseConnectorJarHAStorageConfig(
            Node connectorJarHAStorageConfigNode) {
        ConnectorJarHAStorageConfig connectorJarHAStorageConfig = new ConnectorJarHAStorageConfig();
        for (Node node : childElements(connectorJarHAStorageConfigNode)) {
            String name = cleanNodeName(node);
            if (ServerConfigOptions.MasterServerConfigOptions.CONNECTOR_JAR_HA_STORAGE_TYPE
                    .key()
                    .equals(name)) {
                String type = getTextContent(node);
                if (StringUtils.isNotBlank(type)
                        && !Arrays.asList("localfile", "hdfs").contains(type)) {
                    throw new IllegalArgumentException(
                            ServerConfigOptions.MasterServerConfigOptions
                                            .CONNECTOR_JAR_HA_STORAGE_TYPE
                                    + " must in [localfile, hdfs]");
                }
                connectorJarHAStorageConfig.setType(type);
            } else if (ServerConfigOptions.MasterServerConfigOptions
                    .CONNECTOR_JAR_HA_STORAGE_PLUGIN_CONFIG
                    .key()
                    .equals(name)) {
                Map<String, String> connectorJarHAStoragePluginConfig =
                        parseConnectorJarHAStoragePluginConfig(node);
                connectorJarHAStorageConfig.setStoragePluginConfig(
                        connectorJarHAStoragePluginConfig);
            } else {
                LOGGER.warn("Unrecognized element: " + name);
            }
        }
        return connectorJarHAStorageConfig;
    }

    private Map<String, String> parseConnectorJarHAStoragePluginConfig(
            Node connectorJarHAStoragePluginConfigNode) {
        Map<String, String> connectorJarHAStoragePluginConfig = new HashMap<>();
        for (Node node : childElements(connectorJarHAStoragePluginConfigNode)) {
            String name = node.getNodeName();
            connectorJarHAStoragePluginConfig.put(name, getTextContent(node));
        }
        return connectorJarHAStoragePluginConfig;
    }

    private TelemetryConfig parseTelemetryConfig(Node telemetryNode) {
        TelemetryConfig telemetryConfig = new TelemetryConfig();
        for (Node node : childElements(telemetryNode)) {
            String name = cleanNodeName(node);
            if (ServerConfigOptions.TELEMETRY_METRIC.key().equals(name)) {
                telemetryConfig.setMetric(parseTelemetryMetricConfig(node));
            } else if (ServerConfigOptions.TELEMETRY_LOGS.key().equals(name)) {
                telemetryConfig.setLogs(parseTelemetryLogsConfig(node));
            } else {
                LOGGER.warn("Unrecognized element: " + name);
            }
        }

        return telemetryConfig;
    }

    private TelemetryMetricConfig parseTelemetryMetricConfig(Node metricNode) {
        TelemetryMetricConfig metricConfig = new TelemetryMetricConfig();
        for (Node node : childElements(metricNode)) {
            String name = cleanNodeName(node);
            if (ServerConfigOptions.TELEMETRY_METRIC_ENABLED.key().equals(name)) {
                metricConfig.setEnabled(getBooleanValue(getTextContent(node)));
            } else {
                LOGGER.warn("Unrecognized element: " + name);
            }
        }

        return metricConfig;
    }

    private TelemetryLogsConfig parseTelemetryLogsConfig(Node logsNode) {
        TelemetryLogsConfig logsConfig = new TelemetryLogsConfig();
        for (Node node : childElements(logsNode)) {
            String name = cleanNodeName(node);
            if (ServerConfigOptions.TELEMETRY_LOGS_SCHEDULED_DELETION_ENABLE.key().equals(name)) {
                logsConfig.setEnabled(getBooleanValue(getTextContent(node)));
            } else {
                LOGGER.warn("Unrecognized element: " + name);
            }
        }

        return logsConfig;
    }

    private HttpConfig parseHttpConfig(Node httpNode) {
        HttpConfig httpConfig = new HttpConfig();
        for (Node node : childElements(httpNode)) {
            String name = cleanNodeName(node);
            if (ServerConfigOptions.MasterServerConfigOptions.PORT.key().equals(name)) {
                httpConfig.setPort(
                        getIntegerValue(
                                ServerConfigOptions.MasterServerConfigOptions.PORT.key(),
                                getTextContent(node)));
            } else if (ServerConfigOptions.MasterServerConfigOptions.CONTEXT_PATH
                    .key()
                    .equals(name)) {
                httpConfig.setContextPath(getTextContent(node));
            } else if (ServerConfigOptions.MasterServerConfigOptions.ENABLE_HTTP
                    .key()
                    .equals(name)) {
                httpConfig.setEnabled(getBooleanValue(getTextContent(node)));
            } else if (ServerConfigOptions.MasterServerConfigOptions.ENABLE_DYNAMIC_PORT
                    .key()
                    .equals(name)) {
                httpConfig.setEnableDynamicPort(getBooleanValue(getTextContent(node)));
            } else if (ServerConfigOptions.MasterServerConfigOptions.PORT_RANGE
                    .key()
                    .equals(name)) {
                httpConfig.setPortRange(
                        getIntegerValue(
                                ServerConfigOptions.MasterServerConfigOptions.PORT_RANGE.key(),
                                getTextContent(node)));
            } else if (ServerConfigOptions.MasterServerConfigOptions.ENABLE_HTTPS
                    .key()
                    .equals(name)) {
                httpConfig.setEnableHttps(getBooleanValue(getTextContent(node)));
            } else if (ServerConfigOptions.MasterServerConfigOptions.HTTPS_PORT
                    .key()
                    .equals(name)) {
                httpConfig.setHttpsPort(
                        getIntegerValue(
                                ServerConfigOptions.MasterServerConfigOptions.HTTPS_PORT.key(),
                                getTextContent(node)));
            } else if (ServerConfigOptions.MasterServerConfigOptions.KEY_STORE_PATH
                    .key()
                    .equals(name)) {
                httpConfig.setKeyStorePath(getTextContent(node));
            } else if (ServerConfigOptions.MasterServerConfigOptions.KEY_STORE_PASSWORD
                    .key()
                    .equals(name)) {
                httpConfig.setKeyStorePassword(getTextContent(node));
            } else if (ServerConfigOptions.MasterServerConfigOptions.KEY_MANAGER_PASSWORD
                    .key()
                    .equals(name)) {
                httpConfig.setKeyManagerPassword(getTextContent(node));
            } else if (ServerConfigOptions.MasterServerConfigOptions.TRUST_STORE_PATH
                    .key()
                    .equals(name)) {
                httpConfig.setTrustStorePath(getTextContent(node));
            } else if (ServerConfigOptions.MasterServerConfigOptions.TRUST_STORE_PASSWORD
                    .key()
                    .equals(name)) {
                httpConfig.setTrustStorePassword(getTextContent(node));
            } else if (ServerConfigOptions.MasterServerConfigOptions.ENABLE_BASIC_AUTH
                    .key()
                    .equals(name)) {
                httpConfig.setEnableBasicAuth(getBooleanValue(getTextContent(node)));
            } else if (ServerConfigOptions.MasterServerConfigOptions.BASIC_AUTH_USERNAME
                    .key()
                    .equals(name)) {
                httpConfig.setBasicAuthUsername(getTextContent(node));
            } else if (ServerConfigOptions.MasterServerConfigOptions.BASIC_AUTH_PASSWORD
                    .key()
                    .equals(name)) {
                httpConfig.setBasicAuthPassword(getTextContent(node));
            } else if (ServerConfigOptions.MasterServerConfigOptions.UPLOAD_MAX_FILE_SIZE_MB
                    .key()
                    .equals(name)) {
                httpConfig.setUploadMaxFileSizeMb(
                        getIntegerValue(
                                ServerConfigOptions.MasterServerConfigOptions
                                        .UPLOAD_MAX_FILE_SIZE_MB
                                        .key(),
                                getTextContent(node)));
            } else if (ServerConfigOptions.MasterServerConfigOptions.UPLOAD_MAX_REQUEST_SIZE_MB
                    .key()
                    .equals(name)) {
                httpConfig.setUploadMaxRequestSizeMb(
                        getIntegerValue(
                                ServerConfigOptions.MasterServerConfigOptions
                                        .UPLOAD_MAX_REQUEST_SIZE_MB
                                        .key(),
                                getTextContent(node)));
            } else if (ServerConfigOptions.MasterServerConfigOptions.LOG_RESPONSE_MAX_SIZE_MB
                    .key()
                    .equals(name)) {
                httpConfig.setLogResponseMaxSizeMb(
                        getIntegerValue(
                                ServerConfigOptions.MasterServerConfigOptions
                                        .LOG_RESPONSE_MAX_SIZE_MB
                                        .key(),
                                getTextContent(node)));
            } else {
                LOGGER.warn("Unrecognized element: " + name);
            }
        }
        return httpConfig;
    }

    private MetadataConfig parseMetadataConfigConfig(Node dataSourceNode) {
        MetadataConfig metadataConfig = new MetadataConfig();
        String providerKind = null;

        for (Node node : childElements(dataSourceNode)) {
            String name = cleanNodeName(node);
            if (MetadataOptions.ENABLED.key().equals(name)) {
                metadataConfig.setEnabled(getBooleanValue(getTextContent(node)));
            } else if (MetadataOptions.KIND.key().equals(name)) {
                providerKind = getTextContent(node);
                metadataConfig.setKind(providerKind);
            } else if (providerKind != null && providerKind.equalsIgnoreCase(name)) {
                // Parse nested provider properties (e.g., gravitino.uri, gravitino.metalake)
                for (Node propertyNode : childElements(node)) {
                    String propertyName = cleanNodeName(propertyNode);
                    metadataConfig.getProperties().put(propertyName, getTextContent(propertyNode));
                }
            }
        }
        return metadataConfig;
    }
}
