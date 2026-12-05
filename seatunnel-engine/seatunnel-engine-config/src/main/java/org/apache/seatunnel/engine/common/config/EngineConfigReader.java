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

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.org.apache.commons.lang3.StringUtils;

import org.apache.seatunnel.api.metadata.MetadataConfig;
import org.apache.seatunnel.api.metadata.MetadataOptions;
import org.apache.seatunnel.engine.common.config.server.AllocateStrategy;
import org.apache.seatunnel.engine.common.config.server.CheckpointConfig;
import org.apache.seatunnel.engine.common.config.server.CheckpointStorageConfig;
import org.apache.seatunnel.engine.common.config.server.ConnectorJarHAStorageConfig;
import org.apache.seatunnel.engine.common.config.server.ConnectorJarStorageConfig;
import org.apache.seatunnel.engine.common.config.server.ConnectorJarStorageMode;
import org.apache.seatunnel.engine.common.config.server.CoordinatorServiceConfig;
import org.apache.seatunnel.engine.common.config.server.HttpConfig;
import org.apache.seatunnel.engine.common.config.server.QueueType;
import org.apache.seatunnel.engine.common.config.server.ScheduleStrategy;
import org.apache.seatunnel.engine.common.config.server.ServerConfigOptions;
import org.apache.seatunnel.engine.common.config.server.SlotServiceConfig;
import org.apache.seatunnel.engine.common.config.server.TelemetryConfig;
import org.apache.seatunnel.engine.common.config.server.TelemetryLogsConfig;
import org.apache.seatunnel.engine.common.config.server.TelemetryMetricConfig;
import org.apache.seatunnel.engine.common.config.server.ThreadShareMode;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.UnaryOperator;

/** Maps resolved engine YAML settings to the runtime configuration. */
final class EngineConfigReader {
    private static final Logger LOGGER = LoggerFactory.getLogger(EngineConfigReader.class);

    private EngineConfigReader() {}

    static void read(JsonNode engine, EngineConfig config, UnaryOperator<String> resolve) {
        parseEngine(new Setting("engine", engine, resolve), config);
    }

    /** A named YAML value. Plugin property names retain their spelling, option keys are folded. */
    private static final class Setting {
        private final String name;
        private final JsonNode value;
        private final UnaryOperator<String> resolve;

        private Setting(String name, JsonNode value, UnaryOperator<String> resolve) {
            this.name = name;
            this.value = value;
            this.resolve = resolve;
        }

        private String key() {
            return name.toLowerCase(Locale.ROOT);
        }

        private String text() {
            return resolve.apply(value.asText()).trim();
        }

        private List<Setting> children() {
            List<Setting> result = new ArrayList<>(value.size());
            value.fields()
                    .forEachRemaining(
                            entry ->
                                    result.add(
                                            new Setting(
                                                    entry.getKey(), entry.getValue(), resolve)));
            return result;
        }

        private Setting child(String key) {
            for (Setting entry : children()) {
                if (key.equals(entry.key())) {
                    return entry;
                }
            }
            return null;
        }
    }

    private static boolean getBooleanValue(String value) {
        return Boolean.parseBoolean(value.trim());
    }

    private static int getIntegerValue(String key, String value) {
        try {
            return Integer.parseInt(value.trim());
        } catch (NumberFormatException error) {
            throw new IllegalArgumentException(
                    "Invalid integer value for " + key + ": " + value, error);
        }
    }

    private static SlotServiceConfig parseSlotServiceConfig(Setting slotServiceNode) {
        SlotServiceConfig slotServiceConfig = new SlotServiceConfig();
        for (Setting node : slotServiceNode.children()) {
            String name = node.key();
            if (ServerConfigOptions.WorkerServerConfigOptions.DYNAMIC_SLOT.key().equals(name)) {
                slotServiceConfig.setDynamicSlot(getBooleanValue(node.text()));
            } else if (ServerConfigOptions.WorkerServerConfigOptions.SLOT_NUM.key().equals(name)) {
                slotServiceConfig.setSlotNum(
                        getIntegerValue(
                                ServerConfigOptions.WorkerServerConfigOptions.SLOT_NUM.key(),
                                node.text()));
            } else if (ServerConfigOptions.MasterServerConfigOptions.SLOT_ALLOCATE_STRATEGY
                    .key()
                    .equals(name)) {
                slotServiceConfig.setAllocateStrategy(
                        AllocateStrategy.valueOf(node.text().toUpperCase()));
            } else {
                LOGGER.warn("Unrecognized element: " + name);
            }
        }
        return slotServiceConfig;
    }

    private static CoordinatorServiceConfig parseCoordinatorServiceConfig(
            Setting coordinatorServiceNode) {
        CoordinatorServiceConfig coordinatorServiceConfig = new CoordinatorServiceConfig();
        for (Setting node : coordinatorServiceNode.children()) {
            String name = node.key();
            if (ServerConfigOptions.MasterServerConfigOptions.MAX_THREAD_NUM.key().equals(name)) {
                coordinatorServiceConfig.setMaxThreadNum(
                        getIntegerValue(
                                ServerConfigOptions.MasterServerConfigOptions.MAX_THREAD_NUM.key(),
                                node.text()));
            } else if (ServerConfigOptions.MasterServerConfigOptions.CORE_THREAD_NUM
                    .key()
                    .equals(name)) {
                coordinatorServiceConfig.setCoreThreadNum(
                        getIntegerValue(
                                ServerConfigOptions.MasterServerConfigOptions.CORE_THREAD_NUM.key(),
                                node.text()));
            } else {
                LOGGER.warn("Unrecognized element: " + name);
            }
        }
        return coordinatorServiceConfig;
    }

    private static void parseClusterBackend(Setting section, EngineConfig engineConfig) {
        Setting backend = section.child(ServerConfigOptions.CLUSTER_BACKEND.key());
        if (backend != null) {
            engineConfig.setClusterBackend(backend.text().trim());
        }
        for (Setting field : section.children()) {
            if (ServerConfigOptions.CLUSTER_BACKEND.key().equals(field.key())) {
                continue;
            }
            if (!field.key().equals(engineConfig.getClusterBackend()) || !field.value.isObject()) {
                throw new IllegalArgumentException(
                        "Unknown seatunnel.engine.cluster option: " + field.key());
            }
            Map<String, String> options = new LinkedHashMap<>();
            for (Setting option : field.children()) {
                if (!option.value.isValueNode() || option.value.isNull()) {
                    throw new IllegalArgumentException(
                            "Expected a scalar cluster option: " + option.key());
                }
                options.put(option.key(), option.text());
            }
            engineConfig.setClusterBackendOptions(options);
        }
    }

    private static Map<String, String> providerOptions(Setting field) {
        if (!field.value.isObject()) {
            throw new IllegalArgumentException("Expected a mapping for provider options");
        }
        Map<String, String> options = new LinkedHashMap<>();
        for (Setting option : field.children()) {
            if (!option.value.isValueNode() || option.value.isNull()) {
                throw new IllegalArgumentException(
                        "Expected a scalar provider option: " + option.name);
            }
            options.put(option.name, option.text());
        }
        return Map.copyOf(options);
    }

    private static void parseRpc(Setting section, EngineConfig config) {
        if (!section.value.isObject()) {
            throw new IllegalArgumentException("Expected a mapping for seatunnel.engine.rpc");
        }
        for (Setting field : section.children()) {
            if ("options".equals(field.key())) {
                config.setRpcOptions(providerOptions(field));
                continue;
            }
            if (!field.value.isValueNode() || field.value.isNull() || field.text().isBlank()) {
                throw new IllegalArgumentException(
                        "Expected a non-empty scalar for seatunnel.engine.rpc." + field.key());
            }
            String value = field.text();
            switch (field.key()) {
                case "transport":
                    config.setRpcTransport(value);
                    break;
                case "port":
                    config.setRpcPort(getIntegerValue(field.key(), value));
                    break;
                case "request-timeout-millis":
                    config.setRpcRequestTimeoutMillis(getIntegerValue(field.key(), value));
                    break;
                case "certificate-chain":
                    config.setRpcCertificateChain(value);
                    break;
                case "private-key":
                    config.setRpcPrivateKey(value);
                    break;
                case "trust-bundle":
                    config.setRpcTrustBundle(value);
                    break;
                default:
                    throw new IllegalArgumentException(
                            "Unknown seatunnel.engine.rpc option: " + field.key());
            }
        }
    }

    /**
     * Parses the top-level engine section, including stain trace sampling and file output options.
     */
    private static void parseEngine(Setting engineNode, EngineConfig engineConfig) {
        for (Setting node : engineNode.children()) {
            String name = node.key();
            if ("cluster".equals(name)) {
                parseClusterBackend(node, engineConfig);
            } else if ("rpc".equals(name)) {
                parseRpc(node, engineConfig);
            } else if ("store".equals(name)) {
                if (!node.value.isObject()) {
                    throw new IllegalArgumentException(
                            "Expected a mapping for seatunnel.engine.store");
                }
                for (Setting field : node.children()) {
                    if ("options".equals(field.key())) {
                        engineConfig.setStoreOptions(providerOptions(field));
                        continue;
                    }
                    if (!"backend".equals(field.key())
                            || !field.value.isTextual()
                            || field.text().isBlank()) {
                        throw new IllegalArgumentException(
                                "Unsupported seatunnel.engine.store option: " + field.key());
                    }
                    engineConfig.setStoreBackend(field.text());
                }
            } else if (ServerConfigOptions.MasterServerConfigOptions.BACKUP_COUNT
                    .key()
                    .equals(name)) {
                engineConfig.setBackupCount(
                        getIntegerValue(
                                ServerConfigOptions.MasterServerConfigOptions.BACKUP_COUNT.key(),
                                node.text()));
            } else if (ServerConfigOptions.WorkerServerConfigOptions.QUEUE_TYPE
                    .key()
                    .equals(name)) {
                engineConfig.setQueueType(QueueType.valueOf(node.text().toUpperCase(Locale.ROOT)));
            } else if (ServerConfigOptions.MasterServerConfigOptions.PRINT_EXECUTION_INFO_INTERVAL
                    .key()
                    .equals(name)) {
                engineConfig.setPrintExecutionInfoInterval(
                        getIntegerValue(
                                ServerConfigOptions.MasterServerConfigOptions
                                        .PRINT_EXECUTION_INFO_INTERVAL
                                        .key(),
                                node.text()));
            } else if (ServerConfigOptions.MasterServerConfigOptions.PRINT_JOB_METRICS_INFO_INTERVAL
                    .key()
                    .equals(name)) {
                engineConfig.setPrintJobMetricsInfoInterval(
                        getIntegerValue(
                                ServerConfigOptions.MasterServerConfigOptions
                                        .PRINT_JOB_METRICS_INFO_INTERVAL
                                        .key(),
                                node.text()));
            } else if (ServerConfigOptions.MasterServerConfigOptions.JOB_METRICS_BACKUP_INTERVAL
                    .key()
                    .equals(name)) {
                engineConfig.setJobMetricsBackupInterval(
                        getIntegerValue(
                                ServerConfigOptions.MasterServerConfigOptions
                                        .JOB_METRICS_BACKUP_INTERVAL
                                        .key(),
                                node.text()));
            } else if (ServerConfigOptions.MasterServerConfigOptions.JOB_METRICS_PARTITION_COUNT
                    .key()
                    .equals(name)) {
                engineConfig.setJobMetricsPartitionCount(
                        getIntegerValue(
                                ServerConfigOptions.MasterServerConfigOptions
                                        .JOB_METRICS_PARTITION_COUNT
                                        .key(),
                                node.text()));
            } else if (ServerConfigOptions.WorkerServerConfigOptions
                    .TASK_EXECUTION_THREAD_SHARE_MODE
                    .key()
                    .equals(name)) {
                String mode = node.text().toUpperCase(Locale.ROOT);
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
                                node.text()));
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
                                node.text()));
            } else if (ServerConfigOptions.MasterServerConfigOptions.STATE_CLEANUP_DELAY_MILLIS
                    .key()
                    .equals(name)) {
                engineConfig.setStateCleanupDelayMillis(Long.parseLong(node.text()));
            } else if (ServerConfigOptions.MasterServerConfigOptions.HEALTH_METRICS_TIMEOUT_SECONDS
                    .key()
                    .equals(name)) {
                engineConfig.setHealthMetricsTimeoutSeconds(
                        getIntegerValue(
                                ServerConfigOptions.MasterServerConfigOptions
                                        .HEALTH_METRICS_TIMEOUT_SECONDS
                                        .key(),
                                node.text()));
            } else if (ServerConfigOptions.MasterServerConfigOptions.CONNECTOR_JAR_STORAGE_CONFIG
                    .key()
                    .equals(name)) {
                engineConfig.setConnectorJarStorageConfig(parseConnectorJarStorageConfig(node));
            } else if (ServerConfigOptions.CLASSLOADER_CACHE_MODE.key().equals(name)) {
                engineConfig.setClassloaderCacheMode(getBooleanValue(node.text()));
            } else if (ServerConfigOptions.STAIN_TRACE_ENABLED.key().equals(name)) {
                engineConfig.setStainTraceEnabled(getBooleanValue(node.text()));
            } else if (ServerConfigOptions.STAIN_TRACE_SAMPLE_RATE.key().equals(name)
                    || "stain-trace-sample-interval".equals(name)) {
                // "stain-trace-sample-interval" is accepted as a backward-compatible alias
                engineConfig.setStainTraceSampleRate(
                        getIntegerValue(
                                ServerConfigOptions.STAIN_TRACE_SAMPLE_RATE.key(), node.text()));
            } else if (ServerConfigOptions.STAIN_TRACE_MAX_TRACES_PER_SECOND_PER_WORKER
                    .key()
                    .equals(name)) {
                engineConfig.setStainTraceMaxTracesPerSecondPerWorker(
                        getIntegerValue(
                                ServerConfigOptions.STAIN_TRACE_MAX_TRACES_PER_SECOND_PER_WORKER
                                        .key(),
                                node.text()));
            } else if (ServerConfigOptions.STAIN_TRACE_MAX_ENTRIES_PER_TRACE.key().equals(name)) {
                engineConfig.setStainTraceMaxEntriesPerTrace(
                        getIntegerValue(
                                ServerConfigOptions.STAIN_TRACE_MAX_ENTRIES_PER_TRACE.key(),
                                node.text()));
            } else if (ServerConfigOptions.STAIN_TRACE_PROPAGATE_TO_ALL_SPLITS.key().equals(name)) {
                engineConfig.setStainTracePropagateToAllSplits(getBooleanValue(node.text()));
            } else if (ServerConfigOptions.STAIN_TRACE_FILE_BASE_PATH.key().equals(name)) {
                engineConfig.setStainTraceFileBasePath(node.text());
            } else if (ServerConfigOptions.STAIN_TRACE_FILE_MAX_EVENTS_PER_FILE
                    .key()
                    .equals(name)) {
                engineConfig.setStainTraceFileMaxEventsPerFile(
                        getIntegerValue(
                                ServerConfigOptions.STAIN_TRACE_FILE_MAX_EVENTS_PER_FILE.key(),
                                node.text()));
            } else if (ServerConfigOptions.STAIN_TRACE_FILE_MAX_SIZE_MB.key().equals(name)) {
                engineConfig.setStainTraceFileMaxSizeMb(
                        getIntegerValue(
                                ServerConfigOptions.STAIN_TRACE_FILE_MAX_SIZE_MB.key(),
                                node.text()));
            } else if (ServerConfigOptions.STAIN_TRACE_FILE_FLUSH_INTERVAL_SECONDS
                    .key()
                    .equals(name)) {
                engineConfig.setStainTraceFileFlushIntervalSeconds(
                        getIntegerValue(
                                ServerConfigOptions.STAIN_TRACE_FILE_FLUSH_INTERVAL_SECONDS.key(),
                                node.text()));
            } else if (ServerConfigOptions.MasterServerConfigOptions.EVENT_REPORT_HTTP
                    .equalsIgnoreCase(name)) {
                Setting url =
                        node.child(
                                ServerConfigOptions.MasterServerConfigOptions
                                        .EVENT_REPORT_HTTP_URL);
                if (url != null) {
                    engineConfig.setEventReportHttpApi(url.text());
                    Setting headers =
                            node.child(
                                    ServerConfigOptions.MasterServerConfigOptions
                                            .EVENT_REPORT_HTTP_HEADERS);
                    if (headers != null) {
                        Map<String, String> values = new LinkedHashMap<>();
                        for (Setting header : headers.children()) {
                            values.put(header.key(), header.text());
                        }
                        engineConfig.setEventReportHttpHeaders(values);
                    }
                    Setting report =
                            node.child(
                                    ServerConfigOptions.MasterServerConfigOptions
                                            .REPORT_NON_TERMINAL_JOB_STATE);
                    if (report != null) {
                        engineConfig.setReportNonTerminalJobState(getBooleanValue(report.text()));
                    }
                }
            } else if (ServerConfigOptions.TELEMETRY.key().equals(name)) {
                engineConfig.setTelemetryConfig(parseTelemetryConfig(node));
            } else if (ServerConfigOptions.MasterServerConfigOptions.JOB_SCHEDULE_STRATEGY
                    .key()
                    .equals(name)) {
                engineConfig.setScheduleStrategy(
                        ScheduleStrategy.valueOf(node.text().toUpperCase(Locale.ROOT)));
            } else if (ServerConfigOptions.MasterServerConfigOptions.HTTP.key().equals(name)) {
                engineConfig.setHttpConfig(parseHttpConfig(node));
            } else if (ServerConfigOptions.METADATA.key().equals(name)) {
                engineConfig.setMetadataConfig(parseMetadataConfigConfig(node));
            } else if (ServerConfigOptions.MasterServerConfigOptions.COORDINATOR_SERVICE
                    .key()
                    .equals(name)) {
                engineConfig.setCoordinatorServiceConfig(parseCoordinatorServiceConfig(node));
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

    private static CheckpointConfig parseCheckpointConfig(Setting checkpointNode) {
        CheckpointConfig checkpointConfig = new CheckpointConfig();
        for (Setting node : checkpointNode.children()) {
            String name = node.key();
            if (ServerConfigOptions.MasterServerConfigOptions.CHECKPOINT_INTERVAL
                    .key()
                    .equals(name)) {
                checkpointConfig.setCheckpointInterval(
                        getIntegerValue(
                                ServerConfigOptions.MasterServerConfigOptions.CHECKPOINT_INTERVAL
                                        .key(),
                                node.text()));
            } else if (ServerConfigOptions.MasterServerConfigOptions.CHECKPOINT_TIMEOUT
                    .key()
                    .equals(name)) {
                checkpointConfig.setCheckpointTimeout(
                        getIntegerValue(
                                ServerConfigOptions.MasterServerConfigOptions.CHECKPOINT_TIMEOUT
                                        .key(),
                                node.text()));
            } else if (ServerConfigOptions.MasterServerConfigOptions.CHECKPOINT_MIN_PAUSE
                    .key()
                    .equals(name)) {
                checkpointConfig.setCheckpointMinPause(
                        getIntegerValue(
                                ServerConfigOptions.MasterServerConfigOptions.CHECKPOINT_MIN_PAUSE
                                        .key(),
                                node.text()));
            } else if (ServerConfigOptions.MasterServerConfigOptions.CHECKPOINT_MONITOR_HISTORY_SIZE
                    .key()
                    .equals(name)) {
                checkpointConfig.setMonitorHistorySize(
                        getIntegerValue(
                                ServerConfigOptions.MasterServerConfigOptions
                                        .CHECKPOINT_MONITOR_HISTORY_SIZE
                                        .key(),
                                node.text()));
            } else if (ServerConfigOptions.MasterServerConfigOptions
                    .SCHEMA_CHANGE_CHECKPOINT_TIMEOUT
                    .key()
                    .equals(name)) {
                checkpointConfig.setSchemaChangeCheckpointTimeout(
                        getIntegerValue(
                                ServerConfigOptions.MasterServerConfigOptions
                                        .SCHEMA_CHANGE_CHECKPOINT_TIMEOUT
                                        .key(),
                                node.text()));
            } else if (ServerConfigOptions.MasterServerConfigOptions.CHECKPOINT_STORAGE
                    .key()
                    .equals(name)) {
                checkpointConfig.setStorage(parseCheckpointStorageConfig(node));
            } else if (ServerConfigOptions.MasterServerConfigOptions
                    .CHECKPOINT_RETAIN_AFTER_JOB_CANCELLED
                    .key()
                    .equals(name)) {
                checkpointConfig.setRetainAfterJobCancelled(getBooleanValue(node.text()));
            } else {
                LOGGER.warn("Unrecognized element: " + name);
            }
        }

        return checkpointConfig;
    }

    private static CheckpointStorageConfig parseCheckpointStorageConfig(
            Setting checkpointStorageConfigNode) {
        CheckpointStorageConfig checkpointStorageConfig = new CheckpointStorageConfig();
        for (Setting node : checkpointStorageConfigNode.children()) {
            String name = node.key();
            if (ServerConfigOptions.MasterServerConfigOptions.CHECKPOINT_STORAGE_TYPE
                    .key()
                    .equals(name)) {
                checkpointStorageConfig.setStorage(node.text());
            } else if (ServerConfigOptions.MasterServerConfigOptions.CHECKPOINT_STORAGE_MAX_RETAINED
                    .key()
                    .equals(name)) {
                checkpointStorageConfig.setMaxRetainedCheckpoints(
                        getIntegerValue(
                                ServerConfigOptions.MasterServerConfigOptions
                                        .CHECKPOINT_STORAGE_MAX_RETAINED
                                        .key(),
                                node.text()));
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
    private static Map<String, String> parseCheckpointPluginConfig(
            Setting checkpointPluginConfigNode) {
        Map<String, String> checkpointPluginConfig = new HashMap<>();
        for (Setting node : checkpointPluginConfigNode.children()) {
            String name = node.name;
            checkpointPluginConfig.put(name, node.text());
        }
        return checkpointPluginConfig;
    }

    private static ConnectorJarStorageConfig parseConnectorJarStorageConfig(
            Setting connectorJarStorageConfigNode) {
        ConnectorJarStorageConfig connectorJarStorageConfig = new ConnectorJarStorageConfig();
        for (Setting node : connectorJarStorageConfigNode.children()) {
            String name = node.key();
            if (ServerConfigOptions.MasterServerConfigOptions.ENABLE_CONNECTOR_JAR_STORAGE
                    .key()
                    .equals(name)) {
                connectorJarStorageConfig.setEnable(getBooleanValue(node.text()));
            } else if (ServerConfigOptions.MasterServerConfigOptions.CONNECTOR_JAR_STORAGE_MODE
                    .key()
                    .equals(name)) {
                String mode = node.text().toUpperCase();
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
                connectorJarStorageConfig.setStoragePath(node.text());
            } else if (ServerConfigOptions.MasterServerConfigOptions
                    .CONNECTOR_JAR_CLEANUP_TASK_INTERVAL
                    .key()
                    .equals(name)) {
                connectorJarStorageConfig.setCleanupTaskInterval(
                        getIntegerValue(
                                ServerConfigOptions.MasterServerConfigOptions
                                        .CONNECTOR_JAR_CLEANUP_TASK_INTERVAL
                                        .key(),
                                node.text()));
            } else if (ServerConfigOptions.MasterServerConfigOptions.CONNECTOR_JAR_EXPIRY_TIME
                    .key()
                    .equals(name)) {
                connectorJarStorageConfig.setConnectorJarExpiryTime(
                        getIntegerValue(
                                ServerConfigOptions.MasterServerConfigOptions
                                        .CONNECTOR_JAR_EXPIRY_TIME
                                        .key(),
                                node.text()));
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

    private static ConnectorJarHAStorageConfig parseConnectorJarHAStorageConfig(
            Setting connectorJarHAStorageConfigNode) {
        ConnectorJarHAStorageConfig connectorJarHAStorageConfig = new ConnectorJarHAStorageConfig();
        for (Setting node : connectorJarHAStorageConfigNode.children()) {
            String name = node.key();
            if (ServerConfigOptions.MasterServerConfigOptions.CONNECTOR_JAR_HA_STORAGE_TYPE
                    .key()
                    .equals(name)) {
                String type = node.text();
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

    private static Map<String, String> parseConnectorJarHAStoragePluginConfig(
            Setting connectorJarHAStoragePluginConfigNode) {
        Map<String, String> connectorJarHAStoragePluginConfig = new HashMap<>();
        for (Setting node : connectorJarHAStoragePluginConfigNode.children()) {
            String name = node.name;
            connectorJarHAStoragePluginConfig.put(name, node.text());
        }
        return connectorJarHAStoragePluginConfig;
    }

    private static TelemetryConfig parseTelemetryConfig(Setting telemetryNode) {
        TelemetryConfig telemetryConfig = new TelemetryConfig();
        for (Setting node : telemetryNode.children()) {
            String name = node.key();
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

    private static TelemetryMetricConfig parseTelemetryMetricConfig(Setting metricNode) {
        TelemetryMetricConfig metricConfig = new TelemetryMetricConfig();
        for (Setting node : metricNode.children()) {
            String name = node.key();
            if (ServerConfigOptions.TELEMETRY_METRIC_ENABLED.key().equals(name)) {
                metricConfig.setEnabled(getBooleanValue(node.text()));
            } else {
                LOGGER.warn("Unrecognized element: " + name);
            }
        }

        return metricConfig;
    }

    private static TelemetryLogsConfig parseTelemetryLogsConfig(Setting logsNode) {
        TelemetryLogsConfig logsConfig = new TelemetryLogsConfig();
        for (Setting node : logsNode.children()) {
            String name = node.key();
            if (ServerConfigOptions.TELEMETRY_LOGS_SCHEDULED_DELETION_ENABLE.key().equals(name)) {
                logsConfig.setEnabled(getBooleanValue(node.text()));
            } else {
                LOGGER.warn("Unrecognized element: " + name);
            }
        }

        return logsConfig;
    }

    private static HttpConfig parseHttpConfig(Setting httpNode) {
        HttpConfig httpConfig = new HttpConfig();
        for (Setting node : httpNode.children()) {
            String name = node.key();
            if (ServerConfigOptions.MasterServerConfigOptions.PORT.key().equals(name)) {
                httpConfig.setPort(
                        getIntegerValue(
                                ServerConfigOptions.MasterServerConfigOptions.PORT.key(),
                                node.text()));
            } else if (ServerConfigOptions.MasterServerConfigOptions.CONTEXT_PATH
                    .key()
                    .equals(name)) {
                httpConfig.setContextPath(node.text());
            } else if (ServerConfigOptions.MasterServerConfigOptions.ENABLE_HTTP
                    .key()
                    .equals(name)) {
                httpConfig.setEnabled(getBooleanValue(node.text()));
            } else if (ServerConfigOptions.MasterServerConfigOptions.ENABLE_DYNAMIC_PORT
                    .key()
                    .equals(name)) {
                httpConfig.setEnableDynamicPort(getBooleanValue(node.text()));
            } else if (ServerConfigOptions.MasterServerConfigOptions.PORT_RANGE
                    .key()
                    .equals(name)) {
                httpConfig.setPortRange(
                        getIntegerValue(
                                ServerConfigOptions.MasterServerConfigOptions.PORT_RANGE.key(),
                                node.text()));
            } else if (ServerConfigOptions.MasterServerConfigOptions.ENABLE_HTTPS
                    .key()
                    .equals(name)) {
                httpConfig.setEnableHttps(getBooleanValue(node.text()));
            } else if (ServerConfigOptions.MasterServerConfigOptions.HTTPS_PORT
                    .key()
                    .equals(name)) {
                httpConfig.setHttpsPort(
                        getIntegerValue(
                                ServerConfigOptions.MasterServerConfigOptions.HTTPS_PORT.key(),
                                node.text()));
            } else if (ServerConfigOptions.MasterServerConfigOptions.KEY_STORE_PATH
                    .key()
                    .equals(name)) {
                httpConfig.setKeyStorePath(node.text());
            } else if (ServerConfigOptions.MasterServerConfigOptions.KEY_STORE_PASSWORD
                    .key()
                    .equals(name)) {
                httpConfig.setKeyStorePassword(node.text());
            } else if (ServerConfigOptions.MasterServerConfigOptions.KEY_MANAGER_PASSWORD
                    .key()
                    .equals(name)) {
                httpConfig.setKeyManagerPassword(node.text());
            } else if (ServerConfigOptions.MasterServerConfigOptions.TRUST_STORE_PATH
                    .key()
                    .equals(name)) {
                httpConfig.setTrustStorePath(node.text());
            } else if (ServerConfigOptions.MasterServerConfigOptions.TRUST_STORE_PASSWORD
                    .key()
                    .equals(name)) {
                httpConfig.setTrustStorePassword(node.text());
            } else if (ServerConfigOptions.MasterServerConfigOptions.ENABLE_BASIC_AUTH
                    .key()
                    .equals(name)) {
                httpConfig.setEnableBasicAuth(getBooleanValue(node.text()));
            } else if (ServerConfigOptions.MasterServerConfigOptions.BASIC_AUTH_USERNAME
                    .key()
                    .equals(name)) {
                httpConfig.setBasicAuthUsername(node.text());
            } else if (ServerConfigOptions.MasterServerConfigOptions.BASIC_AUTH_PASSWORD
                    .key()
                    .equals(name)) {
                httpConfig.setBasicAuthPassword(node.text());
            } else if (ServerConfigOptions.MasterServerConfigOptions.UPLOAD_MAX_FILE_SIZE_MB
                    .key()
                    .equals(name)) {
                httpConfig.setUploadMaxFileSizeMb(
                        getIntegerValue(
                                ServerConfigOptions.MasterServerConfigOptions
                                        .UPLOAD_MAX_FILE_SIZE_MB
                                        .key(),
                                node.text()));
            } else if (ServerConfigOptions.MasterServerConfigOptions.UPLOAD_MAX_REQUEST_SIZE_MB
                    .key()
                    .equals(name)) {
                httpConfig.setUploadMaxRequestSizeMb(
                        getIntegerValue(
                                ServerConfigOptions.MasterServerConfigOptions
                                        .UPLOAD_MAX_REQUEST_SIZE_MB
                                        .key(),
                                node.text()));
            } else if (ServerConfigOptions.MasterServerConfigOptions.LOG_RESPONSE_MAX_SIZE_MB
                    .key()
                    .equals(name)) {
                httpConfig.setLogResponseMaxSizeMb(
                        getIntegerValue(
                                ServerConfigOptions.MasterServerConfigOptions
                                        .LOG_RESPONSE_MAX_SIZE_MB
                                        .key(),
                                node.text()));
            } else {
                LOGGER.warn("Unrecognized element: " + name);
            }
        }
        return httpConfig;
    }

    private static MetadataConfig parseMetadataConfigConfig(Setting dataSourceNode) {
        MetadataConfig metadataConfig = new MetadataConfig();
        String providerKind = null;

        for (Setting node : dataSourceNode.children()) {
            String name = node.key();
            if (MetadataOptions.ENABLED.key().equals(name)) {
                metadataConfig.setEnabled(getBooleanValue(node.text()));
            } else if (MetadataOptions.KIND.key().equals(name)) {
                providerKind = node.text();
                metadataConfig.setKind(providerKind);
            } else if (providerKind != null && providerKind.equalsIgnoreCase(name)) {
                // Parse nested provider properties (e.g., gravitino.uri, gravitino.metalake)
                for (Setting propertyNode : node.children()) {
                    String propertyName = propertyNode.key();
                    metadataConfig.getProperties().put(propertyName, propertyNode.text());
                }
            }
        }
        return metadataConfig;
    }
}
