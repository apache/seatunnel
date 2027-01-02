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

package org.apache.seatunnel.connectors.seatunnel.kafka.source;

import org.apache.seatunnel.shade.com.google.common.annotations.VisibleForTesting;

import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.api.source.managed.ManagedSplitEnumerator;
import org.apache.seatunnel.api.source.scheduler.AsyncFailurePolicy;
import org.apache.seatunnel.api.source.scheduler.AsyncTaskKey;
import org.apache.seatunnel.api.source.scheduler.AsyncTaskOptions;
import org.apache.seatunnel.api.source.scheduler.Cancellable;
import org.apache.seatunnel.api.source.scheduler.CoordinatorScheduler;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.common.config.Common;
import org.apache.seatunnel.common.utils.HashUtils;
import org.apache.seatunnel.connectors.seatunnel.kafka.KafkaClientUtils;
import org.apache.seatunnel.connectors.seatunnel.kafka.exception.KafkaConnectorErrorCode;
import org.apache.seatunnel.connectors.seatunnel.kafka.exception.KafkaConnectorException;
import org.apache.seatunnel.connectors.seatunnel.kafka.state.KafkaSourceState;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsOptions;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.RetriableException;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

@Slf4j
public class KafkaSourceSplitEnumerator
        implements SourceSplitEnumerator<KafkaSourceSplit, KafkaSourceState>,
                ManagedSplitEnumerator {

    private static final String CLIENT_ID_PREFIX = "seatunnel";
    private static final AsyncTaskKey MANAGED_DISCOVERY_TASK_KEY =
            AsyncTaskKey.of("kafka-partition-discovery");
    private static final AsyncTaskKey MANAGED_DISCOVERY_TIMER_KEY =
            AsyncTaskKey.of("kafka-partition-discovery-tick");
    private static final AsyncTaskKey MANAGED_SPLITS_BACK_TASK_KEY =
            AsyncTaskKey.of("kafka-splits-back");
    private static final Duration MANAGED_CAPACITY_RETRY_DELAY = Duration.ofMillis(100);
    private static final int MAX_PENDING_SPLITS_BACK_REQUESTS = 1024;

    private final Map<TablePath, ConsumerMetadata> tablePathMetadataMap;
    private final Context<KafkaSourceSplit> context;
    private final long discoveryIntervalMillis;
    private final AdminClient adminClient;
    private final KafkaSourceConfig kafkaSourceConfig;
    private final Map<TopicPartition, KafkaSourceSplit> pendingSplit;
    private final Map<TopicPartition, KafkaSourceSplit> assignedSplit;
    private ScheduledExecutorService executor;
    private ScheduledFuture<?> scheduledFuture;
    private CoordinatorScheduler coordinatorScheduler;
    private Cancellable managedDiscoveryTimer;
    private boolean managedCoordinator;
    private boolean managedDiscoveryInProgress;
    private boolean managedSplitsBackInProgress;
    private boolean closed;
    private final Queue<List<KafkaSourceSplit>> managedSplitsBackRequests = new ArrayDeque<>();
    private volatile boolean initialized;
    private final Object lock = new Object();
    private final Map<String, TablePath> topicMappingTablePathMap = new HashMap<>();
    private final Set<TopicPartition> restoringSplits = new HashSet<>();

    private boolean isStreamingMode;
    private final boolean isRestored;

    KafkaSourceSplitEnumerator(
            KafkaSourceConfig kafkaSourceConfig,
            Context<KafkaSourceSplit> context,
            KafkaSourceState sourceState,
            boolean isRestored,
            boolean isStreamingMode) {
        this.kafkaSourceConfig = kafkaSourceConfig;
        this.tablePathMetadataMap = kafkaSourceConfig.getMapMetadata();
        this.context = context;
        this.assignedSplit = new HashMap<>();
        this.pendingSplit = new HashMap<>();
        if (isRestored && context.isManagedCoordinatorRuntime()) {
            // Readers own the checkpointed offsets. Discovery only needs the partition inventory.
            sourceState
                    .getAssignedSplit()
                    .forEach(split -> assignedSplit.put(split.getTopicPartition(), split.copy()));
            if (sourceState.getPendingSplits() != null) {
                sourceState
                        .getPendingSplits()
                        .forEach(
                                split -> pendingSplit.put(split.getTopicPartition(), split.copy()));
            }
        }
        this.adminClient = initAdminClient(this.kafkaSourceConfig.getProperties());
        this.discoveryIntervalMillis = kafkaSourceConfig.getDiscoveryIntervalMillis();
        this.isStreamingMode = isStreamingMode;
        this.isRestored = isRestored;
    }

    @VisibleForTesting
    public KafkaSourceSplitEnumerator(
            AdminClient adminClient,
            KafkaSourceConfig kafkaSourceConfig,
            Map<TopicPartition, KafkaSourceSplit> pendingSplit,
            Map<TopicPartition, KafkaSourceSplit> assignedSplit) {
        this(adminClient, kafkaSourceConfig, pendingSplit, assignedSplit, false, false);
    }

    @VisibleForTesting
    public KafkaSourceSplitEnumerator(
            AdminClient adminClient,
            KafkaSourceConfig kafkaSourceConfig,
            Map<TopicPartition, KafkaSourceSplit> pendingSplit,
            Map<TopicPartition, KafkaSourceSplit> assignedSplit,
            boolean isStreamingMode,
            boolean isRestored) {
        this.tablePathMetadataMap =
                kafkaSourceConfig == null ? new HashMap<>() : kafkaSourceConfig.getMapMetadata();
        this.context = null;
        this.discoveryIntervalMillis = -1;
        this.adminClient = adminClient;
        this.kafkaSourceConfig = kafkaSourceConfig;
        this.pendingSplit = pendingSplit;
        this.assignedSplit = assignedSplit;
        this.isStreamingMode = isStreamingMode;
        this.isRestored = isRestored;
    }

    @VisibleForTesting
    public KafkaSourceSplitEnumerator(
            AdminClient adminClient,
            Map<TopicPartition, KafkaSourceSplit> pendingSplit,
            Map<TopicPartition, KafkaSourceSplit> assignedSplit,
            boolean isStreamingMode) {
        this(adminClient, null, pendingSplit, assignedSplit, isStreamingMode, false);
    }

    @Override
    public void open() {
        managedCoordinator = context.isManagedCoordinatorRuntime();
        if (managedCoordinator) {
            coordinatorScheduler = context.getCoordinatorScheduler();
            return;
        }
        if (discoveryIntervalMillis > 0) {
            this.executor =
                    Executors.newScheduledThreadPool(
                            1,
                            runnable -> {
                                Thread thread = new Thread(runnable);
                                thread.setDaemon(true);
                                thread.setName("kafka-partition-dynamic-discovery");
                                return thread;
                            });
            this.scheduledFuture =
                    executor.scheduleWithFixedDelay(
                            () -> {
                                try {
                                    if (initialized) {
                                        discoverySplits();
                                    }
                                } catch (Exception e) {
                                    log.error("Dynamic discovery failure:", e);
                                }
                            },
                            discoveryIntervalMillis,
                            discoveryIntervalMillis,
                            TimeUnit.MILLISECONDS);
        }
    }

    @Override
    public void run() throws ExecutionException, InterruptedException {
        if (managedCoordinator) {
            // Return orphaned assignments to the ledger before asynchronous discovery can yield.
            if (!pendingSplit.isEmpty()) {
                assignSplit(false);
            }
            triggerManagedDiscovery();
            return;
        }
        synchronized (lock) {
            fetchPendingPartitionSplit();
            setPartitionStartOffset();
        }
        synchronized (lock) {
            assignSplit();
            restoringSplits.clear();
        }
        if (!initialized) {
            initialized = true;
        }
    }

    private void setPartitionStartOffset() throws ExecutionException, InterruptedException {
        Set<TopicPartition> pendingTopicPartitions =
                pendingSplit.keySet().stream()
                        .filter(tp -> !restoringSplits.contains(tp))
                        .collect(Collectors.toSet());
        if (pendingTopicPartitions.isEmpty()) {
            return;
        }
        Map<TopicPartition, Long> topicPartitionOffsets = new HashMap<>();
        Map<TopicPartition, Long> topicPartitionEndOffsets = new HashMap<>();
        // Set kafka TopicPartition based on the topicPath granularity
        Map<TablePath, Set<TopicPartition>> tablePathPartitionMap =
                pendingTopicPartitions.stream()
                        .collect(
                                Collectors.groupingBy(
                                        tp -> topicMappingTablePathMap.get(tp.topic()),
                                        Collectors.toSet()));
        for (TablePath tablePath : tablePathPartitionMap.keySet()) {
            // Supports topic list fine-grained Settings for kafka consumer configurations
            ConsumerMetadata metadata = tablePathMetadataMap.get(tablePath);
            Set<TopicPartition> topicPartitions = tablePathPartitionMap.get(tablePath);

            switch (metadata.getStartMode()) {
                case EARLIEST:
                    topicPartitionOffsets.putAll(
                            listOffsets(topicPartitions, OffsetSpec.earliest()));
                    break;
                case GROUP_OFFSETS:
                    topicPartitionOffsets.putAll(listConsumerGroupOffsets(topicPartitions));
                    break;
                case LATEST:
                    topicPartitionOffsets.putAll(listOffsets(topicPartitions, OffsetSpec.latest()));
                    break;
                case TIMESTAMP:
                    topicPartitionOffsets.putAll(
                            listOffsets(
                                    topicPartitions,
                                    OffsetSpec.forTimestamp(metadata.getStartOffsetsTimestamp())));
                    if (Objects.nonNull(metadata.getEndOffsetsTimestamp())) {
                        topicPartitionEndOffsets.putAll(
                                listOffsets(
                                        topicPartitions,
                                        OffsetSpec.forTimestamp(
                                                metadata.getEndOffsetsTimestamp())));
                    }
                    break;
                case SPECIFIC_OFFSETS:
                    topicPartitionOffsets.putAll(metadata.getSpecificStartOffsets());
                    break;
                default:
                    break;
            }
        }

        topicPartitionOffsets.forEach(
                (key, value) -> {
                    if (pendingSplit.containsKey(key)) {
                        pendingSplit.get(key).setStartOffset(value);
                    }
                    if (!isStreamingMode && value < 0) {
                        log.info("Skipping partition {} due to offset being -1", key);
                        pendingSplit.remove(key);
                    }
                });
        if (!isStreamingMode && !topicPartitionEndOffsets.isEmpty()) {
            topicPartitionEndOffsets.forEach(
                    (key, value) -> {
                        if (pendingSplit.containsKey(key)) {
                            pendingSplit.get(key).setEndOffset(value);
                        }
                    });
        }
    }

    @Override
    public void close() throws IOException {
        closed = true;
        if (managedDiscoveryTimer != null) {
            managedDiscoveryTimer.cancel();
            managedDiscoveryTimer = null;
        }
        if (this.adminClient != null) {
            KafkaClientUtils.runWithConnectorClassLoader(adminClient::close);
        }
        if (scheduledFuture != null) {
            scheduledFuture.cancel(false);
            if (executor != null) {
                executor.shutdownNow();
            }
        }
    }

    @Override
    public void addSplitsBack(List<KafkaSourceSplit> splits, int subtaskId) {
        if (!splits.isEmpty()) {
            if (isRestored && !initialized) {
                Map<TopicPartition, KafkaSourceSplit> restoredSplits =
                        splits.stream()
                                .map(KafkaSourceSplit::copy)
                                .collect(
                                        Collectors.toMap(
                                                KafkaSourceSplit::getTopicPartition,
                                                split -> split));
                restoringSplits.addAll(restoredSplits.keySet());
                if (managedCoordinator) {
                    restoredSplits.keySet().forEach(assignedSplit::remove);
                }
                pendingSplit.putAll(restoredSplits);
                return;
            }
            if (managedCoordinator) {
                if (managedSplitsBackRequests.size() >= MAX_PENDING_SPLITS_BACK_REQUESTS) {
                    throw new KafkaConnectorException(
                            KafkaConnectorErrorCode.ADD_SPLIT_BACK_TO_ENUMERATOR_FAILED,
                            "Kafka managed split-back queue exhausted for subtask " + subtaskId);
                }
                managedSplitsBackRequests.add(
                        splits.stream().map(KafkaSourceSplit::copy).collect(Collectors.toList()));
                triggerManagedSplitsBack();
                return;
            }
            Map<TopicPartition, ? extends KafkaSourceSplit> nextSplit = convertToNextSplit(splits);
            // remove them from the assignedSplit, so we can reassign them
            nextSplit.keySet().forEach(assignedSplit::remove);
            pendingSplit.putAll(nextSplit);
        }
    }

    private Map<TopicPartition, ? extends KafkaSourceSplit> convertToNextSplit(
            List<KafkaSourceSplit> splits) {
        try {
            Map<TopicPartition, Long> latestOffsets =
                    listOffsets(
                            splits.stream()
                                    .map(KafkaSourceSplit::getTopicPartition)
                                    .filter(Objects::nonNull)
                                    .collect(Collectors.toList()),
                            OffsetSpec.latest());
            return splits.stream()
                    .map(KafkaSourceSplit::copy)
                    .peek(
                            split -> {
                                split.setStartOffset(split.getEndOffset() + 1);
                                split.setEndOffset(
                                        isStreamingMode
                                                ? Long.MAX_VALUE
                                                : latestOffsets.get(split.getTopicPartition()));
                            })
                    .collect(Collectors.toMap(KafkaSourceSplit::getTopicPartition, split -> split));
        } catch (Exception e) {
            throw new KafkaConnectorException(
                    KafkaConnectorErrorCode.ADD_SPLIT_BACK_TO_ENUMERATOR_FAILED, e);
        }
    }

    @Override
    public int currentUnassignedSplitSize() {
        return pendingSplit.size();
    }

    @Override
    public void handleSplitRequest(int subtaskId) {
        if (managedCoordinator && !pendingSplit.isEmpty()) {
            assignSplit(initialized, subtaskId);
        }
    }

    @Override
    public void registerReader(int subtaskId) {
        if (!pendingSplit.isEmpty() && initialized) {
            assignSplit();
        }
    }

    @Override
    public KafkaSourceState snapshotState(long checkpointId) throws Exception {
        synchronized (lock) {
            if (managedCoordinator) {
                return new KafkaSourceState(
                        new HashSet<>(assignedSplit.values()),
                        new HashSet<>(pendingSplit.values()));
            }
            return new KafkaSourceState(new HashSet<>(assignedSplit.values()));
        }
    }

    @Override
    public void notifyCheckpointComplete(long checkpointId) throws Exception {
        // Do nothing
    }

    private AdminClient initAdminClient(Properties properties) {
        Properties props = new Properties();
        if (properties != null) {
            props.putAll(properties);
        }
        props.setProperty(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaSourceConfig.getBootstrap());
        if (properties.get("client.id") != null) {
            props.setProperty(
                    ConsumerConfig.CLIENT_ID_CONFIG, properties.get("client.id").toString());
        } else {
            props.setProperty(
                    ConsumerConfig.CLIENT_ID_CONFIG,
                    CLIENT_ID_PREFIX + "-enumerator-admin-client-" + this.hashCode());
        }

        return AdminClient.create(props);
    }

    /**
     * Resolves the configured topics and their partitions without touching enumerator state.
     *
     * <p>Both lanes share this step, so it must stay free of side effects: the managed lane runs it
     * on an engine async worker thread, while {@code topicMappingTablePathMap} and every other
     * enumerator field are owned exclusively by the coordinator event loop. Callers apply the
     * returned mapping on their own owner thread.
     *
     * @return the discovered topic-to-table mapping together with its partitions
     */
    private DiscoveredTopicPartitions discoverTopicPartitions()
            throws ExecutionException, InterruptedException {
        Map<String, TablePath> topicMapping = new HashMap<>();
        Collection<String> topics = new HashSet<>();
        for (TablePath tablePath : tablePathMetadataMap.keySet()) {
            ConsumerMetadata metadata = tablePathMetadataMap.get(tablePath);
            Set<String> currentPathTopics = new HashSet<>();
            if (metadata.isPattern()) {
                Pattern pattern = Pattern.compile(metadata.getTopic());
                currentPathTopics.addAll(
                        this.adminClient.listTopics().names().get().stream()
                                .filter(t -> pattern.matcher(t).matches())
                                .collect(Collectors.toSet()));
            } else {
                currentPathTopics.addAll(Arrays.asList(metadata.getTopic().split(",")));
            }
            currentPathTopics.forEach(topic -> topicMapping.put(topic, tablePath));
            topics.addAll(currentPathTopics);
        }
        log.info("Discovered topics: {}", topics);
        Set<TopicPartition> partitions =
                adminClient.describeTopics(topics).allTopicNames().get().values().stream()
                        .flatMap(
                                t ->
                                        t.partitions().stream()
                                                .filter(
                                                        partitionInfo -> {
                                                            if (kafkaSourceConfig != null
                                                                    && kafkaSourceConfig
                                                                            .isIgnoreNoLeaderPartition()
                                                                    && partitionInfo.leader()
                                                                            == null) {
                                                                log.warn(
                                                                        "Partition {} of topic {} has no leader, skipping due to ignore_no_leader_partition=true.",
                                                                        partitionInfo.partition(),
                                                                        t.name());
                                                                return false;
                                                            }
                                                            return true;
                                                        })
                                                .map(
                                                        p ->
                                                                new TopicPartition(
                                                                        t.name(), p.partition())))
                        .collect(Collectors.toSet());
        return new DiscoveredTopicPartitions(topicMapping, partitions);
    }

    private Set<KafkaSourceSplit> getTopicInfo() throws ExecutionException, InterruptedException {
        DiscoveredTopicPartitions discovered = discoverTopicPartitions();
        topicMappingTablePathMap.putAll(discovered.topicMapping);
        Collection<TopicPartition> partitions = discovered.partitions;
        Map<TopicPartition, Long> latestOffsets = listOffsets(partitions, OffsetSpec.latest());
        return partitions.stream()
                .map(
                        partition -> {
                            // Obtain the corresponding topic TablePath from kafka topic
                            TablePath tablePath = topicMappingTablePathMap.get(partition.topic());
                            KafkaSourceSplit split = new KafkaSourceSplit(tablePath, partition);
                            split.setEndOffset(
                                    isStreamingMode
                                            ? Long.MAX_VALUE
                                            : latestOffsets.get(partition));
                            return split;
                        })
                .collect(Collectors.toSet());
    }

    private void assignSplit() {
        assignSplit(true);
    }

    private void assignSplit(boolean signalCompletion) {
        assignSplit(signalCompletion, null);
    }

    private synchronized void assignSplit(boolean signalCompletion, Integer onlyReader) {
        Map<Integer, List<KafkaSourceSplit>> readySplit = new HashMap<>(Common.COLLECTION_SIZE);
        Set<Integer> registeredReaders = context.registeredReaders();
        for (int taskID = 0; taskID < context.currentParallelism(); taskID++) {
            if ((onlyReader == null || onlyReader == taskID)
                    && registeredReaders.contains(taskID)) {
                readySplit.computeIfAbsent(taskID, id -> new ArrayList<>());
            }
        }

        pendingSplit.forEach(
                (key, value) -> {
                    if (!assignedSplit.containsKey(key)) {
                        List<KafkaSourceSplit> ownerSplits =
                                readySplit.get(getSplitOwner(key, context.currentParallelism()));
                        if (ownerSplits != null) {
                            ownerSplits.add(value);
                        }
                    }
                });

        Set<TopicPartition> dispatchedPartitions = new HashSet<>();
        readySplit.forEach(
                (id, split) -> {
                    int count = split.size();
                    if (managedCoordinator) {
                        count = context.tryAssignSplits(id, split);
                    } else {
                        context.assignSplit(id, split);
                    }
                    split.subList(0, count)
                            .forEach(value -> dispatchedPartitions.add(value.getTopicPartition()));
                    if (count == split.size() && signalCompletion && discoveryIntervalMillis <= 0) {
                        context.signalNoMoreSplits(id);
                    }
                });

        dispatchedPartitions.forEach(
                partition -> assignedSplit.put(partition, pendingSplit.remove(partition)));
    }

    private static int getSplitOwner(TopicPartition tp, int numReaders) {
        int startIndex = HashUtils.bucketIndex(tp.topic().hashCode() * 31, numReaders);
        return (startIndex + tp.partition()) % numReaders;
    }

    private Map<TopicPartition, Long> listOffsets(
            Collection<TopicPartition> partitions, OffsetSpec offsetSpec)
            throws ExecutionException, InterruptedException {

        Map<TopicPartition, OffsetSpec> topicPartitionOffsets =
                partitions.stream()
                        .collect(Collectors.toMap(partition -> partition, __ -> offsetSpec));

        return adminClient
                .listOffsets(topicPartitionOffsets)
                .all()
                .thenApply(
                        result -> {
                            Map<TopicPartition, Long> offsets = new HashMap<>();
                            result.forEach(
                                    (tp, offsetsResultInfo) -> {
                                        if (offsetsResultInfo != null) {
                                            offsets.put(tp, offsetsResultInfo.offset());
                                        }
                                    });
                            return offsets;
                        })
                .get();
    }

    public Map<TopicPartition, Long> listConsumerGroupOffsets(Collection<TopicPartition> partitions)
            throws ExecutionException, InterruptedException {
        ListConsumerGroupOffsetsOptions options =
                new ListConsumerGroupOffsetsOptions().topicPartitions(new ArrayList<>(partitions));
        return adminClient
                .listConsumerGroupOffsets(kafkaSourceConfig.getConsumerGroup(), options)
                .partitionsToOffsetAndMetadata()
                .thenApply(
                        result -> {
                            Map<TopicPartition, Long> offsets = new HashMap<>();
                            result.forEach(
                                    (tp, oam) -> {
                                        if (oam != null) {
                                            offsets.put(tp, oam.offset());
                                        }
                                    });
                            return offsets;
                        })
                .get();
    }

    private void triggerManagedDiscovery() {
        if (closed || managedDiscoveryInProgress) {
            return;
        }
        if (managedDiscoveryTimer != null) {
            managedDiscoveryTimer.cancel();
            managedDiscoveryTimer = null;
        }
        if (!context.isAssignmentCapacityAvailable()) {
            scheduleManagedDiscovery(MANAGED_CAPACITY_RETRY_DELAY);
            return;
        }
        managedDiscoveryInProgress = true;
        Set<TopicPartition> knownPartitions = new HashSet<>(assignedSplit.keySet());
        knownPartitions.addAll(pendingSplit.keySet());
        boolean dynamicDiscovery = initialized;
        boolean periodic = dynamicDiscovery && discoveryIntervalMillis > 0;
        coordinatorScheduler.callAsync(
                MANAGED_DISCOVERY_TASK_KEY,
                () -> discoverManagedSplits(knownPartitions, dynamicDiscovery),
                (result, failure) -> {
                    managedDiscoveryInProgress = false;
                    if (failure != null) {
                        // KafkaFuture.get wraps broker failures. Preserve the current assignment
                        // and retry only transient errors after the first successful discovery.
                        Throwable cause =
                                failure instanceof ExecutionException
                                        ? failure.getCause()
                                        : failure;
                        if (periodic
                                && (cause instanceof RetriableException
                                        || cause instanceof TimeoutException)) {
                            log.warn(
                                    "Kafka partition discovery failed with {}, retrying in {} ms",
                                    cause.getClass().getSimpleName(),
                                    discoveryIntervalMillis);
                            scheduleNextManagedDiscovery();
                            return;
                        }
                        throw new KafkaConnectorException(
                                KafkaConnectorErrorCode.DISCOVER_PARTITION_FAILED, failure);
                    }
                    topicMappingTablePathMap.putAll(result.topicMapping);
                    for (KafkaSourceSplit split : result.splits) {
                        TopicPartition partition = split.getTopicPartition();
                        if (!assignedSplit.containsKey(partition)
                                && !pendingSplit.containsKey(partition)) {
                            pendingSplit.put(partition, split);
                        }
                    }
                    assignSplit();
                    restoringSplits.clear();
                    initialized = true;
                    scheduleNextManagedDiscovery();
                },
                AsyncTaskOptions.builder()
                        .timeout(Duration.ofMinutes(1))
                        .failurePolicy(
                                periodic
                                        ? AsyncFailurePolicy.HANDLE_IN_COORDINATOR
                                        : AsyncFailurePolicy.FAIL_SOURCE)
                        .build());
    }

    private void scheduleNextManagedDiscovery() {
        if (!closed && discoveryIntervalMillis > 0) {
            scheduleManagedDiscovery(Duration.ofMillis(discoveryIntervalMillis));
        }
    }

    private void scheduleManagedDiscovery(Duration delay) {
        if (closed) {
            return;
        }
        managedDiscoveryTimer =
                coordinatorScheduler.scheduleInCoordinatorThread(
                        MANAGED_DISCOVERY_TIMER_KEY,
                        delay,
                        () -> {
                            managedDiscoveryTimer = null;
                            triggerManagedDiscovery();
                        });
    }

    private void triggerManagedSplitsBack() {
        if (closed || managedSplitsBackInProgress || managedSplitsBackRequests.isEmpty()) {
            return;
        }
        List<KafkaSourceSplit> returnedSplits = managedSplitsBackRequests.peek();
        managedSplitsBackInProgress = true;
        coordinatorScheduler.callAsync(
                MANAGED_SPLITS_BACK_TASK_KEY,
                () -> convertToNextSplit(returnedSplits),
                (nextSplit, failure) -> {
                    managedSplitsBackInProgress = false;
                    if (failure != null) {
                        throw new KafkaConnectorException(
                                KafkaConnectorErrorCode.ADD_SPLIT_BACK_TO_ENUMERATOR_FAILED,
                                failure);
                    }
                    if (managedSplitsBackRequests.poll() != returnedSplits) {
                        throw new IllegalStateException(
                                "Kafka managed split-back queue lost owner ordering");
                    }
                    nextSplit.keySet().forEach(assignedSplit::remove);
                    pendingSplit.putAll(nextSplit);
                    assignSplit();
                    triggerManagedSplitsBack();
                },
                AsyncTaskOptions.builder().timeout(Duration.ofMinutes(1)).build());
    }

    private ManagedDiscoveryResult discoverManagedSplits(
            Set<TopicPartition> knownPartitions, boolean dynamicDiscovery) throws Exception {
        // Runs on an engine async worker, so it must not mutate enumerator state and must not
        // resolve offsets for partitions it is going to discard. The coordinator event loop
        // applies the returned mapping when this result is handed back.
        DiscoveredTopicPartitions discovered = discoverTopicPartitions();
        Map<String, TablePath> topicMapping = discovered.topicMapping;
        Set<TopicPartition> partitions =
                discovered.partitions.stream()
                        .filter(partition -> !knownPartitions.contains(partition))
                        .collect(Collectors.toSet());
        if (partitions.isEmpty()) {
            return new ManagedDiscoveryResult(topicMapping, Collections.emptyList());
        }

        Map<TopicPartition, Long> latestOffsets = listOffsets(partitions, OffsetSpec.latest());
        Map<TopicPartition, Long> startOffsets =
                dynamicDiscovery
                        ? listOffsets(partitions, OffsetSpec.earliest())
                        : resolveManagedStartOffsets(partitions, topicMapping, latestOffsets);
        Map<TopicPartition, Long> timestampEndOffsets =
                resolveManagedTimestampEndOffsets(partitions, topicMapping);
        List<KafkaSourceSplit> discoveredSplits = new ArrayList<>(partitions.size());
        for (TopicPartition partition : partitions) {
            TablePath tablePath = topicMapping.get(partition.topic());
            KafkaSourceSplit split = new KafkaSourceSplit(tablePath, partition);
            Long resolvedStartOffset = startOffsets.get(partition);
            if (resolvedStartOffset != null) {
                split.setStartOffset(resolvedStartOffset);
            }
            split.setEndOffset(
                    isStreamingMode
                            ? Long.MAX_VALUE
                            : timestampEndOffsets.getOrDefault(
                                    partition, latestOffsets.getOrDefault(partition, -1L)));
            if (shouldIncludeManagedSplit(resolvedStartOffset)) {
                discoveredSplits.add(split);
            }
        }
        return new ManagedDiscoveryResult(topicMapping, discoveredSplits);
    }

    private boolean shouldIncludeManagedSplit(Long resolvedStartOffset) {
        // Preserve the legacy fallback for missing group/specific offsets. A negative offset is
        // skipped only when Kafka explicitly resolved the partition to that value.
        return isStreamingMode || resolvedStartOffset == null || resolvedStartOffset >= 0;
    }

    private Map<TopicPartition, Long> resolveManagedStartOffsets(
            Set<TopicPartition> partitions,
            Map<String, TablePath> topicMapping,
            Map<TopicPartition, Long> latestOffsets)
            throws ExecutionException, InterruptedException {
        Map<TopicPartition, Long> startOffsets = new HashMap<>();
        for (Map.Entry<TablePath, Set<TopicPartition>> entry :
                groupPartitionsByTablePath(partitions, topicMapping).entrySet()) {
            ConsumerMetadata metadata = tablePathMetadataMap.get(entry.getKey());
            Set<TopicPartition> tablePartitions = entry.getValue();
            switch (metadata.getStartMode()) {
                case EARLIEST:
                    startOffsets.putAll(listOffsets(tablePartitions, OffsetSpec.earliest()));
                    break;
                case GROUP_OFFSETS:
                    startOffsets.putAll(listConsumerGroupOffsets(tablePartitions));
                    break;
                case LATEST:
                    tablePartitions.forEach(
                            partition -> {
                                if (latestOffsets.containsKey(partition)) {
                                    startOffsets.put(partition, latestOffsets.get(partition));
                                }
                            });
                    break;
                case TIMESTAMP:
                    startOffsets.putAll(
                            listOffsets(
                                    tablePartitions,
                                    OffsetSpec.forTimestamp(metadata.getStartOffsetsTimestamp())));
                    break;
                case SPECIFIC_OFFSETS:
                    tablePartitions.forEach(
                            partition -> {
                                Long offset = metadata.getSpecificStartOffsets().get(partition);
                                if (offset != null) {
                                    startOffsets.put(partition, offset);
                                }
                            });
                    break;
                default:
                    break;
            }
        }
        return startOffsets;
    }

    private Map<TopicPartition, Long> resolveManagedTimestampEndOffsets(
            Set<TopicPartition> partitions, Map<String, TablePath> topicMapping)
            throws ExecutionException, InterruptedException {
        if (isStreamingMode) {
            return Collections.emptyMap();
        }
        Map<TopicPartition, Long> endOffsets = new HashMap<>();
        for (Map.Entry<TablePath, Set<TopicPartition>> entry :
                groupPartitionsByTablePath(partitions, topicMapping).entrySet()) {
            ConsumerMetadata metadata = tablePathMetadataMap.get(entry.getKey());
            if (metadata.getEndOffsetsTimestamp() != null) {
                endOffsets.putAll(
                        listOffsets(
                                entry.getValue(),
                                OffsetSpec.forTimestamp(metadata.getEndOffsetsTimestamp())));
            }
        }
        return endOffsets;
    }

    private Map<TablePath, Set<TopicPartition>> groupPartitionsByTablePath(
            Set<TopicPartition> partitions, Map<String, TablePath> topicMapping) {
        return partitions.stream()
                .collect(
                        Collectors.groupingBy(
                                partition -> topicMapping.get(partition.topic()),
                                Collectors.toSet()));
    }

    private void discoverySplits() throws ExecutionException, InterruptedException {
        fetchPendingPartitionSplit();
        assignSplit();
    }

    @VisibleForTesting
    public void fetchPendingPartitionSplit() throws ExecutionException, InterruptedException {
        getTopicInfo()
                .forEach(
                        split -> {
                            if (!assignedSplit.containsKey(split.getTopicPartition())) {
                                if (!pendingSplit.containsKey(split.getTopicPartition())) {
                                    if (initialized) {
                                        // For newly discovered partitions, set the start offset to
                                        // start from the earliest
                                        try {
                                            split.setStartOffset(
                                                    listOffsets(
                                                                    Collections.singletonList(
                                                                            split
                                                                                    .getTopicPartition()),
                                                                    OffsetSpec.earliest())
                                                            .get(split.getTopicPartition()));
                                        } catch (ExecutionException | InterruptedException e) {
                                            throw new RuntimeException(e);
                                        }
                                    }
                                    pendingSplit.put(split.getTopicPartition(), split);
                                }
                            }
                        });
    }

    /**
     * Side-effect-free result of one topic and partition discovery round.
     *
     * <p>Carrying the topic-to-table mapping as a return value instead of writing it straight into
     * {@code topicMappingTablePathMap} is what lets the managed lane run discovery on an engine
     * async worker while the coordinator event loop stays the only writer of enumerator state.
     */
    private static final class DiscoveredTopicPartitions {
        private final Map<String, TablePath> topicMapping;
        private final Set<TopicPartition> partitions;

        private DiscoveredTopicPartitions(
                Map<String, TablePath> topicMapping, Set<TopicPartition> partitions) {
            this.topicMapping = topicMapping;
            this.partitions = partitions;
        }
    }

    private static final class ManagedDiscoveryResult {
        private final Map<String, TablePath> topicMapping;
        private final List<KafkaSourceSplit> splits;

        private ManagedDiscoveryResult(
                Map<String, TablePath> topicMapping, List<KafkaSourceSplit> splits) {
            this.topicMapping = topicMapping;
            this.splits = splits;
        }
    }
}
