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

package org.apache.seatunnel.connectors.seatunnel.elasticsearch.source;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.common.exception.CommonErrorCode;
import org.apache.seatunnel.connectors.seatunnel.elasticsearch.client.EsRestClient;
import org.apache.seatunnel.connectors.seatunnel.elasticsearch.config.ElasticsearchConfig;
import org.apache.seatunnel.connectors.seatunnel.elasticsearch.config.SearchTypeEnum;
import org.apache.seatunnel.connectors.seatunnel.elasticsearch.dto.source.IndexDocsCount;
import org.apache.seatunnel.connectors.seatunnel.elasticsearch.exception.ElasticsearchConnectorException;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.lang.reflect.Array;
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

@Slf4j
public class ElasticsearchSourceSplitEnumerator
        implements SourceSplitEnumerator<ElasticsearchSourceSplit, ElasticsearchSourceState> {

    private final SourceSplitEnumerator.Context<ElasticsearchSourceSplit> context;

    private final ReadonlyConfig connConfig;

    private EsRestClient esRestClient;

    private final Object stateLock = new Object();

    private Map<Integer, List<ElasticsearchSourceSplit>> pendingSplit;

    private final Set<String> restoredSplitKeys = new HashSet<>();
    private final Map<String, Integer> restoredSplitCounts = new HashMap<>();

    private final List<ElasticsearchConfig> elasticsearchConfigs;

    private volatile boolean shouldEnumerate;
    private final AtomicInteger assignCount = new AtomicInteger(0);

    public ElasticsearchSourceSplitEnumerator(
            SourceSplitEnumerator.Context<ElasticsearchSourceSplit> context,
            ReadonlyConfig connConfig,
            List<ElasticsearchConfig> elasticsearchConfigs) {
        this(context, null, connConfig, elasticsearchConfigs);
    }

    public ElasticsearchSourceSplitEnumerator(
            SourceSplitEnumerator.Context<ElasticsearchSourceSplit> context,
            ElasticsearchSourceState sourceState,
            ReadonlyConfig connConfig,
            List<ElasticsearchConfig> elasticsearchConfigs) {
        this.context = context;
        this.connConfig = connConfig;
        this.pendingSplit = new HashMap<>();
        this.shouldEnumerate = sourceState == null;
        if (sourceState != null) {
            this.shouldEnumerate = sourceState.isShouldEnumerate();
            sourceState
                    .getPendingSplit()
                    .forEach(
                            (reader, splits) -> {
                                int targetReader = resolveTargetReader(reader);
                                this.pendingSplit
                                        .computeIfAbsent(targetReader, r -> new ArrayList<>())
                                        .addAll(splits);
                            });
            this.restoredSplitKeys.addAll(sourceState.getRestoredSplitKeys());
            this.restoredSplitCounts.putAll(sourceState.getRestoredSplitCounts());
            for (String key : this.restoredSplitKeys) {
                this.restoredSplitCounts.putIfAbsent(key, 1);
            }
            if (this.shouldEnumerate) {
                Map<String, Integer> pendingKeyCounts = new HashMap<>();
                this.pendingSplit.values().stream()
                        .flatMap(Collection::stream)
                        .forEach(
                                split -> {
                                    String key = splitKey(split);
                                    this.restoredSplitKeys.add(key);
                                    pendingKeyCounts.merge(key, 1, Integer::sum);
                                });
                pendingKeyCounts.forEach(
                        (key, count) -> this.restoredSplitCounts.merge(key, count, Math::max));
            }
        }
        this.elasticsearchConfigs = elasticsearchConfigs;
    }

    private int resolveTargetReader(int reader) {
        int parallelism = context.currentParallelism();
        if (parallelism > 0 && (reader < 0 || reader >= parallelism)) {
            return Math.floorMod(reader, parallelism);
        }
        return reader;
    }

    @Override
    public void open() {
        esRestClient = EsRestClient.createInstance(connConfig);
    }

    @Override
    public void run() {
        Set<Integer> readers = context.registeredReaders();
        List<ElasticsearchSourceSplit> newSplits = null;
        if (shouldEnumerate) {
            newSplits = getElasticsearchSplit();
        }

        synchronized (stateLock) {
            if (shouldEnumerate && newSplits != null) {
                addPendingSplit(newSplits);
                shouldEnumerate = false;
                restoredSplitKeys.clear();
                restoredSplitCounts.clear();
            }
            // A restored enumerator may still have pending splits after enumeration is complete.
            assignSplit(readers);
        }

        log.debug(
                "No more splits to assign." + " Sending NoMoreSplitsEvent to reader {}.", readers);
        readers.forEach(context::signalNoMoreSplits);
    }

    private void addPendingSplit(Collection<ElasticsearchSourceSplit> splits) {
        synchronized (stateLock) {
            int readerCount = context.currentParallelism();
            Set<String> existingKeys = collectExistingSplitKeys();

            List<ElasticsearchSourceSplit> sortedSplits =
                    splits.stream()
                            .filter(
                                    split ->
                                            !consumeRestoredSplit(split)
                                                    && existingKeys.add(splitKey(split)))
                            .sorted(
                                    Comparator.comparing(
                                                    ElasticsearchSourceSplitEnumerator::splitKey)
                                            .thenComparing(ElasticsearchSourceSplit::splitId))
                            .collect(Collectors.toList());

            for (ElasticsearchSourceSplit split : sortedSplits) {
                int ownerReader = getSplitOwner(assignCount.getAndIncrement(), readerCount);
                log.info("Assigning {} to {} reader.", split, ownerReader);
                pendingSplit.computeIfAbsent(ownerReader, r -> new ArrayList<>()).add(split);
            }
        }
    }

    private Map<String, Integer> addPendingSplit(
            Collection<ElasticsearchSourceSplit> splits, int ownerReader) {
        synchronized (stateLock) {
            int targetReader = resolveTargetReader(ownerReader);
            List<ElasticsearchSourceSplit> ownerSplits =
                    pendingSplit.computeIfAbsent(targetReader, r -> new ArrayList<>());
            Map<String, Integer> existingCounts = new HashMap<>();
            for (ElasticsearchSourceSplit existing : ownerSplits) {
                existingCounts.merge(splitKey(existing), 1, Integer::sum);
            }
            Map<String, Integer> seenInBatch = new HashMap<>();
            Map<String, Integer> addedCounts = new HashMap<>();
            for (ElasticsearchSourceSplit split : splits) {
                String key = splitKey(split);
                int seen = seenInBatch.merge(key, 1, Integer::sum);
                if (seen > existingCounts.getOrDefault(key, 0)) {
                    ownerSplits.add(split);
                    addedCounts.merge(key, 1, Integer::sum);
                }
            }
            return addedCounts;
        }
    }

    private Set<String> collectExistingSplitKeys() {
        return pendingSplit.values().stream()
                .flatMap(Collection::stream)
                .map(ElasticsearchSourceSplitEnumerator::splitKey)
                .collect(Collectors.toSet());
    }

    private boolean consumeRestoredSplit(ElasticsearchSourceSplit split) {
        if (decrementRestoredCount(splitKey(split))) {
            return true;
        }
        // Preserve compatibility when restoring older checkpoints whose splits lacked
        // configIndexKey.
        if (split.getConfigIndexKey() != null && split.getElasticsearchConfig() != null) {
            return decrementRestoredCount(
                    legacySplitKey(split.splitId(), split.getElasticsearchConfig()));
        }
        return false;
    }

    private boolean decrementRestoredCount(String key) {
        Integer count = restoredSplitCounts.get(key);
        if (count != null && count > 0) {
            if (count == 1) {
                restoredSplitCounts.remove(key);
                restoredSplitKeys.remove(key);
            } else {
                restoredSplitCounts.put(key, count - 1);
            }
            return true;
        }
        return false;
    }

    private static String splitKey(ElasticsearchSourceSplit split) {
        if (split.getConfigIndexKey() != null) {
            return split.getConfigIndexKey() + "#" + split.splitId();
        }
        if (split.getElasticsearchConfig() != null) {
            return legacySplitKey(split.splitId(), split.getElasticsearchConfig());
        }
        return split.splitId();
    }

    private static String legacySplitKey(String splitId, ElasticsearchConfig config) {
        String tablePath = null;
        Object rowType = null;
        if (config.getCatalogTable() != null) {
            tablePath =
                    config.getCatalogTable().getTableId() != null
                            ? config.getCatalogTable().getTableId().toTablePath().getFullName()
                            : null;
            rowType = config.getCatalogTable().getSeaTunnelRowType();
        }
        List<Object> fields =
                Arrays.asList(
                        splitId,
                        config.getIndex(),
                        config.getSliceId(),
                        config.getSliceMax(),
                        config.getSearchType(),
                        config.getSearchApiType(),
                        config.getQuery(),
                        config.getSqlQuery(),
                        config.getRuntimeFields(),
                        config.getSource(),
                        config.getScrollTime(),
                        config.getScrollSize(),
                        config.getPitKeepAlive(),
                        config.getPitBatchSize(),
                        tablePath,
                        rowType);
        return "legacy:" + canonicalValue(fields);
    }

    private static String canonicalValue(Object value) {
        StringBuilder sb = new StringBuilder();
        appendCanonical(sb, value);
        return sb.toString();
    }

    private static void appendCanonical(StringBuilder sb, Object value) {
        if (value == null) {
            sb.append("null;");
            return;
        }
        if (value instanceof Boolean) {
            sb.append("bool:").append(value).append(';');
            return;
        }
        if (value instanceof Number) {
            sb.append("num(")
                    .append(value.getClass().getName())
                    .append("):")
                    .append(value)
                    .append(';');
            return;
        }
        if (value instanceof Enum<?>) {
            String name = ((Enum<?>) value).name();
            sb.append("enum(")
                    .append(value.getClass().getName())
                    .append("):")
                    .append(name.length())
                    .append(':')
                    .append(name)
                    .append(';');
            return;
        }
        if (value instanceof CharSequence) {
            String str = value.toString();
            sb.append("str:").append(str.length()).append(':').append(str).append(';');
            return;
        }
        if (value instanceof Map<?, ?>) {
            List<Map.Entry<String, String>> entries = new ArrayList<>(((Map<?, ?>) value).size());
            for (Map.Entry<?, ?> entry : ((Map<?, ?>) value).entrySet()) {
                entries.add(
                        new AbstractMap.SimpleImmutableEntry<>(
                                canonicalValue(entry.getKey()), canonicalValue(entry.getValue())));
            }
            entries.sort(
                    Comparator.comparing(Map.Entry<String, String>::getKey)
                            .thenComparing(Map.Entry::getValue));
            sb.append("map:").append(entries.size()).append('{');
            for (Map.Entry<String, String> entry : entries) {
                sb.append(entry.getKey()).append(entry.getValue());
            }
            sb.append("};");
            return;
        }
        if (value instanceof Collection<?>) {
            Collection<?> collection = (Collection<?>) value;
            sb.append("list:").append(collection.size()).append('[');
            for (Object item : collection) {
                appendCanonical(sb, item);
            }
            sb.append("];");
            return;
        }
        if (value.getClass().isArray()) {
            int length = Array.getLength(value);
            sb.append("arr(")
                    .append(value.getClass().getComponentType().getName())
                    .append("):")
                    .append(length)
                    .append('[');
            for (int i = 0; i < length; i++) {
                appendCanonical(sb, Array.get(value, i));
            }
            sb.append("];");
            return;
        }
        String fallback = String.valueOf(value);
        sb.append("obj(")
                .append(value.getClass().getName())
                .append("):")
                .append(fallback.length())
                .append(':')
                .append(fallback)
                .append(';');
    }

    private static int getSplitOwner(int assignCount, int numReaders) {
        return assignCount % numReaders;
    }

    private void assignSplit(Collection<Integer> readers) {
        log.debug("Assign pendingSplits to readers {}", readers);

        synchronized (stateLock) {
            for (int reader : readers) {
                List<ElasticsearchSourceSplit> assignmentForReader = pendingSplit.get(reader);
                if (assignmentForReader != null && !assignmentForReader.isEmpty()) {
                    List<ElasticsearchSourceSplit> splitsToAssign =
                            new ArrayList<>(assignmentForReader);
                    log.info("Assign splits {} to reader {}", splitsToAssign, reader);
                    try {
                        context.assignSplit(reader, splitsToAssign);
                        pendingSplit.remove(reader);
                    } catch (Exception e) {
                        log.error(
                                "Failed to assign splits {} to reader {}",
                                splitsToAssign,
                                reader,
                                e);
                        throw e;
                    }
                }
            }
        }
    }

    List<ElasticsearchSourceSplit> getElasticsearchSplit() {
        List<ElasticsearchSourceSplit> splits = new ArrayList<>();
        for (int configIndex = 0; configIndex < elasticsearchConfigs.size(); configIndex++) {
            ElasticsearchConfig elasticsearchConfig = elasticsearchConfigs.get(configIndex);
            String index = elasticsearchConfig.getIndex();
            String configIndexKey = configIndex + ":" + index;
            List<IndexDocsCount> indexDocsCounts = esRestClient.getIndexDocsCount(index);
            indexDocsCounts =
                    indexDocsCounts.stream()
                            .filter(x -> x.getDocsCount() != null && x.getDocsCount() > 0)
                            .sorted(Comparator.comparingLong(IndexDocsCount::getDocsCount))
                            .collect(Collectors.toList());
            int sliceMax = Math.max(1, elasticsearchConfig.getSliceMax());
            if (SearchTypeEnum.SQL.equals(elasticsearchConfig.getSearchType()) && sliceMax > 1) {
                log.warn("SQL search_type does not support slicing. slice_max will be ignored.");
                sliceMax = 1;
            }
            for (IndexDocsCount indexDocsCount : indexDocsCounts) {
                String indexName = indexDocsCount.getIndex();
                for (int sliceId = 0; sliceId < sliceMax; sliceId++) {
                    ElasticsearchConfig cloneCfg = elasticsearchConfig.clone();
                    cloneCfg.setIndex(indexName);
                    cloneCfg.setSliceId(sliceId);
                    cloneCfg.setSliceMax(sliceMax);
                    String splitId = sliceMax > 1 ? indexName + "#" + sliceId : indexName;
                    splits.add(new ElasticsearchSourceSplit(splitId, cloneCfg, configIndexKey));
                }
            }
        }
        return splits;
    }

    @Override
    public void close() throws IOException {
        esRestClient.close();
    }

    @Override
    public void addSplitsBack(List<ElasticsearchSourceSplit> splits, int subtaskId) {
        if (!splits.isEmpty()) {
            synchronized (stateLock) {
                int targetReader = resolveTargetReader(subtaskId);
                Map<String, Integer> addedCounts = addPendingSplit(splits, targetReader);
                if (shouldEnumerate) {
                    addedCounts.forEach(
                            (key, count) -> {
                                restoredSplitKeys.add(key);
                                restoredSplitCounts.merge(key, count, Integer::sum);
                            });
                }
                if (context.registeredReaders().contains(targetReader)) {
                    assignSplit(Collections.singletonList(targetReader));
                } else {
                    log.warn(
                            "Reader {} is not registered. Pending splits {} are not assigned.",
                            targetReader,
                            splits);
                }
            }
        }
    }

    @Override
    public int currentUnassignedSplitSize() {
        synchronized (stateLock) {
            return pendingSplit.values().stream().mapToInt(List::size).sum();
        }
    }

    @Override
    public void handleSplitRequest(int subtaskId) {
        throw new ElasticsearchConnectorException(
                CommonErrorCode.OPERATION_NOT_SUPPORTED,
                "Unsupported handleSplitRequest: " + subtaskId);
    }

    @Override
    public void registerReader(int subtaskId) {
        log.debug("Register reader {} to ElasticsearchSourceSplitEnumerator.", subtaskId);
        synchronized (stateLock) {
            if (!pendingSplit.isEmpty()) {
                assignSplit(Collections.singletonList(subtaskId));
            }
        }
    }

    @Override
    public ElasticsearchSourceState snapshotState(long checkpointId) throws Exception {
        synchronized (stateLock) {
            return new ElasticsearchSourceState(
                    shouldEnumerate, pendingSplit, restoredSplitKeys, restoredSplitCounts);
        }
    }

    @Override
    public void notifyCheckpointComplete(long checkpointId) throws Exception {}
}
