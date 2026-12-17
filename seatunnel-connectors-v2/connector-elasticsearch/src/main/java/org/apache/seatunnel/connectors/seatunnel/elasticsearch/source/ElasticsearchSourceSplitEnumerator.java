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
import java.util.ArrayList;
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

    private final Set<String> restoredSplitIds = new HashSet<>();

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
                            (reader, splits) ->
                                    this.pendingSplit.put(reader, new ArrayList<>(splits)));
        }
        this.elasticsearchConfigs = elasticsearchConfigs;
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
                restoredSplitIds.clear();
            }
            assignSplit(readers);
        }

        log.debug(
                "No more splits to assign." + " Sending NoMoreSplitsEvent to reader {}.", readers);
        readers.forEach(context::signalNoMoreSplits);
    }

    private void addPendingSplit(Collection<ElasticsearchSourceSplit> splits) {
        synchronized (stateLock) {
            int readerCount = context.currentParallelism();
            Set<String> existingSplitIds = collectExistingSplitIds();

            List<ElasticsearchSourceSplit> sortedSplits =
                    splits.stream()
                            .filter(
                                    split ->
                                            !restoredSplitIds.contains(split.splitId())
                                                    && existingSplitIds.add(split.splitId()))
                            .sorted(Comparator.comparing(ElasticsearchSourceSplit::splitId))
                            .collect(Collectors.toList());

            for (ElasticsearchSourceSplit split : sortedSplits) {
                int ownerReader = getSplitOwner(assignCount.getAndIncrement(), readerCount);
                log.info("Assigning {} to {} reader.", split, ownerReader);
                pendingSplit.computeIfAbsent(ownerReader, r -> new ArrayList<>()).add(split);
            }
        }
    }

    private void addPendingSplit(Collection<ElasticsearchSourceSplit> splits, int ownerReader) {
        synchronized (stateLock) {
            List<ElasticsearchSourceSplit> ownerSplits =
                    pendingSplit.computeIfAbsent(ownerReader, r -> new ArrayList<>());
            Set<String> existingSplitIds =
                    ownerSplits.stream()
                            .map(ElasticsearchSourceSplit::splitId)
                            .collect(Collectors.toSet());
            for (ElasticsearchSourceSplit split : splits) {
                if (existingSplitIds.add(split.splitId())) {
                    ownerSplits.add(split);
                }
            }
        }
    }

    private Set<String> collectExistingSplitIds() {
        return pendingSplit.values().stream()
                .flatMap(Collection::stream)
                .map(ElasticsearchSourceSplit::splitId)
                .collect(Collectors.toSet());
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
        for (ElasticsearchConfig elasticsearchConfig : elasticsearchConfigs) {

            String index = elasticsearchConfig.getIndex();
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
                    splits.add(new ElasticsearchSourceSplit(splitId, cloneCfg));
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
                if (shouldEnumerate) {
                    splits.forEach(split -> restoredSplitIds.add(split.splitId()));
                }
                addPendingSplit(splits, subtaskId);
                if (context.registeredReaders().contains(subtaskId)) {
                    assignSplit(Collections.singletonList(subtaskId));
                } else {
                    log.warn(
                            "Reader {} is not registered. Pending splits {} are not assigned.",
                            subtaskId,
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
            return new ElasticsearchSourceState(shouldEnumerate, pendingSplit);
        }
    }

    @Override
    public void notifyCheckpointComplete(long checkpointId) throws Exception {}
}
