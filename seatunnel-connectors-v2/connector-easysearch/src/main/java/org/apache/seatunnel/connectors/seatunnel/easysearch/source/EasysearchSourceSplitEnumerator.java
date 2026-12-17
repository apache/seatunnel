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

package org.apache.seatunnel.connectors.seatunnel.easysearch.source;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.connectors.seatunnel.easysearch.client.EasysearchClient;
import org.apache.seatunnel.connectors.seatunnel.easysearch.config.EasysearchSourceOptions;
import org.apache.seatunnel.connectors.seatunnel.easysearch.dto.source.IndexDocsCount;
import org.apache.seatunnel.connectors.seatunnel.easysearch.dto.source.SourceIndexInfo;
import org.apache.seatunnel.connectors.seatunnel.easysearch.exception.EasysearchConnectorException;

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

import static org.apache.seatunnel.connectors.seatunnel.easysearch.exception.EasysearchConnectorErrorCode.UNSUPPORTED_OPERATION;

@Slf4j
public class EasysearchSourceSplitEnumerator
        implements SourceSplitEnumerator<EasysearchSourceSplit, EasysearchSourceState> {

    private final Object stateLock = new Object();
    private final SourceSplitEnumerator.Context<EasysearchSourceSplit> context;
    private final ReadonlyConfig pluginConfig;
    private final Map<Integer, List<EasysearchSourceSplit>> pendingSplit;
    private final Set<String> restoredSplitKeys = new HashSet<>();
    private final AtomicInteger assignCount = new AtomicInteger(0);
    private final List<String> source;
    private EasysearchClient ezsClient;
    private volatile boolean shouldEnumerate;

    public EasysearchSourceSplitEnumerator(
            SourceSplitEnumerator.Context<EasysearchSourceSplit> context,
            ReadonlyConfig pluginConfig,
            List<String> source) {
        this(context, null, pluginConfig, source);
    }

    public EasysearchSourceSplitEnumerator(
            SourceSplitEnumerator.Context<EasysearchSourceSplit> context,
            EasysearchSourceState sourceState,
            ReadonlyConfig pluginConfig,
            List<String> source) {
        this.context = context;
        this.pluginConfig = pluginConfig;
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
            if (this.shouldEnumerate) {
                this.pendingSplit.values().stream()
                        .flatMap(Collection::stream)
                        .map(EasysearchSourceSplitEnumerator::splitKey)
                        .forEach(this.restoredSplitKeys::add);
            }
            this.assignCount.set(sourceState.getAssignCount());
        }
        this.source = source;
    }

    private int resolveTargetReader(int reader) {
        int parallelism = context.currentParallelism();
        if (parallelism > 0 && (reader < 0 || reader >= parallelism)) {
            return Math.floorMod(reader, parallelism);
        }
        return reader;
    }

    private static int getSplitOwner(int assignCount, int numReaders) {
        return assignCount % numReaders;
    }

    @Override
    public void open() {
        ezsClient = EasysearchClient.createInstance(pluginConfig);
    }

    @Override
    public void run() {
        Set<Integer> readers = context.registeredReaders();
        List<EasysearchSourceSplit> newSplits = null;
        if (shouldEnumerate) {
            newSplits = getEasysearchSplit();
        }

        synchronized (stateLock) {
            if (shouldEnumerate && newSplits != null) {
                addPendingSplit(newSplits);
                shouldEnumerate = false;
                restoredSplitKeys.clear();
            }

            // A retry or restore can have pending splits even after index discovery has finished.
            assignSplit(readers);
        }
        log.debug(
                "No more splits to assign." + " Sending NoMoreSplitsEvent to reader {}.", readers);
        readers.forEach(context::signalNoMoreSplits);
    }

    private void addPendingSplit(Collection<EasysearchSourceSplit> splits) {
        synchronized (stateLock) {
            int readerCount = context.currentParallelism();
            Set<String> existingKeys = collectExistingSplitKeys();
            splits.stream()
                    .filter(
                            split -> {
                                String key = splitKey(split);
                                return !restoredSplitKeys.contains(key) && existingKeys.add(key);
                            })
                    .sorted(
                            Comparator.comparing(EasysearchSourceSplitEnumerator::splitKey)
                                    .thenComparing(EasysearchSourceSplit::splitId))
                    .forEach(
                            split -> {
                                int ownerReader =
                                        getSplitOwner(assignCount.getAndIncrement(), readerCount);
                                log.info("Assigning {} to {} reader.", split, ownerReader);
                                pendingSplit
                                        .computeIfAbsent(ownerReader, r -> new ArrayList<>())
                                        .add(split);
                            });
        }
    }

    private void addPendingSplit(Collection<EasysearchSourceSplit> splits, int ownerReader) {
        synchronized (stateLock) {
            int targetReader = resolveTargetReader(ownerReader);
            List<EasysearchSourceSplit> ownerSplits =
                    pendingSplit.computeIfAbsent(targetReader, r -> new ArrayList<>());
            Map<String, Integer> existingCounts = new HashMap<>();
            for (EasysearchSourceSplit existing : ownerSplits) {
                existingCounts.merge(splitKey(existing), 1, Integer::sum);
            }
            Map<String, Integer> seenInBatch = new HashMap<>();
            for (EasysearchSourceSplit split : splits) {
                String key = splitKey(split);
                int seen = seenInBatch.merge(key, 1, Integer::sum);
                if (seen > existingCounts.getOrDefault(key, 0)) {
                    ownerSplits.add(split);
                }
            }
        }
    }

    private Set<String> collectExistingSplitKeys() {
        return pendingSplit.values().stream()
                .flatMap(Collection::stream)
                .map(EasysearchSourceSplitEnumerator::splitKey)
                .collect(Collectors.toSet());
    }

    private static String splitKey(EasysearchSourceSplit split) {
        if (split.getSourceIndexInfo() != null && split.getSourceIndexInfo().getIndex() != null) {
            return split.getSourceIndexInfo().getIndex();
        }
        return split.splitId();
    }

    private void assignSplit(Collection<Integer> readers) {
        log.debug("Assign pendingSplits to readers {}", readers);

        synchronized (stateLock) {
            for (int reader : readers) {
                List<EasysearchSourceSplit> assignmentForReader = pendingSplit.get(reader);
                if (assignmentForReader != null && !assignmentForReader.isEmpty()) {
                    List<EasysearchSourceSplit> splitsToAssign =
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

    List<EasysearchSourceSplit> getEasysearchSplit() {
        List<EasysearchSourceSplit> splits = new ArrayList<>();
        String scrollTime = pluginConfig.get(EasysearchSourceOptions.SCROLL_TIME);

        int scrollSize = pluginConfig.get(EasysearchSourceOptions.SCROLL_SIZE);
        Map query = pluginConfig.get(EasysearchSourceOptions.QUERY);

        List<IndexDocsCount> indexDocsCounts =
                ezsClient.getIndexDocsCount(pluginConfig.get(EasysearchSourceOptions.INDEX));
        indexDocsCounts =
                indexDocsCounts.stream()
                        .filter(x -> x.getDocsCount() != null && x.getDocsCount() > 0)
                        .sorted(Comparator.comparingLong(IndexDocsCount::getDocsCount))
                        .collect(Collectors.toList());
        for (IndexDocsCount indexDocsCount : indexDocsCounts) {
            splits.add(
                    new EasysearchSourceSplit(
                            String.valueOf(indexDocsCount.getIndex().hashCode()),
                            new SourceIndexInfo(
                                    indexDocsCount.getIndex(),
                                    source,
                                    query,
                                    scrollTime,
                                    scrollSize)));
        }
        return splits;
    }

    @Override
    public void close() throws IOException {
        ezsClient.close();
    }

    @Override
    public void addSplitsBack(List<EasysearchSourceSplit> splits, int subtaskId) {
        if (!splits.isEmpty()) {
            synchronized (stateLock) {
                int targetReader = resolveTargetReader(subtaskId);
                if (shouldEnumerate) {
                    splits.forEach(split -> restoredSplitKeys.add(splitKey(split)));
                }
                addPendingSplit(splits, targetReader);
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
        throw new EasysearchConnectorException(
                UNSUPPORTED_OPERATION, "Unsupported handleSplitRequest: " + subtaskId);
    }

    @Override
    public void registerReader(int subtaskId) {
        log.debug("Register reader {} to EasysearchSourceSplitEnumerator.", subtaskId);
        synchronized (stateLock) {
            if (!pendingSplit.isEmpty()) {
                assignSplit(Collections.singletonList(subtaskId));
            }
        }
    }

    @Override
    public EasysearchSourceState snapshotState(long checkpointId) throws Exception {
        synchronized (stateLock) {
            return new EasysearchSourceState(
                    shouldEnumerate, pendingSplit, assignCount.get(), restoredSplitKeys);
        }
    }

    @Override
    public void notifyCheckpointComplete(long checkpointId) throws Exception {}
}
