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

package org.apache.seatunnel.connectors.seatunnel.typesense.source;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.common.exception.CommonErrorCodeDeprecated;
import org.apache.seatunnel.connectors.seatunnel.typesense.config.TypesenseBaseOptions;
import org.apache.seatunnel.connectors.seatunnel.typesense.config.TypesenseSourceOptions;
import org.apache.seatunnel.connectors.seatunnel.typesense.dto.SourceCollectionInfo;
import org.apache.seatunnel.connectors.seatunnel.typesense.exception.TypesenseConnectorException;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

@Slf4j
public class TypesenseSourceSplitEnumerator
        implements SourceSplitEnumerator<TypesenseSourceSplit, TypesenseSourceState> {

    private final SourceSplitEnumerator.Context<TypesenseSourceSplit> context;

    private final ReadonlyConfig config;

    private final Map<Integer, List<TypesenseSourceSplit>> pendingSplit;

    private final Set<Integer> assignedReaders = new HashSet<>();

    private int assignCount;

    private boolean shouldEnumerate;

    private boolean restoringPendingSplits;

    public TypesenseSourceSplitEnumerator(
            SourceSplitEnumerator.Context<TypesenseSourceSplit> context, ReadonlyConfig config) {
        this(context, null, config);
    }

    public TypesenseSourceSplitEnumerator(
            SourceSplitEnumerator.Context<TypesenseSourceSplit> context,
            TypesenseSourceState sourceState,
            ReadonlyConfig config) {
        this.context = context;
        this.config = config;
        this.pendingSplit = new HashMap<>();
        this.shouldEnumerate = sourceState == null;
        if (sourceState != null) {
            // A checkpoint may refer to readers removed by a decrease in parallelism.
            int parallelism = context.currentParallelism();
            sourceState
                    .getPendingSplit()
                    .forEach(
                            (reader, splits) -> {
                                int owner = getSplitOwner(reader, parallelism);
                                pendingSplit
                                        .computeIfAbsent(owner, ignored -> new ArrayList<>())
                                        .addAll(copySplits(splits));
                            });
            // Legacy snapshots could capture the flag before the live pending map was populated.
            this.shouldEnumerate = sourceState.isShouldEnumerate() && pendingSplit.isEmpty();
            this.assignCount = sourceState.getAssignCount();
            this.restoringPendingSplits = !pendingSplit.isEmpty();
        }
    }

    @Override
    public void open() {
        // Nothing
    }

    @Override
    public void run() throws Exception {
        Set<Integer> readers;
        // Zeta also holds the context monitor when dispatching checkpoint barriers.
        synchronized (context) {
            readers = context.registeredReaders();
            if (shouldEnumerate) {
                addPendingSplit(getTypesenseSplit());
                shouldEnumerate = false;
            }
            readers.forEach(this::assignSplit);
            restoringPendingSplits = false;
        }
        readers.forEach(context::signalNoMoreSplits);
    }

    private void addPendingSplit(Collection<TypesenseSourceSplit> splits) {
        int readerCount = context.currentParallelism();
        splits.stream()
                .sorted(Comparator.comparing(TypesenseSourceSplit::splitId))
                .forEach(
                        split -> {
                            int ownerReader = getSplitOwner(assignCount++, readerCount);
                            log.info("Assigning {} to {} reader.", split.splitId(), ownerReader);
                            pendingSplit
                                    .computeIfAbsent(ownerReader, r -> new ArrayList<>())
                                    .add(split);
                        });
    }

    private void assignSplit(int reader) {
        List<TypesenseSourceSplit> splits = pendingSplit.get(reader);
        if (splits != null && !splits.isEmpty()) {
            try {
                context.assignSplit(reader, splits);
            } catch (Exception failure) {
                log.error(
                        "Failed to assign Typesense splits {} to reader {}",
                        splitIds(splits),
                        reader,
                        failure);
                throw failure;
            }
            pendingSplit.remove(reader);
            assignedReaders.add(reader);
        }
    }

    private static Set<String> splitIds(List<TypesenseSourceSplit> splits) {
        return splits.stream().map(TypesenseSourceSplit::splitId).collect(Collectors.toSet());
    }

    private static int getSplitOwner(int assignCount, int numReaders) {
        return assignCount % numReaders;
    }

    private List<TypesenseSourceSplit> getTypesenseSplit() {
        List<TypesenseSourceSplit> splits = new ArrayList<>();

        String collection = config.get(TypesenseBaseOptions.COLLECTION);
        String query = config.get(TypesenseSourceOptions.QUERY);
        int queryBatchSize = config.get(TypesenseSourceOptions.QUERY_BATCH_SIZE);
        splits.add(
                new TypesenseSourceSplit(
                        collection,
                        new SourceCollectionInfo(collection, query, 0, 0, queryBatchSize)));
        return splits;
    }

    @Override
    public void close() throws IOException {
        // Nothing
    }

    @Override
    public void addSplitsBack(List<TypesenseSourceSplit> splits, int subtaskId) {
        if (splits.isEmpty()) {
            return;
        }
        synchronized (context) {
            int owner = getSplitOwner(subtaskId, context.currentParallelism());
            Set<String> returnedIds = splitIds(splits);
            // Prefer the reader's offset if both checkpoint snapshots contain the split.
            shouldEnumerate = false;
            pendingSplit
                    .values()
                    .forEach(list -> list.removeIf(split -> returnedIds.contains(split.splitId())));
            pendingSplit.values().removeIf(List::isEmpty);
            pendingSplit.computeIfAbsent(owner, ignored -> new ArrayList<>()).addAll(splits);
            // Zeta may still map the subtask to the failed worker until its replacement registers.
            if (context.registeredReaders().contains(owner) && !assignedReaders.contains(owner)) {
                assignSplit(owner);
            } else {
                log.debug(
                        "Waiting for reader {} to register for Typesense splits {}",
                        owner,
                        returnedIds);
            }
        }
    }

    @Override
    public int currentUnassignedSplitSize() {
        synchronized (context) {
            return pendingSplit.values().stream().mapToInt(List::size).sum();
        }
    }

    @Override
    public void handleSplitRequest(int subtaskId) {
        throw new TypesenseConnectorException(
                CommonErrorCodeDeprecated.UNSUPPORTED_OPERATION,
                "Unsupported handleSplitRequest: " + subtaskId);
    }

    @Override
    public void registerReader(int subtaskId) {
        log.debug("Register reader {} to TypesenseSourceSplitEnumerator.", subtaskId);
        synchronized (context) {
            assignedReaders.remove(subtaskId);
            // A reader may register before returning its own copy of a checkpointed split.
            // Let run() assign restored work once the startup callbacks have been processed.
            if (!restoringPendingSplits) {
                assignSplit(subtaskId);
            }
        }
    }

    @Override
    public TypesenseSourceState snapshotState(long checkpointId) throws Exception {
        synchronized (context) {
            Map<Integer, List<TypesenseSourceSplit>> snapshot = new HashMap<>();
            pendingSplit.forEach((reader, splits) -> snapshot.put(reader, copySplits(splits)));
            return new TypesenseSourceState(shouldEnumerate, snapshot, assignCount);
        }
    }

    // In-process readers can advance the offset before the checkpoint is serialized.
    private static List<TypesenseSourceSplit> copySplits(List<TypesenseSourceSplit> splits) {
        List<TypesenseSourceSplit> copy = new ArrayList<>(splits.size());
        for (TypesenseSourceSplit split : splits) {
            SourceCollectionInfo info = split.getSourceCollectionInfo();
            copy.add(
                    new TypesenseSourceSplit(
                            split.splitId(),
                            new SourceCollectionInfo(
                                    info.getCollection(),
                                    info.getQuery(),
                                    info.getFound(),
                                    info.getOffset(),
                                    info.getQueryBatchSize())));
        }
        return copy;
    }

    @Override
    public void notifyCheckpointComplete(long checkpointId) throws Exception {}
}
