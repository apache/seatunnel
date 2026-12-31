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

package org.apache.seatunnel.connectors.seatunnel.azurecosmosdb.source;

import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.common.utils.HashUtils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Assigns the single Cosmos DB scan and resumes returned splits from their continuation tokens.
 *
 * <p>Assignment and snapshots synchronize on {@code enumeratorContext} because Zeta's {@code
 * SourceSplitEnumeratorTask.triggerBarrier} holds the same monitor while taking the snapshot and
 * forwarding the barrier to readers. A private lock would allow delivery between those two steps. A
 * split stays pending until delivery succeeds, so a checkpoint either records it as pending or
 * sends the barrier after its assignment.
 */
public class AzureCosmosDBSourceSplitEnumerator
        implements SourceSplitEnumerator<AzureCosmosDBSourceSplit, AzureCosmosDBSourceState> {

    private static final Logger LOG =
            LoggerFactory.getLogger(AzureCosmosDBSourceSplitEnumerator.class);

    private final SourceSplitEnumerator.Context<AzureCosmosDBSourceSplit> enumeratorContext;
    private final Map<Integer, List<AzureCosmosDBSourceSplit>> pendingSplits;
    // A reader that received its completion signal can still receive a returned split.
    private final Set<Integer> signaledReaders = new HashSet<>();

    private boolean shouldEnumerate;
    private boolean awaitingReaderSplit;
    private boolean readerOwnsScan;

    public AzureCosmosDBSourceSplitEnumerator(
            Context<AzureCosmosDBSourceSplit> enumeratorContext,
            AzureCosmosDBSourceState sourceState) {
        this.enumeratorContext = enumeratorContext;
        this.pendingSplits =
                sourceState == null ? new HashMap<>() : copySplits(sourceState.getPendingSplits());
        this.shouldEnumerate =
                sourceState == null || (sourceState.isShouldEnumerate() && pendingSplits.isEmpty());
        this.readerOwnsScan = sourceState != null && sourceState.readerOwnsScan();
        this.awaitingReaderSplit = readerOwnsScan;
    }

    @Override
    public void open() {
        // no-op
    }

    @Override
    public void run() throws Exception {
        synchronized (enumeratorContext) {
            if (shouldEnumerate) {
                addPendingSplits(Collections.singletonList(new AzureCosmosDBSourceSplit(0)));
                shouldEnumerate = false;
            }
            // Restored splits still need delivery even when discovery has finished.
            for (int reader : enumeratorContext.registeredReaders()) {
                assignSplit(reader);
            }
        }
    }

    @Override
    public void close() throws IOException {
        // no-op
    }

    @Override
    public void addSplitsBack(List<AzureCosmosDBSourceSplit> splits, int subtaskId) {
        if (splits.isEmpty()) {
            return;
        }
        synchronized (enumeratorContext) {
            // The returned split already represents the single scan that run() would create.
            shouldEnumerate = false;
            awaitingReaderSplit = false;
            readerOwnsScan = false;
            addPendingSplits(splits);
            // A checkpoint can return splits before the reader has registered.
            for (int reader : enumeratorContext.registeredReaders()) {
                if (pendingSplits.containsKey(reader)) {
                    assignSplit(reader);
                }
            }
        }
    }

    @Override
    public int currentUnassignedSplitSize() {
        synchronized (enumeratorContext) {
            return pendingSplits.size();
        }
    }

    @Override
    public void handleSplitRequest(int subtaskId) {
        synchronized (enumeratorContext) {
            // Flink can restore the single scan directly to a reader, bypassing addSplitsBack.
            // Its first request confirms that the reader has the checkpointed split.
            if (readerOwnsScan) {
                awaitingReaderSplit = false;
                if (enumeratorContext.registeredReaders().contains(0)) {
                    assignSplit(0);
                }
            }
        }
    }

    @Override
    public void registerReader(int subtaskId) {
        synchronized (enumeratorContext) {
            if (pendingSplits.containsKey(subtaskId)) {
                assignSplit(subtaskId);
            }
        }
    }

    @Override
    public AzureCosmosDBSourceState snapshotState(long checkpointId) throws Exception {
        synchronized (enumeratorContext) {
            return new AzureCosmosDBSourceState(
                    shouldEnumerate, copySplits(pendingSplits), readerOwnsScan);
        }
    }

    @Override
    public void notifyCheckpointComplete(long checkpointId) throws Exception {
        // no-op
    }

    private void addPendingSplits(Collection<AzureCosmosDBSourceSplit> splits) {
        int readerCount = enumeratorContext.currentParallelism();
        for (AzureCosmosDBSourceSplit split : splits) {
            int ownerReader = getSplitOwner(split.getSplitId(), readerCount);
            List<AzureCosmosDBSourceSplit> pending =
                    pendingSplits.computeIfAbsent(ownerReader, id -> new ArrayList<>());
            // A retried return must not queue the same scan twice.
            pending.removeIf(previous -> previous.getSplitId().equals(split.getSplitId()));
            pending.add(split);
        }
    }

    private void assignSplit(int reader) {
        // Only reader 0 owns the single scan. Other readers can finish immediately on restore.
        if (reader == 0 && awaitingReaderSplit) {
            return;
        }
        List<AzureCosmosDBSourceSplit> assignment = pendingSplits.get(reader);
        if (assignment != null && !assignment.isEmpty()) {
            List<Integer> splitIds =
                    assignment.stream()
                            .map(AzureCosmosDBSourceSplit::getSplitId)
                            .collect(Collectors.toList());
            LOG.info("Assign splits {} to reader {}", splitIds, reader);
            try {
                enumeratorContext.assignSplit(reader, assignment);
            } catch (Exception e) {
                throw new IllegalStateException(
                        String.format(
                                "Failed to assign Azure Cosmos DB splits %s to reader %d",
                                splitIds, reader),
                        e);
            }
            pendingSplits.remove(reader);
            readerOwnsScan = true;
        }
        if (!signaledReaders.contains(reader)) {
            try {
                enumeratorContext.signalNoMoreSplits(reader);
            } catch (Exception e) {
                throw new IllegalStateException(
                        String.format(
                                "Failed to signal no more splits to Azure Cosmos DB reader %d",
                                reader),
                        e);
            }
            signaledReaders.add(reader);
        }
    }

    private static Map<Integer, List<AzureCosmosDBSourceSplit>> copySplits(
            Map<Integer, List<AzureCosmosDBSourceSplit>> splits) {
        Map<Integer, List<AzureCosmosDBSourceSplit>> copy = new HashMap<>();
        for (Map.Entry<Integer, List<AzureCosmosDBSourceSplit>> entry : splits.entrySet()) {
            List<AzureCosmosDBSourceSplit> readerSplits = new ArrayList<>();
            for (AzureCosmosDBSourceSplit split : entry.getValue()) {
                readerSplits.add(split.copy());
            }
            copy.put(entry.getKey(), readerSplits);
        }
        return copy;
    }

    private static int getSplitOwner(Integer splitId, int numReaders) {
        return HashUtils.bucketIndex(splitId, numReaders);
    }
}
