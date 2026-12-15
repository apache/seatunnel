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

public class AzureCosmosDBSourceSplitEnumerator
        implements SourceSplitEnumerator<AzureCosmosDBSourceSplit, AzureCosmosDBSourceState> {

    private static final Logger LOG =
            LoggerFactory.getLogger(AzureCosmosDBSourceSplitEnumerator.class);

    private final SourceSplitEnumerator.Context<AzureCosmosDBSourceSplit> enumeratorContext;
    private final Map<Integer, List<AzureCosmosDBSourceSplit>> pendingSplits;
    private final Set<Integer> signaledReaders = new HashSet<>();

    private boolean shouldEnumerate;

    public AzureCosmosDBSourceSplitEnumerator(
            Context<AzureCosmosDBSourceSplit> enumeratorContext,
            AzureCosmosDBSourceState sourceState) {
        this.enumeratorContext = enumeratorContext;
        this.shouldEnumerate = sourceState == null || sourceState.isShouldEnumerate();
        this.pendingSplits =
                sourceState == null ? new HashMap<>() : copySplits(sourceState.getPendingSplits());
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
            addPendingSplits(splits);
            // A checkpoint can return splits before the reader has registered.
            if (enumeratorContext.registeredReaders().contains(subtaskId)) {
                assignSplit(subtaskId);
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
        // no-op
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
            return new AzureCosmosDBSourceState(shouldEnumerate, copySplits(pendingSplits));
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
        List<AzureCosmosDBSourceSplit> assignment = pendingSplits.get(reader);
        if (assignment != null && !assignment.isEmpty()) {
            LOG.info("Assign splits {} to reader {}", assignment, reader);
            // Keep the split pending until delivery succeeds. A failure must reach the engine.
            enumeratorContext.assignSplit(reader, assignment);
            pendingSplits.remove(reader);
        } else if (signaledReaders.contains(reader)) {
            // Registration may have already delivered a restored split before run().
            return;
        }
        enumeratorContext.signalNoMoreSplits(reader);
        signaledReaders.add(reader);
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
