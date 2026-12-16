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
package org.apache.seatunnel.connectors.seatunnel.tablestore.source;

import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.connectors.seatunnel.tablestore.config.TableStoreConfig;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Keeps each table split pending until delivery succeeds. Returned splits mark their current owners
 * for completion after reassignment. Checkpoints retain both pending splits and completion markers
 * so a failed completion signal can be retried without resending delivered splits.
 *
 * <p>Delivery and completion calls hold the same context lock as checkpointing. A slow call can
 * delay a checkpoint, but the snapshot always sees the result of the call and its state update
 * together.
 */
@Slf4j
public class TableStoreSourceSplitEnumerator
        implements SourceSplitEnumerator<TableStoreSourceSplit, TableStoreSourceState> {

    private final SourceSplitEnumerator.Context<TableStoreSourceSplit> enumeratorContext;
    // Key each reader's pending splits by ID so a retried return queues each split only once.
    private final Map<Integer, Map<Integer, TableStoreSourceSplit>> pendingSplits = new HashMap<>();
    // Remove a reader's marker only after signalNoMoreSplits returns successfully.
    private final Set<Integer> pendingNoMoreSplits = new HashSet<>();
    private final TableStoreConfig tableStoreConfig;

    private boolean shouldEnumerate;
    // Defer completion until the first run so all readers can return splits during restore.
    private boolean started;

    public TableStoreSourceSplitEnumerator(
            Context<TableStoreSourceSplit> enumeratorContext, TableStoreConfig tableStoreConfig) {
        this(enumeratorContext, tableStoreConfig, null);
    }

    public TableStoreSourceSplitEnumerator(
            Context<TableStoreSourceSplit> enumeratorContext,
            TableStoreConfig tableStoreConfig,
            TableStoreSourceState sourceState) {
        this.enumeratorContext = enumeratorContext;
        this.tableStoreConfig = tableStoreConfig;
        this.shouldEnumerate = sourceState == null || sourceState.isShouldEnumerate();
        if (sourceState != null) {
            restorePendingSplits(sourceState);
        }
    }

    private void restorePendingSplits(TableStoreSourceState state) {
        // A checkpoint can refer to readers that no longer exist after rescaling.
        Set<Integer> completions = state.getPendingNoMoreSplits();
        for (Map.Entry<Integer, List<TableStoreSourceSplit>> entry :
                state.getPendingSplits().entrySet()) {
            for (TableStoreSourceSplit split : entry.getValue()) {
                int reader = addPendingSplit(split);
                if (completions.contains(entry.getKey())) {
                    pendingNoMoreSplits.add(reader);
                }
            }
        }
        // Delivery succeeded but the completion signal itself may have failed.
        for (int reader : completions) {
            if (!state.getPendingSplits().containsKey(reader)
                    && reader < enumeratorContext.currentParallelism()) {
                pendingNoMoreSplits.add(reader);
            }
        }
    }

    @Override
    public void open() {}

    @Override
    public void run() throws Exception {
        // Zeta holds the context lock while taking a snapshot and forwarding its barrier.
        synchronized (enumeratorContext) {
            if (shouldEnumerate) {
                String[] tables = tableStoreConfig.getTable().split(",");
                for (int i = 0; i < tables.length; i++) {
                    addPendingSplit(
                            new TableStoreSourceSplit(
                                    i, tables[i], tableStoreConfig.getPrimaryKeys().get(i)));
                }
                shouldEnumerate = false;
            }
            started = true;
            // A retry or restore can have pending splits even after discovery has completed.
            assignSplits(enumeratorContext.registeredReaders());
        }
    }

    private void assignSplits(Set<Integer> readers) {
        // Merge early returns with discovery before handing off a reader's first batch.
        if (shouldEnumerate) {
            return;
        }
        for (int reader : readers) {
            Map<Integer, TableStoreSourceSplit> splits = pendingSplits.get(reader);
            if (splits == null) {
                continue;
            }
            // Some engines deliver a list one split at a time. Only retire successful calls.
            Iterator<TableStoreSourceSplit> pending = splits.values().iterator();
            while (pending.hasNext()) {
                TableStoreSourceSplit split = pending.next();
                log.info(
                        "Assign split {} for table {} to reader {}",
                        split.getSplitId(),
                        split.getTableName(),
                        reader);
                enumeratorContext.assignSplit(reader, split);
                pending.remove();
            }
            pendingSplits.remove(reader);
        }
        // Other readers can still return work for this reader before the first run after restore.
        if (started) {
            for (int reader : readers) {
                if (pendingNoMoreSplits.contains(reader)) {
                    enumeratorContext.signalNoMoreSplits(reader);
                    pendingNoMoreSplits.remove(reader);
                }
            }
        }
    }

    private int addPendingSplit(TableStoreSourceSplit split) {
        int reader = split.getSplitId() % enumeratorContext.currentParallelism();
        pendingSplits
                .computeIfAbsent(reader, k -> new LinkedHashMap<>())
                .putIfAbsent(split.getSplitId(), split);
        return reader;
    }

    @Override
    public void close() throws IOException {}

    @Override
    public void addSplitsBack(List<TableStoreSourceSplit> splits, int subtaskId) {
        log.debug("Reader {} returned {} Tablestore splits", subtaskId, splits.size());
        if (splits.isEmpty()) {
            return;
        }
        synchronized (enumeratorContext) {
            Set<Integer> owners = new LinkedHashSet<>();
            for (TableStoreSourceSplit split : splits) {
                owners.add(addPendingSplit(split));
            }
            pendingNoMoreSplits.addAll(owners);
            // Restored splits can arrive before the reader registers.
            owners.retainAll(enumeratorContext.registeredReaders());
            assignSplits(owners);
        }
    }

    @Override
    public int currentUnassignedSplitSize() {
        synchronized (enumeratorContext) {
            return pendingSplits.values().stream().mapToInt(Map::size).sum();
        }
    }

    @Override
    public void handleSplitRequest(int subtaskId) {}

    @Override
    public void registerReader(int subtaskId) {
        log.debug("Register reader {} to TablestoreSplitEnumerator.", subtaskId);
        synchronized (enumeratorContext) {
            assignSplits(Collections.singleton(subtaskId));
        }
    }

    @Override
    public TableStoreSourceState snapshotState(long checkpointId) throws Exception {
        synchronized (enumeratorContext) {
            Map<Integer, List<TableStoreSourceSplit>> snapshot = new HashMap<>();
            pendingSplits.forEach(
                    (reader, splits) -> snapshot.put(reader, new ArrayList<>(splits.values())));
            return new TableStoreSourceState(
                    shouldEnumerate, snapshot, new HashSet<>(pendingNoMoreSplits));
        }
    }

    @Override
    public void notifyCheckpointComplete(long checkpointId) throws Exception {}
}
