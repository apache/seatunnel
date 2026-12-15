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
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

@Slf4j
public class TableStoreSourceSplitEnumerator
        implements SourceSplitEnumerator<TableStoreSourceSplit, TableStoreSourceState> {

    private final SourceSplitEnumerator.Context<TableStoreSourceSplit> enumeratorContext;
    private final Map<Integer, List<TableStoreSourceSplit>> pendingSplits;
    private final TableStoreConfig tableStoreConfig;

    private final Object stateLock = new Object();
    private volatile boolean shouldEnumerate;

    /**
     * @param enumeratorContext
     * @param tableStoreConfig
     */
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
        this.pendingSplits = new HashMap<>();
        this.shouldEnumerate = sourceState == null;
        if (sourceState != null) {
            this.shouldEnumerate = sourceState.isShouldEnumerate();
            // A checkpoint may refer to readers removed by a decrease in parallelism.
            // Remap those splits to a current reader instead of leaving them pending
            // for a reader that will never register, and copy the lists so that later
            // assignments do not mutate the restored state.
            int parallelism = enumeratorContext.currentParallelism();
            sourceState
                    .getPendingSplits()
                    .forEach(
                            (reader, splits) -> {
                                int ownerReader = reader % parallelism;
                                pendingSplits
                                        .computeIfAbsent(ownerReader, k -> new ArrayList<>())
                                        .addAll(splits);
                            });
        }
    }

    @Override
    public void open() {}

    @Override
    public void run() throws Exception {
        Set<Integer> readers = enumeratorContext.registeredReaders();
        synchronized (stateLock) {
            if (shouldEnumerate) {
                addPendingSplit(getTableStoreDBSourceSplit());
                shouldEnumerate = false;
            }
        }
        // Also assign splits left pending by a restored state or by an earlier
        // failed assignment, so that a later run() can retry them.
        assignSplit(readers);
    }

    private void assignSplit(Set<Integer> readers) {
        RuntimeException assignmentFailure = null;
        for (int reader : readers) {
            List<TableStoreSourceSplit> assignmentForReader;
            synchronized (stateLock) {
                assignmentForReader = pendingSplits.remove(reader);
            }
            if (assignmentForReader != null && !assignmentForReader.isEmpty()) {
                log.info("Assign splits {} to reader {}", assignmentForReader, reader);
                try {
                    enumeratorContext.assignSplit(reader, assignmentForReader);
                } catch (RuntimeException e) {
                    log.error(
                            "Failed to assign splits {} to reader {}",
                            assignmentForReader,
                            reader,
                            e);
                    // Keep the splits pending and report the failure to the engine
                    // instead of swallowing it: the reader must not be told that
                    // there are no more splits while these are still unassigned.
                    synchronized (stateLock) {
                        pendingSplits
                                .computeIfAbsent(reader, k -> new ArrayList<>())
                                .addAll(0, assignmentForReader);
                    }
                    if (assignmentFailure == null) {
                        assignmentFailure = e;
                    }
                }
            }
        }
        if (assignmentFailure != null) {
            throw assignmentFailure;
        }
    }

    private Set<TableStoreSourceSplit> getTableStoreDBSourceSplit() {

        Set<TableStoreSourceSplit> allSplit = new HashSet<>();
        String tables = tableStoreConfig.getTable();
        String[] tableArr = tables.split(",");
        for (int i = 0; i < tableArr.length; i++) {
            allSplit.add(
                    new TableStoreSourceSplit(
                            i, tableArr[i], tableStoreConfig.getPrimaryKeys().get(i)));
        }
        return allSplit;
    }

    private void addPendingSplit(Collection<TableStoreSourceSplit> splits) {
        int readerCount = enumeratorContext.currentParallelism();
        for (TableStoreSourceSplit split : splits) {
            int ownerReader = split.getSplitId() % readerCount;
            pendingSplits.computeIfAbsent(ownerReader, k -> new ArrayList<>()).add(split);
        }
    }

    @Override
    public void close() throws IOException {
        // TODO Auto-generated method stub
        throw new UnsupportedOperationException("Unimplemented method 'close'");
    }

    @Override
    public void addSplitsBack(List<TableStoreSourceSplit> splits, int subtaskId) {
        log.debug("Add back splits {} to tablestore.", splits);
        if (!splits.isEmpty()) {
            synchronized (stateLock) {
                addPendingSplit(splits);
            }
            // During checkpoint recovery, splits may be returned before their reader
            // registers. Keep them pending until registerReader instead of assigning
            // to a reader that is not there yet.
            if (!enumeratorContext.registeredReaders().contains(subtaskId)) {
                log.debug("Deferring split assignment until reader {} registers.", subtaskId);
                return;
            }
            // If the assignment fails, assignSplit keeps the splits pending and
            // throws, so the reader is not signaled that there are no more splits.
            assignSplit(Collections.singleton(subtaskId));
            enumeratorContext.signalNoMoreSplits(subtaskId);
        }
    }

    @Override
    public int currentUnassignedSplitSize() {
        synchronized (stateLock) {
            return pendingSplits.values().stream().mapToInt(List::size).sum();
        }
    }

    @Override
    public void handleSplitRequest(int subtaskId) {}

    @Override
    public void registerReader(int subtaskId) {
        log.debug("Register reader {} to TablestoreSplitEnumerator.", subtaskId);
        assignSplit(Collections.singleton(subtaskId));
    }

    @Override
    public TableStoreSourceState snapshotState(long checkpointId) throws Exception {
        synchronized (stateLock) {
            Map<Integer, List<TableStoreSourceSplit>> pendingSplitsCopy = new HashMap<>();
            pendingSplits.forEach(
                    (reader, splits) -> pendingSplitsCopy.put(reader, new ArrayList<>(splits)));
            return new TableStoreSourceState(shouldEnumerate, pendingSplitsCopy);
        }
    }

    @Override
    public void notifyCheckpointComplete(long checkpointId) throws Exception {}
}
