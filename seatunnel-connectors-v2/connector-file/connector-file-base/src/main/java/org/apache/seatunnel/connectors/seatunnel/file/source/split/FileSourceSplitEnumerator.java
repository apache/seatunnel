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

package org.apache.seatunnel.connectors.seatunnel.file.source.split;

import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.connectors.seatunnel.file.source.FileSourceDocumentRouting;
import org.apache.seatunnel.connectors.seatunnel.file.source.state.FileSourceState;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

public class FileSourceSplitEnumerator
        implements SourceSplitEnumerator<FileSourceSplit, FileSourceState> {

    private static final Logger LOGGER = LoggerFactory.getLogger(FileSourceSplitEnumerator.class);

    private final Context<FileSourceSplit> context;
    private final Set<FileSourceSplit> allSplit =
            new TreeSet<>(Comparator.comparing(FileSourceSplit::splitId));
    private Set<FileSourceSplit> assignedSplit;
    private final List<String> filePaths;
    private final boolean documentRoutingEnabled;
    private final Object lock = new Object();
    private final AtomicInteger assignCount = new AtomicInteger(0);
    // Guarded by lock.
    private boolean running;

    public FileSourceSplitEnumerator(
            SourceSplitEnumerator.Context<FileSourceSplit> context, List<String> filePaths) {
        this(context, filePaths, false);
    }

    public FileSourceSplitEnumerator(
            SourceSplitEnumerator.Context<FileSourceSplit> context,
            List<String> filePaths,
            boolean documentRoutingEnabled) {
        this.context = context;
        this.filePaths = filePaths;
        this.documentRoutingEnabled = documentRoutingEnabled;
        this.assignedSplit = new HashSet<>();
    }

    public FileSourceSplitEnumerator(
            SourceSplitEnumerator.Context<FileSourceSplit> context,
            List<String> filePaths,
            FileSourceState sourceState) {
        this(context, filePaths, sourceState, false);
    }

    public FileSourceSplitEnumerator(
            SourceSplitEnumerator.Context<FileSourceSplit> context,
            List<String> filePaths,
            FileSourceState sourceState,
            boolean documentRoutingEnabled) {
        this(context, filePaths, documentRoutingEnabled);
        this.assignedSplit = new HashSet<>(sourceState.getAssignedSplit());
    }

    @Override
    public void open() {
        this.allSplit.addAll(discoverySplits());
    }

    @Override
    public void run() {
        synchronized (lock) {
            running = true;
            for (int i = 0; i < context.currentParallelism(); i++) {
                LOGGER.info("Assigned splits to reader [{}]", i);
                assignSplit(i);
            }
        }
    }

    private Set<FileSourceSplit> discoverySplits() {
        Set<FileSourceSplit> fileSourceSplits = new HashSet<>();
        filePaths.forEach(k -> fileSourceSplits.add(new FileSourceSplit(k)));
        return fileSourceSplits;
    }

    @Override
    public void close() throws IOException {
        // do nothing
    }

    @Override
    public void addSplitsBack(List<FileSourceSplit> splits, int subtaskId) {
        if (splits.isEmpty()) {
            return;
        }
        synchronized (lock) {
            allSplit.addAll(splits);
            // A returned split is pending again; the checkpoint only recorded that it had
            // been handed out once.
            assignedSplit.removeAll(splits);
            // Readers restore their pending splits before registering; run() starts after
            // registration, so only a running enumerator dispatches a late return.
            if (running) {
                assignPendingSplitsToRegisteredReaders();
            }
        }
    }

    // Caller must hold lock while reading registered readers and updating split assignments.
    private void assignPendingSplitsToRegisteredReaders() {
        for (int reader : context.registeredReaders()) {
            assignSplit(reader);
        }
    }

    private void assignSplit(int taskId) {
        ArrayList<FileSourceSplit> currentTaskSplits = new ArrayList<>();
        if (!documentRoutingEnabled && context.currentParallelism() == 1) {
            // if parallelism == 1, we should assign all the splits to reader
            currentTaskSplits.addAll(allSplit);
        } else {
            // if parallelism > 1, according to polling strategy or document routing to determine
            // whether to allocate the current task
            assignCount.set(0);
            for (FileSourceSplit fileSourceSplit : allSplit) {
                int splitOwner =
                        getSplitOwner(
                                fileSourceSplit,
                                assignCount.getAndIncrement(),
                                context.currentParallelism());
                if (splitOwner == taskId) {
                    currentTaskSplits.add(fileSourceSplit);
                }
            }
        }
        // Keep the full candidate order for round-robin ownership, then leave out the
        // splits a checkpoint already recorded as handed out: a restored enumerator must not
        // deliver finished files a second time.
        currentTaskSplits.removeIf(assignedSplit::contains);
        context.assignSplit(taskId, currentTaskSplits);
        // save the state of assigned splits
        assignedSplit.addAll(currentTaskSplits);

        LOGGER.info(
                "SubTask {} is assigned to [{}]",
                taskId,
                currentTaskSplits.stream()
                        .map(FileSourceSplit::splitId)
                        .collect(Collectors.joining(",")));
        context.signalNoMoreSplits(taskId);
    }

    private int getSplitOwner(FileSourceSplit split, int assignCount, int numReaders) {
        if (documentRoutingEnabled) {
            return getDocumentRouteOwner(split, numReaders);
        }
        return getRoundRobinSplitOwner(assignCount, numReaders);
    }

    private static int getRoundRobinSplitOwner(int assignCount, int numReaders) {
        return assignCount % numReaders;
    }

    private static int getDocumentRouteOwner(FileSourceSplit split, int numReaders) {
        if (split.getStart() != 0L || split.getLength() >= 0L) {
            throw new IllegalStateException(
                    "Document routing requires whole-file splits, but got split "
                            + split.splitId());
        }
        String documentId = FileSourceDocumentRouting.buildDocumentId(split.getFilePath());
        return FileSourceDocumentRouting.routeBucket(documentId, numReaders);
    }

    @Override
    public int currentUnassignedSplitSize() {
        synchronized (lock) {
            return (int) allSplit.stream().filter(split -> !assignedSplit.contains(split)).count();
        }
    }

    @Override
    public void registerReader(int subtaskId) {
        synchronized (lock) {
            if (running) {
                assignPendingSplitsToRegisteredReaders();
            }
        }
    }

    @Override
    public FileSourceState snapshotState(long checkpointId) {
        synchronized (lock) {
            return new FileSourceState(new HashSet<>(assignedSplit));
        }
    }

    @Override
    public void notifyCheckpointComplete(long checkpointId) {}

    @Override
    public void handleSplitRequest(int subtaskId) {}
}
