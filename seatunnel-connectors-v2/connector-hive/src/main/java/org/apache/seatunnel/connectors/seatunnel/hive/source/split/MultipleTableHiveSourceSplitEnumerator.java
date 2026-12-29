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

package org.apache.seatunnel.connectors.seatunnel.hive.source.split;

import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.connectors.seatunnel.file.config.FileFormat;
import org.apache.seatunnel.connectors.seatunnel.file.source.split.DefaultFileSplitStrategy;
import org.apache.seatunnel.connectors.seatunnel.file.source.split.FileSourceSplit;
import org.apache.seatunnel.connectors.seatunnel.file.source.split.FileSplitStrategy;
import org.apache.seatunnel.connectors.seatunnel.file.source.split.FileSplitStrategyFactory;
import org.apache.seatunnel.connectors.seatunnel.file.source.state.FileSourceState;
import org.apache.seatunnel.connectors.seatunnel.hive.source.config.HiveSourceConfig;
import org.apache.seatunnel.connectors.seatunnel.hive.source.config.MultipleTableHiveSourceConfig;

import org.apache.commons.collections4.CollectionUtils;

import lombok.extern.slf4j.Slf4j;

import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

@Slf4j
public class MultipleTableHiveSourceSplitEnumerator
        implements SourceSplitEnumerator<FileSourceSplit, FileSourceState> {

    private final SourceSplitEnumerator.Context<FileSourceSplit> context;
    private final Set<FileSourceSplit> allSplit;
    private final Set<FileSourceSplit> assignedSplit;
    private final Map<String, HiveSourceConfig> tableConfigs;
    private final AtomicInteger assignCount = new AtomicInteger(0);
    private final Object lock = new Object();

    public MultipleTableHiveSourceSplitEnumerator(
            SourceSplitEnumerator.Context<FileSourceSplit> context,
            MultipleTableHiveSourceConfig multipleTableLocalFileSourceConfig) {
        this.context = context;
        this.tableConfigs =
                multipleTableLocalFileSourceConfig.getHiveSourceConfigs().stream()
                        .collect(
                                Collectors.toMap(
                                        localFileSourceConfig ->
                                                localFileSourceConfig
                                                        .getCatalogTable()
                                                        .getTableId()
                                                        .toTablePath()
                                                        .toString(),
                                        config -> config));
        this.assignedSplit = new HashSet<>();
        this.allSplit = new TreeSet<>(Comparator.comparing(FileSourceSplit::splitId));
    }

    public MultipleTableHiveSourceSplitEnumerator(
            SourceSplitEnumerator.Context<FileSourceSplit> context,
            MultipleTableHiveSourceConfig multipleTableLocalFileSourceConfig,
            FileSourceState localFileSourceState) {
        this(context, multipleTableLocalFileSourceConfig);
        this.assignedSplit.addAll(localFileSourceState.getAssignedSplit());
    }

    @Override
    public void open() {
        for (Map.Entry<String, HiveSourceConfig> entry : tableConfigs.entrySet()) {
            HiveSourceConfig config = entry.getValue();
            FileSplitStrategy strategy =
                    config.getFileFormat() == FileFormat.PARQUET
                            ? FileSplitStrategyFactory.initFileSplitStrategy(
                                    config.getFileSplitConfig(), config.getHadoopConf())
                            : new DefaultFileSplitStrategy();
            // Own the footer reader only during enumeration, including after a split failure.
            try (Closeable ignored =
                    strategy instanceof Closeable ? (Closeable) strategy : () -> {}) {
                for (String filePath : config.getFilePaths()) {
                    allSplit.addAll(strategy.split(entry.getKey(), filePath));
                }
            } catch (IOException e) {
                throw new UncheckedIOException(
                        "Failed to close Hive file split strategy for " + entry.getKey(), e);
            }
        }
    }

    @Override
    public void addSplitsBack(List<FileSourceSplit> splits, int subtaskId) {
        if (CollectionUtils.isEmpty(splits)) {
            return;
        }
        allSplit.addAll(splits);
        assignedSplit.removeAll(splits);
        assignSplit(subtaskId);
    }

    @Override
    public int currentUnassignedSplitSize() {
        return allSplit.size() - assignedSplit.size();
    }

    @Override
    public void handleSplitRequest(int subtaskId) {}

    @Override
    public void registerReader(int subtaskId) {}

    @Override
    public FileSourceState snapshotState(long checkpointId) {
        synchronized (lock) {
            return new FileSourceState(new HashSet<>(assignedSplit));
        }
    }

    @Override
    public void notifyCheckpointComplete(long checkpointId) {
        // do nothing.
    }

    private void assignSplit(int taskId) {
        List<FileSourceSplit> currentTaskSplits = new ArrayList<>();
        if (context.currentParallelism() == 1) {
            // if parallelism == 1, we should assign all the splits to reader
            allSplit.stream()
                    .filter(split -> !assignedSplit.contains(split))
                    .forEach(currentTaskSplits::add);
        } else {
            // if parallelism > 1, according to polling strategy to determine whether to
            // allocate the current task
            assignCount.set(0);
            for (FileSourceSplit fileSourceSplit : allSplit) {
                int splitOwner =
                        getSplitOwner(assignCount.getAndIncrement(), context.currentParallelism());
                if (splitOwner == taskId && !assignedSplit.contains(fileSourceSplit)) {
                    currentTaskSplits.add(fileSourceSplit);
                }
            }
        }
        // assign splits
        context.assignSplit(taskId, currentTaskSplits);
        // save the state of assigned splits
        assignedSplit.addAll(currentTaskSplits);

        log.info(
                "SubTask {} is assigned to [{}], size {}",
                taskId,
                currentTaskSplits.stream()
                        .map(FileSourceSplit::splitId)
                        .collect(Collectors.joining(",")),
                currentTaskSplits.size());
        context.signalNoMoreSplits(taskId);
    }

    private static int getSplitOwner(int assignCount, int numReaders) {
        return assignCount % numReaders;
    }

    @Override
    public void run() throws Exception {
        for (int i = 0; i < context.currentParallelism(); i++) {
            log.info("Assigned splits to reader [{}]", i);
            synchronized (lock) {
                assignSplit(i);
            }
        }
    }

    @Override
    public void close() throws IOException {
        // do nothing
    }
}
