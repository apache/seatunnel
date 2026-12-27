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

package org.apache.seatunnel.connectors.seatunnel.influxdb.source;

import org.apache.seatunnel.shade.org.apache.commons.lang3.tuple.Pair;

import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.common.exception.CommonErrorCodeDeprecated;
import org.apache.seatunnel.connectors.seatunnel.influxdb.config.InfluxDBSourceOptions;
import org.apache.seatunnel.connectors.seatunnel.influxdb.config.SourceConfig;
import org.apache.seatunnel.connectors.seatunnel.influxdb.exception.InfluxdbConnectorException;
import org.apache.seatunnel.connectors.seatunnel.influxdb.state.InfluxDBSourceState;

import lombok.extern.slf4j.Slf4j;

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
public class InfluxDBSourceSplitEnumerator
        implements SourceSplitEnumerator<InfluxDBSourceSplit, InfluxDBSourceState> {
    final SourceConfig config;
    private final List<InfluxDBSourceTable> tables;
    private final Context<InfluxDBSourceSplit> context;
    private final Map<Integer, List<InfluxDBSourceSplit>> pendingSplit;
    private final Object stateLock = new Object();
    private final AtomicInteger assignCount = new AtomicInteger(0);
    private volatile boolean shouldEnumerate;

    public InfluxDBSourceSplitEnumerator(
            SourceSplitEnumerator.Context<InfluxDBSourceSplit> context, SourceConfig config) {
        this(context, null, config);
    }

    public InfluxDBSourceSplitEnumerator(
            SourceSplitEnumerator.Context<InfluxDBSourceSplit> context,
            InfluxDBSourceState sourceState,
            SourceConfig config) {
        this(context, sourceState, config, Collections.emptyList());
    }

    InfluxDBSourceSplitEnumerator(
            SourceSplitEnumerator.Context<InfluxDBSourceSplit> context,
            InfluxDBSourceState sourceState,
            SourceConfig config,
            List<InfluxDBSourceTable> tables) {
        this.context = context;
        this.config = config;
        this.tables = tables;
        if (sourceState == null) {
            this.shouldEnumerate = true;
            this.pendingSplit = new HashMap<>();
        } else {
            this.shouldEnumerate = sourceState.isShouldEnumerate();
            this.pendingSplit = copyPendingSplits(sourceState.getPendingSplit());
            this.assignCount.set(sourceState.getAssignCount());
        }
    }

    @Override
    public void run() {
        Set<Integer> readers = context.registeredReaders();
        if (shouldEnumerate) {
            Set<InfluxDBSourceSplit> newSplits = getInfluxDBSplit();

            synchronized (stateLock) {
                addPendingSplit(newSplits);
                shouldEnumerate = false;
            }
        }

        synchronized (stateLock) {
            // Restored splits may still need delivery even when enumeration is complete.
            readers.forEach(this::assignSplit);
        }
        log.debug("Finished split assignment, signaling NoMoreSplitsEvent to readers {}", readers);
        readers.forEach(context::signalNoMoreSplits);
    }

    @Override
    public void addSplitsBack(List<InfluxDBSourceSplit> splits, int subtaskId) {
        log.debug("Add back splits {} to InfluxDBSourceSplitEnumerator.", splits);
        if (splits.isEmpty()) {
            return;
        }
        synchronized (stateLock) {
            addPendingSplit(splits, subtaskId);
            if (context.registeredReaders().contains(subtaskId)) {
                assignSplit(subtaskId);
            } else {
                log.warn(
                        "Reader {} is not registered. Pending splits {} are not assigned.",
                        subtaskId,
                        splits);
            }
        }
    }

    @Override
    public int currentUnassignedSplitSize() {
        synchronized (stateLock) {
            return pendingSplit.size();
        }
    }

    @Override
    public void registerReader(int subtaskId) {
        log.debug("Register reader {} to InfluxDBSourceSplitEnumerator.", subtaskId);
        synchronized (stateLock) {
            assignSplit(subtaskId);
        }
    }

    @Override
    public InfluxDBSourceState snapshotState(long checkpointId) {
        synchronized (stateLock) {
            return new InfluxDBSourceState(
                    shouldEnumerate, copyPendingSplits(pendingSplit), assignCount.get());
        }
    }

    private static Map<Integer, List<InfluxDBSourceSplit>> copyPendingSplits(
            Map<Integer, List<InfluxDBSourceSplit>> pending) {
        Map<Integer, List<InfluxDBSourceSplit>> copy = new HashMap<>();
        pending.forEach((reader, splits) -> copy.put(reader, new ArrayList<>(splits)));
        return copy;
    }

    private Set<InfluxDBSourceSplit> getInfluxDBSplit() {
        if (tables.isEmpty()) {
            return getInfluxDBSplit(config, null);
        }
        Set<InfluxDBSourceSplit> splits = new HashSet<>();
        for (InfluxDBSourceTable table : tables) {
            splits.addAll(getInfluxDBSplit(table.getSourceConfig(), table.getTableId()));
        }
        return splits;
    }

    private Set<InfluxDBSourceSplit> getInfluxDBSplit(SourceConfig config, String tableId) {
        String sql = config.getSql();
        Set<InfluxDBSourceSplit> influxDBSourceSplits = new HashSet<>();
        // no need numPartitions, use one partition
        if (config.getPartitionNum() == 0) {
            influxDBSourceSplits.add(
                    new InfluxDBSourceSplit(
                            tableId == null
                                    ? String.valueOf(SourceConfig.DEFAULT_PARTITIONS)
                                    : tableId + ":0",
                            sql,
                            tableId));
            return influxDBSourceSplits;
        }
        // calculate numRange base on (lowerBound upperBound partitionNum)
        List<Pair<Long, Long>> rangePairs =
                tableId == null
                        ? genSplitNumRange(
                                config.getLowerBound(),
                                config.getUpperBound(),
                                config.getPartitionNum())
                        : genTableSplitRanges(
                                config.getLowerBound(),
                                config.getUpperBound(),
                                config.getPartitionNum());

        String[] sqls =
                tableId == null
                        ? sql.split(InfluxDBSourceOptions.SQL_WHERE.key())
                        : sql.split("(?i)\\s+where\\s+", 2);
        if (sqls.length > 2) {
            throw new InfluxdbConnectorException(
                    CommonErrorCodeDeprecated.ILLEGAL_ARGUMENT,
                    "sql should not contain more than one where");
        }

        int i = 0;
        while (i < rangePairs.size()) {
            String query =
                    " where ("
                            + config.getSplitKey()
                            + " >= "
                            + rangePairs.get(i).getLeft()
                            + " and "
                            + config.getSplitKey()
                            + " < "
                            + rangePairs.get(i).getRight()
                            + ") ";
            i++;
            query = sqls[0] + query;
            if (sqls.length > 1) {
                query = query + " and ( " + sqls[1] + " ) ";
            }
            influxDBSourceSplits.add(
                    new InfluxDBSourceSplit(
                            tableId == null
                                    ? String.valueOf(i + System.nanoTime())
                                    : tableId + ":" + i,
                            query,
                            tableId));
        }
        return influxDBSourceSplits;
    }

    public static List<Pair<Long, Long>> genSplitNumRange(
            long lowerBound, long upperBound, int splitNum) {
        List<Pair<Long, Long>> rangeList = new ArrayList<>();
        int numPartitions = splitNum;
        int size = (int) (upperBound - lowerBound) / numPartitions + 1;
        int remainder = (int) ((upperBound + 1 - lowerBound) % numPartitions);
        if (upperBound - lowerBound < numPartitions) {
            numPartitions = (int) (upperBound - lowerBound);
        }
        long currentStart = lowerBound;
        int i = 0;
        while (i < numPartitions) {
            rangeList.add(Pair.of(currentStart, currentStart + size));
            i++;
            currentStart += size;
            if (i + 1 <= numPartitions) {
                currentStart = currentStart - remainder;
            }
        }
        return rangeList;
    }

    /**
     * Splits an inclusive integer range without overlap, including uneven and single-value ranges.
     */
    static List<Pair<Long, Long>> genTableSplitRanges(long lower, long upper, int partitions) {
        long count = upper - lower + 1;
        int splitCount = (int) Math.min(count, partitions);
        List<Pair<Long, Long>> ranges = new ArrayList<>(splitCount);
        long start = lower;
        for (int i = 0; i < splitCount; i++) {
            long end = start + count / splitCount + (i < count % splitCount ? 1 : 0);
            ranges.add(Pair.of(start, end));
            start = end;
        }
        return ranges;
    }

    private void addPendingSplit(Collection<InfluxDBSourceSplit> splits) {
        int readerCount = context.currentParallelism();

        List<InfluxDBSourceSplit> sortedSplits =
                splits.stream()
                        .sorted(Comparator.comparing(InfluxDBSourceSplit::splitId))
                        .collect(Collectors.toList());

        for (InfluxDBSourceSplit split : sortedSplits) {
            int ownerReader = getSplitOwner(assignCount.getAndIncrement(), readerCount);
            log.info("Assigning split {} to reader {}", split.splitId(), ownerReader);
            pendingSplit.computeIfAbsent(ownerReader, r -> new ArrayList<>()).add(split);
        }
    }

    private void addPendingSplit(Collection<InfluxDBSourceSplit> splits, int ownerReader) {
        // A lost acknowledgement can leave the same split in both checkpoints.
        List<InfluxDBSourceSplit> pending =
                pendingSplit.computeIfAbsent(ownerReader, r -> new ArrayList<>());
        Set<String> pendingIds =
                pending.stream().map(InfluxDBSourceSplit::splitId).collect(Collectors.toSet());
        for (InfluxDBSourceSplit split : splits) {
            if (pendingIds.add(split.splitId())) {
                pending.add(split);
            }
        }
    }

    /** Called under stateLock so checkpoints observe only completed handoffs. */
    private void assignSplit(int reader) {
        List<InfluxDBSourceSplit> splits = pendingSplit.get(reader);
        if (splits == null || splits.isEmpty()) {
            return;
        }
        log.info("Assigning {} splits to reader {}", splits.size(), reader);
        try {
            context.assignSplit(reader, splits);
        } catch (Exception e) {
            List<String> splitIds =
                    splits.stream().map(InfluxDBSourceSplit::splitId).collect(Collectors.toList());
            String message =
                    "Failed to assign InfluxDB splits " + splitIds + " to reader " + reader;
            // Keep the original exception visible to the engine with the assignment details.
            e.addSuppressed(new IllegalStateException(message));
            log.error(message, e);
            throw e;
        }
        pendingSplit.remove(reader);
    }

    private static int getSplitOwner(int currentAssignCount, int numReaders) {
        return currentAssignCount % numReaders;
    }

    @Override
    public void open() {
        // nothing to do
    }

    @Override
    public void close() {}

    @Override
    public void notifyCheckpointComplete(long checkpointId) {
        // nothing to do

    }

    @Override
    public void handleSplitRequest(int subtaskId) {
        throw new InfluxdbConnectorException(
                CommonErrorCodeDeprecated.UNSUPPORTED_OPERATION,
                String.format("Unsupported handleSplitRequest: %d", subtaskId));
    }
}
