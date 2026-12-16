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

package org.apache.seatunnel.connectors.seatunnel.paimon.source.enumerator;

import org.apache.seatunnel.shade.com.google.common.collect.Lists;
import org.apache.seatunnel.shade.com.google.common.util.concurrent.ThreadFactoryBuilder;

import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.common.constants.JobMode;
import org.apache.seatunnel.common.utils.HashUtils;
import org.apache.seatunnel.common.utils.SeaTunnelException;
import org.apache.seatunnel.connectors.seatunnel.paimon.source.PaimonSourceSplit;
import org.apache.seatunnel.connectors.seatunnel.paimon.source.PaimonSourceSplitGenerator;
import org.apache.seatunnel.connectors.seatunnel.paimon.source.PaimonSourceState;

import org.apache.paimon.table.source.EndOfScanException;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.StreamTableScan;
import org.apache.paimon.table.source.TableScan;

import lombok.Getter;
import lombok.extern.slf4j.Slf4j;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.Collection;
import java.util.Deque;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

@Slf4j
public abstract class AbstractSplitEnumerator
        implements SourceSplitEnumerator<PaimonSourceSplit, PaimonSourceState> {

    /** Source split enumerator context */
    protected final Context<PaimonSourceSplit> context;

    protected final Set<Integer> readersAwaitingSplit;

    protected final PaimonSourceSplitGenerator splitGenerator;

    /** The splits that have not assigned */
    protected Deque<PaimonSourceSplit> pendingSplits;

    protected final Object stateLock = new Object();
    private final Map<String, TableScan> tableScans = new HashMap<>();

    private final int splitMaxNum;

    @Nullable protected Long nextSnapshotId;

    protected final Map<String, Long> nextSnapshotIds;

    private ExecutorService executorService;

    /**
     * Guarded by {@link #stateLock}. The discovery thread stores the first failure and skips
     * further scans. The next engine callback clears and rethrows it before scanning or assigning
     * splits. Checkpoints only need the pending splits and scan positions to resume delivery.
     */
    @Nullable private RuntimeException discoveryFailure;

    public AbstractSplitEnumerator(
            Context<PaimonSourceSplit> context,
            Deque<PaimonSourceSplit> pendingSplits,
            @Nullable Long nextSnapshotId,
            Map<String, ReadBuilder> readBuilders,
            int splitMaxPerTask,
            JobMode jobMode) {
        this(
                context,
                pendingSplits,
                nextSnapshotId,
                new HashMap<>(),
                readBuilders,
                splitMaxPerTask,
                jobMode);
    }

    public AbstractSplitEnumerator(
            Context<PaimonSourceSplit> context,
            Deque<PaimonSourceSplit> pendingSplits,
            @Nullable Long nextSnapshotId,
            Map<String, Long> nextSnapshotIds,
            Map<String, ReadBuilder> readBuilders,
            int splitMaxPerTask,
            JobMode jobMode) {
        this.context = context;
        this.pendingSplits = new LinkedList<>(pendingSplits);
        this.nextSnapshotId = nextSnapshotId;
        this.nextSnapshotIds = new LinkedHashMap<>(nextSnapshotIds);
        this.readersAwaitingSplit = new LinkedHashSet<>();
        this.splitGenerator = new PaimonSourceSplitGenerator();
        this.splitMaxNum = context.currentParallelism() * splitMaxPerTask;
        this.executorService =
                Executors.newCachedThreadPool(
                        new ThreadFactoryBuilder()
                                .setNameFormat("Seatunnel-PaimonSourceSplitEnumerator-%d")
                                .build());

        readBuilders.forEach(
                (tableId, readBuilder) -> {
                    TableScan scan =
                            JobMode.BATCH.equals(jobMode)
                                    ? readBuilder.newScan()
                                    : readBuilder.newStreamScan();
                    tableScans.put(tableId, scan);
                    Long tableSnapshotId =
                            this.nextSnapshotIds.isEmpty()
                                    ? nextSnapshotId
                                    : this.nextSnapshotIds.get(tableId);
                    if (scan instanceof StreamTableScan && tableSnapshotId != null) {
                        ((StreamTableScan) scan).restore(tableSnapshotId);
                    }
                });
    }

    @Override
    public void open() {}

    @Override
    public void run() throws Exception {
        synchronized (stateLock) {
            checkDiscoveryFailure();
            loadNewSplits();
        }
    }

    @Override
    public void close() throws IOException {
        if (Objects.nonNull(executorService) && !executorService.isShutdown()) {
            executorService.shutdown();
        }
    }

    @Override
    public void addSplitsBack(List<PaimonSourceSplit> splits, int subtaskId) {
        log.debug("Paimon Source Enumerator adds splits back: {}", splits);
        synchronized (stateLock) {
            this.pendingSplits.addAll(splits);
            if (context.registeredReaders().contains(subtaskId)) {
                assignSplitsLocked();
            }
        }
    }

    @Override
    public int currentUnassignedSplitSize() {
        synchronized (stateLock) {
            return pendingSplits.size();
        }
    }

    @Override
    public void registerReader(int subtaskId) {
        synchronized (stateLock) {
            readersAwaitingSplit.add(subtaskId);
        }
    }

    @Override
    public PaimonSourceState snapshotState(long checkpointId) throws Exception {
        synchronized (stateLock) {
            return new PaimonSourceState(pendingSplits, nextSnapshotIds);
        }
    }

    @Override
    public void notifyCheckpointComplete(long checkpointId) throws Exception {}

    private void addSplits(Collection<PaimonSourceSplit> newSplits) {
        this.pendingSplits.addAll(newSplits);
    }

    protected void assignSplits() {
        synchronized (stateLock) {
            assignSplitsLocked();
        }
    }

    private void assignSplitsLocked() {
        checkDiscoveryFailure();
        Iterator<Integer> pendingReaderIterator = readersAwaitingSplit.iterator();
        while (pendingReaderIterator.hasNext()) {
            Integer pendingReader = pendingReaderIterator.next();
            if (!context.registeredReaders().contains(pendingReader)) {
                pendingReaderIterator.remove();
                continue;
            }
            LinkedList<PaimonSourceSplit> assignedTaskSplits = new LinkedList<>();
            for (PaimonSourceSplit fileSourceSplit : pendingSplits) {
                final int splitOwner =
                        getSplitOwner(fileSourceSplit.splitId(), context.currentParallelism());
                if (splitOwner == pendingReader) {
                    assignedTaskSplits.add(fileSourceSplit);
                }
            }

            if (!assignedTaskSplits.isEmpty()) {
                log.info("Assign splits {} to reader {}", assignedTaskSplits, pendingReader);
                context.assignSplit(pendingReader, assignedTaskSplits);
                assignedTaskSplits.forEach(pendingSplits::remove);
            }
        }
    }

    protected void loadNewSplits() {
        executorService.execute(this::discoverSplitsAsync);
    }

    /** Defer background failures to the engine before it can resume split delivery. */
    private void discoverSplitsAsync() {
        synchronized (stateLock) {
            if (discoveryFailure != null) {
                return;
            }
            try {
                scanAndAssignSplits();
            } catch (Exception failure) {
                // Zeta can also throw a checked exception while serializing a split.
                discoveryFailure =
                        failure instanceof RuntimeException
                                ? (RuntimeException) failure
                                : new SeaTunnelException(failure);
                log.error(
                        "Failed to discover or assign Paimon splits. The next split request "
                                + "will report the failure.",
                        failure);
            }
        }
    }

    /** Report an async failure to the engine before retrying delivery. Called under stateLock. */
    private void checkDiscoveryFailure() {
        if (discoveryFailure != null) {
            RuntimeException failure = discoveryFailure;
            discoveryFailure = null;
            throw failure;
        }
    }

    /** Scan and assign under {@link #stateLock}, handling end of scan separately from failures. */
    private void scanAndAssignSplits() {
        List<PlanWithNextSnapshotId> plans;
        try {
            plans = scanNextSnapshot();
        } catch (RuntimeException e) {
            processDiscoveredSplits(null, e);
            return;
        }
        processDiscoveredSplits(plans, null);
    }

    /** Hash algorithm for assigning splits to readers */
    protected static int getSplitOwner(String tp, int numReaders) {
        return HashUtils.bucketIndex(tp.hashCode(), numReaders);
    }

    // ------------------------------------------------------------------------

    protected List<PlanWithNextSnapshotId> scanNextSnapshot() {

        synchronized (stateLock) {
            List<PlanWithNextSnapshotId> snapshotIds = Lists.newArrayList();
            if (pendingSplits.size() >= splitMaxNum) {
                return snapshotIds;
            }
            tableScans.forEach(
                    (tableId, tableScan) -> {
                        TableScan.Plan plan = tableScan.plan();
                        Long nextSnapshotId = null;
                        if (tableScan instanceof StreamTableScan) {
                            nextSnapshotId = ((StreamTableScan) tableScan).checkpoint();
                        }
                        snapshotIds.add(new PlanWithNextSnapshotId(tableId, plan, nextSnapshotId));
                    });
            return snapshotIds;
        }
    }

    protected void processDiscoveredSplits(
            List<PlanWithNextSnapshotId> planWithNextSnapshotIds, Throwable error) {
        if (error != null) {
            if (error instanceof EndOfScanException) {
                log.debug("Catching EndOfStreamException, the stream is finished.");
                assignSplits();
            } else {
                throw new SeaTunnelException(error);
            }
            return;
        }

        synchronized (stateLock) {
            enqueueDiscoveredSplits(planWithNextSnapshotIds);
            assignSplitsLocked();
        }
    }

    /** Queue the plan under {@link #stateLock} before attempting delivery to any reader. */
    protected void enqueueDiscoveredSplits(List<PlanWithNextSnapshotId> plans) {
        for (PlanWithNextSnapshotId tablePlan : plans) {
            nextSnapshotId = tablePlan.nextSnapshotId;
            nextSnapshotIds.put(tablePlan.tableId, tablePlan.nextSnapshotId);
            if (!tablePlan.plan.splits().isEmpty()) {
                addSplits(splitGenerator.createSplits(tablePlan.tableId, tablePlan.plan));
            }
        }
    }

    /** The result of scan. */
    @Getter
    protected static class PlanWithNextSnapshotId {

        private final TableScan.Plan plan;
        private final Long nextSnapshotId;
        private final String tableId;

        public PlanWithNextSnapshotId(String tableId, TableScan.Plan plan, Long nextSnapshotId) {
            this.tableId = tableId;
            this.plan = plan;
            this.nextSnapshotId = nextSnapshotId;
        }
    }
}
