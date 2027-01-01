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

package org.apache.seatunnel.connectors.seatunnel.hudi.source;

import org.apache.seatunnel.api.source.SourceSplitEnumerator;

import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;

/** Plans the snapshot once and assigns every base file to a reader. */
@Slf4j
public class HudiSourceSplitEnumerator
        implements SourceSplitEnumerator<HudiSourceSplit, HudiSourceState> {

    private final Context<HudiSourceSplit> context;
    private final Callable<List<HudiSourceSplit>> planner;
    private final String instant;
    private final String schemaFingerprint;
    private final Object stateLock = new Object();

    // Guarded by stateLock.
    private final List<HudiSourceSplit> pendingSplits = new ArrayList<>();
    private boolean planned;
    private boolean running;

    /**
     * @param planner lists the files of the commit in the state, unless they were planned already
     * @param state the initial state of the snapshot or a state to restore
     */
    public HudiSourceSplitEnumerator(
            Context<HudiSourceSplit> context,
            Callable<List<HudiSourceSplit>> planner,
            HudiSourceState state) {
        this.context = context;
        this.planner = planner;
        this.instant = state.getInstant();
        this.schemaFingerprint = state.getSchemaFingerprint();
        this.pendingSplits.addAll(state.getPendingSplits());
        this.planned = state.isPlanned();
    }

    @Override
    public void open() {}

    @Override
    public void run() throws Exception {
        synchronized (stateLock) {
            if (!planned) {
                pendingSplits.addAll(planner.call());
                planned = true;
                log.info("Planned {} Hudi base files", pendingSplits.size());
            }
            running = true;
            assignPendingSplits();
        }
        context.registeredReaders().forEach(context::signalNoMoreSplits);
    }

    private void assignPendingSplits() {
        Map<Integer, List<HudiSourceSplit>> assignments = new HashMap<>();
        for (Iterator<HudiSourceSplit> splits = pendingSplits.iterator(); splits.hasNext(); ) {
            HudiSourceSplit split = splits.next();
            int reader = split.getIndex() % context.currentParallelism();
            if (context.registeredReaders().contains(reader)) {
                assignments.computeIfAbsent(reader, key -> new ArrayList<>()).add(split);
                splits.remove();
            }
        }
        assignments.forEach(context::assignSplit);
    }

    @Override
    public void addSplitsBack(List<HudiSourceSplit> splits, int subtaskId) {
        synchronized (stateLock) {
            pendingSplits.addAll(splits);
            if (running) {
                assignPendingSplits();
            }
        }
    }

    @Override
    public void registerReader(int subtaskId) {
        synchronized (stateLock) {
            // Before run() the other readers may still be missing. Afterwards a reader only
            // registers again to take over the splits of its failed attempt.
            if (running) {
                assignPendingSplits();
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
    public void handleSplitRequest(int subtaskId) {}

    @Override
    public HudiSourceState snapshotState(long checkpointId) {
        synchronized (stateLock) {
            return new HudiSourceState(
                    instant, schemaFingerprint, new ArrayList<>(pendingSplits), planned);
        }
    }

    @Override
    public void notifyCheckpointComplete(long checkpointId) {}

    @Override
    public void close() {}
}
