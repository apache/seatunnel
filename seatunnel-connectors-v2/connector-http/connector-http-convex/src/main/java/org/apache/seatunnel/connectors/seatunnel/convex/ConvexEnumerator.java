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
package org.apache.seatunnel.connectors.seatunnel.convex;

import org.apache.seatunnel.api.source.SourceSplitEnumerator;

import java.io.Serializable;
import java.util.List;

/**
 * Assigns the sole Convex scan to its single source reader.
 *
 * <p>After assignment, only the reader advances the pending resource plan.
 */
final class ConvexEnumerator
        implements SourceSplitEnumerator<ConvexSplit, ConvexEnumerator.Snapshot> {
    private final Context<ConvexSplit> context;
    private final String scope;
    // Kept until ownership is successfully transferred to the registered worker.
    private ConvexSplit pending;
    private boolean running;
    // Final assignment is independent of whether the assigned split was restored or new.
    private boolean finalAssignmentSent;

    ConvexEnumerator(Context<ConvexSplit> context, ConvexSourceOptions config, Snapshot saved) {
        this.context = context;
        scope = config.scope;
        if (context.currentParallelism() != 1) {
            throw ConvexConnection.invalid("parallelism", "Convex requires source parallelism 1");
        }
        if (saved != null && !scope.equals(saved.scope)) {
            throw ConvexConnection.invalid("checkpoint", "read scope changed");
        }
        pending = saved == null ? ConvexSplit.first(config) : saved.pending;
    }

    /**
     * Opens the enumerator without consulting Convex.
     *
     * <p>Network requests belong exclusively to the worker after ownership is assigned.
     */
    @Override
    public void open() {}

    /**
     * Enables assignment after the coordinator is running.
     *
     * <p>The reader may register before or after this hook.
     */
    @Override
    public synchronized void run() {
        running = true;
        offer();
    }

    /**
     * Stops future split assignment in this coordinator.
     *
     * <p>Reader cancellation is handled separately by the source lifecycle.
     */
    @Override
    public synchronized void close() {
        running = false;
    }

    @Override
    public synchronized void handleSplitRequest(int subtaskId) {
        offer();
    }

    @Override
    public synchronized void registerReader(int subtaskId) {
        offer();
    }

    @Override
    public synchronized int currentUnassignedSplitSize() {
        return pending == null ? 0 : 1;
    }

    /**
     * Returns one previously assigned traversal to coordinator ownership.
     *
     * <p>Its saved progress takes precedence over creation of a fresh traversal.
     */
    @Override
    public synchronized void addSplitsBack(List<ConvexSplit> splits, int subtaskId) {
        if (splits.isEmpty()) {
            return;
        }
        if (splits.size() != 1 || pending != null || !scope.equals(splits.get(0).scope)) {
            throw ConvexConnection.invalid("checkpoint", "could not return the Convex split");
        }
        pending = splits.get(0);
        offer();
    }

    /**
     * Saves only pre-assignment coordinator state once the worker owns the split.
     *
     * <p>The ownership marker avoids reconstructing a scan after an assigned or completed job.
     */
    @Override
    public synchronized Snapshot snapshotState(long checkpointId) {
        return new Snapshot(scope, pending);
    }

    /**
     * Acknowledges checkpoint completion without changing split ownership.
     *
     * <p>A successful assignment stays with the reader until the engine returns its split.
     */
    @Override
    public void notifyCheckpointComplete(long checkpointId) {}

    private void offer() {
        if (!running || !context.registeredReaders().contains(0)) {
            return;
        }
        if (pending != null) {
            context.assignSplit(0, pending);
            pending = null;
        }
        if (!finalAssignmentSent) {
            // A restored coordinator with no split has no new provider work to assign.
            context.signalNoMoreSplits(0);
            finalAssignmentSent = true;
        }
    }

    /**
     * Serialized coordinator state with the optional unassigned split.
     *
     * <p>The scope fingerprint guards against switching Convex identity or table selection on
     * restore.
     */
    static final class Snapshot implements Serializable {
        private static final long serialVersionUID = 1L;
        private final String scope;
        private final ConvexSplit pending;

        private Snapshot(String scope, ConvexSplit pending) {
            this.scope = scope;
            this.pending = pending;
        }
    }
}
