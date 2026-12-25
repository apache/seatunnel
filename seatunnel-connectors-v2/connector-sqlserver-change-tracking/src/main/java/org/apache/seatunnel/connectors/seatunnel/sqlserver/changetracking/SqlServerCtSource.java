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

package org.apache.seatunnel.connectors.seatunnel.sqlserver.changetracking;

import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.SeaTunnelSource;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.source.SourceSplit;
import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import java.io.Serializable;
import java.util.List;
import java.util.stream.Collectors;

/**
 * Exposes SQL Server's Change Tracking protocol through the source API.
 *
 * <p>One split owns a database-wide snapshot for all selected tables.
 */
public final class SqlServerCtSource
        implements SeaTunnelSource<SeaTunnelRow, SqlServerCtSource.Split, SqlServerCtSource.State> {
    private static final long serialVersionUID = 1L;

    private final SqlServerCtConfig config;
    private final List<SqlServerCtTable> tables;
    private final String scope;

    SqlServerCtSource(SqlServerCtConfig config, SqlServerCtCatalog.Metadata metadata) {
        this.config = config;
        this.tables = metadata.tables;
        this.scope = metadata.scope;
    }

    @Override
    public String getPluginName() {
        return SqlServerCtSourceOptions.NAME;
    }

    @Override
    public Boundedness getBoundedness() {
        return config.scanOnce ? Boundedness.BOUNDED : Boundedness.UNBOUNDED;
    }

    @Override
    public List<CatalogTable> getProducedCatalogTables() {
        return tables.stream().map(table -> table.catalog).collect(Collectors.toList());
    }

    /**
     * Keeps SQL transactions and result sets local to the sole reading task.
     *
     * @param context the worker source context
     * @return the session owner for the configured source
     */
    @Override
    public SourceReader<SeaTunnelRow, Split> createReader(SourceReader.Context context) {
        return new SqlServerCtReader(config, tables, scope, context);
    }

    /**
     * Gives the coordinator the validated selection and initial version for each table.
     *
     * <p>The discovery anchor travels with the first split, including during initial failover.
     */
    @Override
    public SourceSplitEnumerator<Split, State> createEnumerator(
            SourceSplitEnumerator.Context<Split> context) {
        List<Long> baselines =
                tables.stream().map(table -> table.baseline).collect(Collectors.toList());
        return new Enumerator(
                scope,
                config.scanOnce,
                tables.size(),
                context,
                new State(scope, new Split(scope, baselines, false)));
    }

    /**
     * Restores outstanding split ownership before any synchronization reads start.
     *
     * <p>Already assigned progress is restored by the reader independently of this coordinator.
     */
    @Override
    public SourceSplitEnumerator<Split, State> restoreEnumerator(
            SourceSplitEnumerator.Context<Split> context, State checkpoint) {
        return new Enumerator(scope, config.scanOnce, tables.size(), context, checkpoint);
    }

    /**
     * Stores only the completed per-table synchronization versions.
     *
     * <p>An in-flight transaction, page offset or database credential is never serialized.
     */
    public static final class Split implements SourceSplit {
        private static final long serialVersionUID = 1L;
        final String scope;
        final List<Long> baselines;
        final boolean finished;

        Split(String scope, List<Long> baselines, boolean finished) {
            this.scope = scope;
            this.baselines = List.copyOf(baselines);
            this.finished = finished;
        }

        @Override
        public String splitId() {
            return SqlServerCtSourceOptions.NAME + "-" + scope;
        }
    }

    /**
     * Rejects a different catalog scope, malformed per-table baselines or a terminal streaming
     * split before assignment. The scan checks retention and the upper version in its own snapshot.
     */
    static void validate(String scope, boolean scanOnce, int tables, Split split) {
        if (split == null
                || !scope.equals(split.scope)
                || split.baselines == null
                || split.baselines.size() != tables
                || split.baselines.stream().anyMatch(version -> version == null || version < 0)
                || split.finished && !scanOnce) {
            throw SqlServerCtConfig.invalid(
                    "checkpoint scope, table schema or baseline is invalid");
        }
    }

    /**
     * Stores coordinator assignment status.
     *
     * <p>If the split is already assigned, progress belongs to the reader checkpoint.
     */
    public static final class State implements Serializable {
        private static final long serialVersionUID = 1L;
        final String scope;
        final Split pending;

        State(String scope, Split pending) {
            this.scope = scope;
            this.pending = pending;
        }
    }

    /**
     * Assigns or reassigns the single traversal split.
     *
     * <p>Assignment and checkpoint capture share the same monitor.
     */
    private static final class Enumerator implements SourceSplitEnumerator<Split, State> {
        private final String scope;
        private final boolean scanOnce;
        private final int tables;
        private final Context<Split> context;
        private Split pending;
        private boolean started;
        private boolean noMoreSplits;

        Enumerator(
                String scope,
                boolean scanOnce,
                int tables,
                Context<Split> context,
                State checkpoint) {
            if (context.currentParallelism() != 1) {
                throw new IllegalArgumentException("source parallelism must be 1");
            }
            if (checkpoint == null || !scope.equals(checkpoint.scope)) {
                throw new IllegalArgumentException(
                        "SQL Server Change Tracking scope or catalog changed during restore");
            }
            this.scope = scope;
            this.scanOnce = scanOnce;
            this.tables = tables;
            this.context = context;
            pending = checkpoint.pending;
            if (pending != null) {
                validate(scope, scanOnce, tables, pending);
            }
        }

        @Override
        public void open() {}

        /**
         * Makes the pending traversal eligible for assignment.
         *
         * <p>Registration may happen before the coordinator starts.
         */
        @Override
        public synchronized void run() {
            started = true;
            assign();
        }

        @Override
        public synchronized void close() {
            started = false;
        }

        /**
         * Retains the returned traversal split until the reader is ready.
         *
         * @param splits the returned traversal, if any
         * @param subtaskId reader index registered by the engine
         */
        @Override
        public synchronized void addSplitsBack(List<Split> splits, int subtaskId) {
            if (splits.isEmpty()) {
                return;
            }
            if (subtaskId != 0 || splits.size() != 1 || pending != null) {
                throw new IllegalArgumentException("expected one returned Change Tracking split");
            }
            Split restored = splits.get(0);
            validate(scope, scanOnce, tables, restored);
            pending = restored;
            noMoreSplits = false;
            assign();
        }

        @Override
        public synchronized int currentUnassignedSplitSize() {
            return pending == null ? 0 : 1;
        }

        @Override
        public synchronized void handleSplitRequest(int subtaskId) {
            assign();
        }

        @Override
        public synchronized void registerReader(int subtaskId) {
            assign();
        }

        /**
         * Captures an unassigned traversal while assignment is serialized on the same monitor.
         *
         * @param checkpointId the coordinator checkpoint identifier
         * @return the pending traversal, if the reader does not already own it
         */
        @Override
        public synchronized State snapshotState(long checkpointId) {
            return new State(scope, pending);
        }

        /**
         * The coordinator has no provider offset to commit.
         *
         * <p>The reader saves the last completed snapshot independently of assignment.
         */
        @Override
        public void notifyCheckpointComplete(long checkpointId) {}

        private void assign() {
            if (!started || !context.registeredReaders().contains(0)) {
                return;
            }
            if (pending != null) {
                context.assignSplit(0, pending);
                pending = null;
            }
            if (!noMoreSplits) {
                context.signalNoMoreSplits(0);
                noMoreSplits = true;
            }
        }
    }
}
