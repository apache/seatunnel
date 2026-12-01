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

package org.apache.seatunnel.connectors.seatunnel.clickup;

import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.SeaTunnelSource;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.source.SourceSplit;
import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.CatalogTableUtil;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.connectors.seatunnel.clickup.ClickUpJson.CommentCursor;

import java.io.Serializable;
import java.util.List;

/**
 * Exposes one ClickUp collection to the Source V2 SPI.
 *
 * <p>Each job has one ordered traversal of the selected ClickUp resource.
 */
public final class ClickUpSource
        implements SeaTunnelSource<SeaTunnelRow, ClickUpSource.Split, ClickUpSource.State> {
    static final String IDENTIFIER = "ClickUp";
    private static final long serialVersionUID = 1L;
    private final ClickUpConfig config;
    private final CatalogTable table;

    ClickUpSource(ClickUpConfig config) {
        this.config = config;
        table =
                CatalogTableUtil.getCatalogTable(
                        config.resource.id,
                        new SeaTunnelRowType(
                                new String[] {
                                    "id",
                                    "workspace_id",
                                    "space_id",
                                    "folder_id",
                                    "list_id",
                                    "task_id",
                                    "data"
                                },
                                new SeaTunnelDataType<?>[] {
                                    BasicType.STRING_TYPE,
                                    BasicType.STRING_TYPE,
                                    BasicType.STRING_TYPE,
                                    BasicType.STRING_TYPE,
                                    BasicType.STRING_TYPE,
                                    BasicType.STRING_TYPE,
                                    BasicType.STRING_TYPE
                                }));
    }

    @Override
    public String getPluginName() {
        return IDENTIFIER;
    }

    @Override
    public Boundedness getBoundedness() {
        return Boundedness.BOUNDED;
    }

    @Override
    public List<CatalogTable> getProducedCatalogTables() {
        return List.of(table);
    }

    /**
     * Creates a worker for the sole traversal split.
     *
     * @param context the source worker's engine context
     * @return the source reader
     */
    @Override
    public SourceReader<SeaTunnelRow, Split> createReader(SourceReader.Context context) {
        return new ClickUpReader(config, context, table.getTablePath().toString());
    }

    /**
     * Defers network work until the reader receives its split.
     *
     * @param context the source coordinator's engine context
     * @return the coordinator with an initial pending split
     */
    @Override
    public SourceSplitEnumerator<Split, State> createEnumerator(
            SourceSplitEnumerator.Context<Split> context) {
        Split first = new Split(config.scope, config.resource.root());
        return new Enumerator(config, context, new State(config.scope, first));
    }

    /**
     * Reuses the pending traversal if the coordinator was checkpointed before assignment.
     *
     * @param context the source coordinator's engine context
     * @param checkpointState saved assignment status
     * @return the restored coordinator
     */
    @Override
    public SourceSplitEnumerator<Split, State> restoreEnumerator(
            SourceSplitEnumerator.Context<Split> context, State checkpointState) {
        return new Enumerator(config, context, checkpointState);
    }

    /**
     * Captures the active traversal and its page budget.
     *
     * <p>Frame positions identify ordered resources. Page payloads and authorization are kept
     * outside checkpoint state.
     */
    public static final class Split implements SourceSplit {
        private static final long serialVersionUID = 1L;
        final String scope;
        final int pages;
        final List<Position> path;
        final boolean finished;

        Split(String scope, ClickUpResource root) {
            this(scope, 0, List.of(new Position(root)), false);
        }

        Split(String scope, int pages, List<Position> path, boolean finished) {
            this.scope = scope;
            this.pages = pages;
            this.path = List.copyOf(path);
            this.finished = finished;
        }

        @Override
        public String splitId() {
            return IDENTIFIER + "-" + scope;
        }
    }

    /**
     * Holds progress for one active response within the traversal.
     *
     * <p>The branch is the next child of the active row. Set digests enforce bounded cycle and
     * shared List checks without serializing provider payloads.
     */
    static final class Position implements Serializable {
        private static final long serialVersionUID = 1L;
        final ClickUpResource resource;
        final int page;
        final int offset;
        final int branch;
        final String digest;
        final String previous;
        final CommentCursor cursor;
        final List<String> cursors;
        final List<String> seenLists;
        final boolean admitted;

        Position(ClickUpResource resource) {
            this(resource, 0, 0, 0, null, null, null, List.of(), List.of(), false);
        }

        Position(
                ClickUpResource resource,
                int page,
                int offset,
                int branch,
                String digest,
                String previous,
                CommentCursor cursor,
                List<String> cursors,
                List<String> seenLists,
                boolean admitted) {
            this.resource = resource;
            this.page = page;
            this.offset = offset;
            this.branch = branch;
            this.digest = digest;
            this.previous = previous;
            this.cursor = cursor;
            this.cursors = List.copyOf(cursors);
            this.seenLists = List.copyOf(seenLists);
            this.admitted = admitted;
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
     * Assigns or reassigns the sole traversal split.
     *
     * <p>Assignment and checkpoint capture share the same monitor.
     */
    private static final class Enumerator implements SourceSplitEnumerator<Split, State> {
        private final ClickUpConfig config;
        private final Context<Split> context;
        private Split pending;
        private boolean started;
        private boolean noMoreSplits;

        Enumerator(ClickUpConfig config, Context<Split> context, State checkpoint) {
            if (context.currentParallelism() != 1) {
                throw new IllegalArgumentException("source parallelism must be 1");
            }
            if (checkpoint == null || !config.scope.equals(checkpoint.scope)) {
                throw new IllegalArgumentException(
                        "source authentication scope, resource or read options changed during restore");
            }
            this.config = config;
            this.context = context;
            pending = checkpoint.pending;
            if (pending != null) {
                ClickUpReader.validate(config, pending);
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
         * Retains a returned split if the reader is not yet ready.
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
                throw new IllegalArgumentException("expected one returned ClickUp traversal");
            }
            Split restored = splits.get(0);
            ClickUpReader.validate(config, restored);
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
            return new State(config.scope, pending);
        }

        @Override
        public void notifyCheckpointComplete(long checkpointId) {
            // Assigned traversal progress is owned by the reader, not committed here.
        }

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
