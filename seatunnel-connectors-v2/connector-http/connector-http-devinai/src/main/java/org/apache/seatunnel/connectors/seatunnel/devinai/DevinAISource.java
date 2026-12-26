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

package org.apache.seatunnel.connectors.seatunnel.devinai;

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

import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;

/**
 * Exposes one bounded DevinAI resource to the Source V2 SPI.
 *
 * <p>One split traverses the selected resource's ordered page sequence.
 */
public final class DevinAISource
        implements SeaTunnelSource<SeaTunnelRow, DevinAISource.Split, DevinAISource.State> {
    static final String IDENTIFIER = "DevinAI";
    private static final long serialVersionUID = 1L;
    private final DevinAIConfig config;
    private final CatalogTable table;

    DevinAISource(DevinAIConfig config) {
        this.config = config;
        table =
                CatalogTableUtil.getCatalogTable(
                        config.resource.id,
                        new SeaTunnelRowType(
                                new String[] {"entity_id", "parent_id", "created_at", "data"},
                                new SeaTunnelDataType<?>[] {
                                    BasicType.STRING_TYPE,
                                    BasicType.STRING_TYPE,
                                    BasicType.LONG_TYPE,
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
     * Creates the reader for one resource traversal.
     *
     * @param context the source worker's engine context
     * @return the source reader
     */
    @Override
    public SourceReader<SeaTunnelRow, Split> createReader(SourceReader.Context context) {
        return new DevinAIReader(config, context, table.getTablePath().toString());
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
        Split first = Split.initial(config.scope);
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
     * Captures the active read position or terminal state of one resource.
     *
     * <p>The split holds opaque cursor positions and digests without response rows or credentials.
     */
    public static final class Split implements SourceSplit {
        private static final long serialVersionUID = 1L;
        final String scope;
        final Position parent;
        final Position leaf;
        final int pages;
        final boolean finished;

        Split(String scope, Position parent, Position leaf, int pages, boolean finished) {
            this.scope = scope;
            this.parent = parent;
            this.leaf = leaf;
            this.pages = pages;
            this.finished = finished;
        }

        static Split initial(String scope) {
            return new Split(scope, Position.first(), Position.first(), 0, false);
        }

        static Split finished(String scope) {
            return new Split(scope, Position.first(), Position.first(), 0, true);
        }

        @Override
        public String splitId() {
            return IDENTIFIER + "-" + scope;
        }
    }

    /**
     * Captures a page cursor and the next raw row to visit on that page.
     *
     * <p>The digest identifies the page ordering used to reach a nonzero offset.
     */
    static final class Position implements Serializable {
        private static final long serialVersionUID = 1L;
        static final int CURSOR_HISTORY = 32;
        final String after;
        final int offset;
        final String digest;
        final List<String> recent;

        Position(String after, int offset, String digest, List<String> recent) {
            this.after = after;
            this.offset = offset;
            this.digest = digest;
            this.recent = List.copyOf(recent);
        }

        static Position first() {
            return new Position(null, 0, null, List.of());
        }

        boolean seen(String next) {
            return recent.contains(DevinAIJson.fingerprint(next));
        }

        Position next(String next) {
            List<String> history = new ArrayList<>(recent);
            if (history.size() == CURSOR_HISTORY) {
                history.remove(0);
            }
            history.add(DevinAIJson.fingerprint(next));
            return new Position(next, 0, null, history);
        }

        Position advanced(int offset, String digest) {
            return new Position(after, offset, digest, recent);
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
        private final DevinAIConfig config;
        private final Context<Split> context;
        private Split pending;
        private boolean started;
        private boolean noMoreSplits;

        Enumerator(DevinAIConfig config, Context<Split> context, State checkpoint) {
            if (context.currentParallelism() != 1) {
                throw new IllegalArgumentException("source parallelism must be 1");
            }
            if (checkpoint == null || !config.scope.equals(checkpoint.scope)) {
                throw new IllegalArgumentException(
                        "Devin organization, resource or page options changed during restore");
            }
            this.config = config;
            this.context = context;
            pending = checkpoint.pending;
            if (pending != null) {
                DevinAIReader.validate(config, pending);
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
                throw new IllegalArgumentException("expected one returned DevinAI traversal split");
            }
            Split restored = splits.get(0);
            DevinAIReader.validate(config, restored);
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

        /**
         * The coordinator has no provider offset to commit.
         *
         * <p>The saved split records all page replay state.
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
