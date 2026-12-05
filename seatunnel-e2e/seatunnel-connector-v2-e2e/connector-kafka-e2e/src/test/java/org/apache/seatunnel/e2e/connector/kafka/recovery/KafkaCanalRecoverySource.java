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

package org.apache.seatunnel.e2e.connector.kafka.recovery;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.configuration.util.OptionRule;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SeaTunnelSource;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.source.SourceSplit;
import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.connector.TableSource;
import org.apache.seatunnel.api.table.factory.TableSourceFactory;
import org.apache.seatunnel.api.table.factory.TableSourceFactoryContext;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.RowKind;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.e2e.source.checkpointable.CheckpointableSequenceSource;
import org.apache.seatunnel.e2e.source.checkpointable.CheckpointableSequenceSourceFactory;
import org.apache.seatunnel.e2e.source.checkpointable.CheckpointableSequenceSplit;
import org.apache.seatunnel.e2e.source.checkpointable.CheckpointableSequenceState;

import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedDeque;

/** Finite, checkpointed CDC script. Gate files release events, never choose a restore offset. */
public class KafkaCanalRecoverySource extends CheckpointableSequenceSource {

    public static final String NAME = "KafkaCanalRecoverySource";
    public static final String FIRST_OFFSET = "observed-first-offset";
    public static final String RESTORE_GATE = "allow-after-restart";
    public static final String FINISH_GATE = "allow-finish";
    public static final long RESTORE_OFFSET = 1L;
    private final int splitCount;

    private final String recoveryRoot;

    public KafkaCanalRecoverySource(ReadonlyConfig config) {
        super(config);
        recoveryRoot = config.get(RecoveryFactory.ROOT);
        splitCount = config.get(CheckpointableSequenceSourceFactory.SPLIT_NUM);
    }

    @Override
    public String getPluginName() {
        return NAME;
    }

    @Override
    public List<CatalogTable> getProducedCatalogTables() {
        return Collections.singletonList(
                CatalogTable.of(
                        TableIdentifier.of("e2e", TablePath.DEFAULT),
                        TableSchema.builder()
                                .column(
                                        new PhysicalColumn(
                                                "id",
                                                BasicType.LONG_TYPE,
                                                null,
                                                null,
                                                false,
                                                null,
                                                null))
                                .column(
                                        new PhysicalColumn(
                                                "name",
                                                BasicType.STRING_TYPE,
                                                null,
                                                null,
                                                false,
                                                null,
                                                null))
                                .build(),
                        Collections.emptyMap(),
                        Collections.emptyList(),
                        NAME));
    }

    @Override
    public SourceReader<SeaTunnelRow, CheckpointableSequenceSplit> createReader(
            SourceReader.Context context) {
        return new RecoveryReader(context, recoveryRoot);
    }

    @Override
    public SourceSplitEnumerator<CheckpointableSequenceSplit, CheckpointableSequenceState>
            createEnumerator(SourceSplitEnumerator.Context<CheckpointableSequenceSplit> context) {
        List<CheckpointableSequenceSplit> splits = new ArrayList<>();
        for (int index = 0; index < splitCount; index++) {
            splits.add(new CheckpointableSequenceSplit("writer-" + index, 0, 2, 0));
        }
        return new Enumerator(context, splits);
    }

    @Override
    public SourceSplitEnumerator<CheckpointableSequenceSplit, CheckpointableSequenceState>
            restoreEnumerator(
                    SourceSplitEnumerator.Context<CheckpointableSequenceSplit> context,
                    CheckpointableSequenceState state) {
        return new Enumerator(context, state.getPendingSplits());
    }

    /** Keeps each scripted key on its original reader across a real engine restore. */
    public static final class Enumerator
            implements SourceSplitEnumerator<
                    CheckpointableSequenceSplit, CheckpointableSequenceState> {
        private final Context<CheckpointableSequenceSplit> context;
        private final List<CheckpointableSequenceSplit> pending;
        private final Set<Integer> readers = new HashSet<>();

        public Enumerator(
                Context<CheckpointableSequenceSplit> context,
                List<CheckpointableSequenceSplit> pending) {
            this.context = context;
            this.pending = new ArrayList<>(pending);
        }

        @Override
        public void open() {}

        @Override
        public void run() {}

        @Override
        public void close() {}

        @Override
        public int currentUnassignedSplitSize() {
            return pending.size();
        }

        @Override
        public void notifyCheckpointComplete(long checkpointId) {}

        @Override
        public CheckpointableSequenceState snapshotState(long checkpointId) {
            return new CheckpointableSequenceState(new ArrayList<>(pending));
        }

        @Override
        public void addSplitsBack(List<CheckpointableSequenceSplit> splits, int reader) {
            pending.addAll(splits);
            assign(reader);
        }

        @Override
        public void registerReader(int reader) {
            readers.add(reader);
            assign(reader);
        }

        @Override
        public void handleSplitRequest(int reader) {
            assign(reader);
        }

        private void assign(int reader) {
            if (!readers.contains(reader)) {
                return;
            }
            Iterator<CheckpointableSequenceSplit> iterator = pending.iterator();
            while (iterator.hasNext()) {
                CheckpointableSequenceSplit split = iterator.next();
                if (split.splitId().equals("writer-" + reader)) {
                    context.assignSplit(reader, split);
                    iterator.remove();
                    context.signalNoMoreSplits(reader);
                }
            }
        }
    }

    public static final class RecoveryFactory implements TableSourceFactory {

        public static final Option<String> ROOT =
                Options.key("recovery_root").stringType().noDefaultValue();

        @Override
        public String factoryIdentifier() {
            return NAME;
        }

        @Override
        public OptionRule optionRule() {
            return OptionRule.builder()
                    .required(ROOT)
                    .optional(
                            CheckpointableSequenceSourceFactory.START_OFFSET,
                            CheckpointableSequenceSourceFactory.END_OFFSET,
                            CheckpointableSequenceSourceFactory.SPLIT_NUM)
                    .build();
        }

        @Override
        @SuppressWarnings("unchecked")
        public <T, SplitT extends SourceSplit, StateT extends Serializable>
                TableSource<T, SplitT, StateT> createSource(TableSourceFactoryContext context) {
            return () ->
                    (SeaTunnelSource<T, SplitT, StateT>)
                            new KafkaCanalRecoverySource(context.getOptions());
        }

        @Override
        public Class<? extends SeaTunnelSource> getSourceClass() {
            return KafkaCanalRecoverySource.class;
        }
    }

    public static final class RecoveryReader
            implements SourceReader<SeaTunnelRow, CheckpointableSequenceSplit> {

        private final Context context;
        private final Path root;
        private final Deque<CheckpointableSequenceSplit> splits = new ConcurrentLinkedDeque<>();
        private volatile boolean noMoreSplits;
        private volatile long pendingCheckpoint = -1;

        public RecoveryReader(Context context, String root) {
            this.context = context;
            this.root = Paths.get(root);
        }

        @Override
        public void open() {}

        @Override
        public void close() {}

        @Override
        public void pollNext(Collector<SeaTunnelRow> output) throws Exception {
            synchronized (output.getCheckpointLock()) {
                CheckpointableSequenceSplit split = splits.peekFirst();
                if (split == null) {
                    if (noMoreSplits) {
                        context.signalNoMoreElement();
                    }
                } else {
                    // Release the checkpoint lock at each gate so its cursor can be persisted.
                    while (split.hasRemaining() && !blocked(split.getNextOffset())) {
                        output.collect(event(split.getNextOffset()));
                        split.advance();
                    }
                    if (!split.hasRemaining() && Files.isRegularFile(root.resolve(FINISH_GATE))) {
                        splits.removeFirst();
                    }
                }
            }
            Thread.sleep(100L);
        }

        private boolean blocked(long offset) {
            return offset == RESTORE_OFFSET && !Files.isRegularFile(root.resolve(RESTORE_GATE));
        }

        @Override
        public List<CheckpointableSequenceSplit> snapshotState(long checkpointId) {
            if (!splits.isEmpty() && splits.peekFirst().getNextOffset() == RESTORE_OFFSET) {
                pendingCheckpoint = checkpointId;
            }
            List<CheckpointableSequenceSplit> state = new ArrayList<>();
            for (CheckpointableSequenceSplit split : splits) {
                state.add(
                        new CheckpointableSequenceSplit(
                                split.splitId(),
                                split.getStartOffset(),
                                split.getEndOffset(),
                                split.getNextOffset()));
            }
            return state;
        }

        @Override
        public void addSplits(List<CheckpointableSequenceSplit> restored) {
            if (restored.size() != 1 || !splits.isEmpty()) {
                throw new IllegalStateException("Recovery fixture requires exactly one split");
            }
            try {
                Files.write(
                        root.resolve(FIRST_OFFSET + "-" + context.getIndexOfSubtask()),
                        Long.toString(restored.get(0).getNextOffset())
                                .getBytes(StandardCharsets.UTF_8),
                        StandardOpenOption.CREATE_NEW);
            } catch (Exception e) {
                throw new IllegalStateException(
                        "Cannot record the actual assigned source cursor", e);
            }
            splits.addAll(restored);
        }

        @Override
        public void handleNoMoreSplits() {
            noMoreSplits = true;
        }

        @Override
        public void notifyCheckpointComplete(long checkpointId) throws Exception {
            if (checkpointId == pendingCheckpoint) {
                Files.write(
                        root.resolve("completed-" + context.getIndexOfSubtask()),
                        Long.toString(checkpointId).getBytes(StandardCharsets.UTF_8));
            }
        }

        private SeaTunnelRow event(long offset) {
            long id = context.getIndexOfSubtask();
            SeaTunnelRow row =
                    new SeaTunnelRow(new Object[] {id, (offset == 0 ? "before-" : "after-") + id});
            row.setRowKind(offset == 0 ? RowKind.UPDATE_BEFORE : RowKind.UPDATE_AFTER);
            row.setTableId(TablePath.DEFAULT.toString());
            return row;
        }
    }
}
