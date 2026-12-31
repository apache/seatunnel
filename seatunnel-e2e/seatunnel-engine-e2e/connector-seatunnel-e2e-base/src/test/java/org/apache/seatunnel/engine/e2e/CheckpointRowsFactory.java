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

package org.apache.seatunnel.engine.e2e;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SeaTunnelSource;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.source.SourceSplit;
import org.apache.seatunnel.api.table.connector.TableSource;
import org.apache.seatunnel.api.table.factory.Factory;
import org.apache.seatunnel.api.table.factory.TableSourceFactoryContext;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.fake.source.FakeSource;
import org.apache.seatunnel.connectors.seatunnel.fake.source.FakeSourceFactory;
import org.apache.seatunnel.connectors.seatunnel.fake.source.FakeSourceSplit;

import com.google.auto.service.AutoService;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;

/** One split per reader. Only a reader restored from a partial split can emit its suffix. */
@AutoService(Factory.class)
public class CheckpointRowsFactory extends FakeSourceFactory {
    static final int ROWS = 1000;
    static final int PREFIX = 300;

    @Override
    public String factoryIdentifier() {
        return "CheckpointRows";
    }

    @Override
    @SuppressWarnings("unchecked")
    public <T, SplitT extends SourceSplit, StateT extends Serializable>
            TableSource<T, SplitT, StateT> createSource(TableSourceFactoryContext context) {
        return () -> (SeaTunnelSource<T, SplitT, StateT>) new CheckpointRows(context.getOptions());
    }

    private static final class CheckpointRows extends FakeSource {
        CheckpointRows(ReadonlyConfig options) {
            super(options);
        }

        @Override
        public String getPluginName() {
            return "CheckpointRows";
        }

        @Override
        public SourceReader<SeaTunnelRow, FakeSourceSplit> createReader(
                SourceReader.Context context) {
            return new Reader(context);
        }
    }

    private static final class Reader implements SourceReader<SeaTunnelRow, FakeSourceSplit> {
        private final Context context;
        private final Queue<FakeSourceSplit> pending = new ConcurrentLinkedQueue<>();
        private volatile boolean finishedAssignment;
        private boolean paused;

        Reader(Context context) {
            this.context = context;
        }

        @Override
        public void open() {}

        @Override
        public void close() {}

        @Override
        public void addSplits(List<FakeSourceSplit> splits) {
            pending.addAll(splits);
        }

        @Override
        public void handleNoMoreSplits() {
            finishedAssignment = true;
        }

        @Override
        public List<FakeSourceSplit> snapshotState(long checkpointId) {
            return new ArrayList<>(pending);
        }

        @Override
        public void notifyCheckpointComplete(long checkpointId) {}

        @Override
        public void pollNext(Collector<SeaTunnelRow> output) throws InterruptedException {
            synchronized (output.getCheckpointLock()) {
                if (!paused) {
                    FakeSourceSplit split = pending.poll();
                    if (split != null) {
                        int start = ROWS - split.getRowNum();
                        int end = start == 0 ? PREFIX : ROWS;
                        for (int i = start; i < end; i++) {
                            SeaTunnelRow row =
                                    new SeaTunnelRow(new Object[] {split.getSplitId() * ROWS + i});
                            row.setTableId(split.getTableId());
                            output.collect(row);
                        }
                        if (end < ROWS) {
                            pending.add(
                                    new FakeSourceSplit(
                                            split.getTableId(), split.getSplitId(), ROWS - end));
                            paused = true;
                        }
                        return;
                    }
                    if (finishedAssignment) {
                        context.signalNoMoreElement();
                        return;
                    }
                }
            }
            // Yield outside the checkpoint lock so barriers can snapshot the remaining rows.
            Thread.sleep(20L);
        }
    }
}
