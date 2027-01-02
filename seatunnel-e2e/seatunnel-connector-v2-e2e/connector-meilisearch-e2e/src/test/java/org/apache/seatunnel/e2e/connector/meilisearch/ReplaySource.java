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

package org.apache.seatunnel.e2e.connector.meilisearch;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SeaTunnelSource;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.source.SourceSplit;
import org.apache.seatunnel.api.table.connector.TableSource;
import org.apache.seatunnel.api.table.factory.TableSourceFactoryContext;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.fake.config.MultipleTableFakeSourceConfig;
import org.apache.seatunnel.connectors.seatunnel.fake.source.FakeSource;
import org.apache.seatunnel.connectors.seatunnel.fake.source.FakeSourceFactory;
import org.apache.seatunnel.connectors.seatunnel.fake.source.FakeSourceReader;
import org.apache.seatunnel.connectors.seatunnel.fake.source.FakeSourceSplit;

import java.io.Serializable;
import java.time.Duration;
import java.util.List;

/** Hold the second split until Zeta has durably checkpointed the first one. */
public final class ReplaySource extends FakeSource {

    private final ReadonlyConfig options;

    ReplaySource(ReadonlyConfig options) {
        super(options);
        this.options = options;
    }

    @Override
    public String getPluginName() {
        return "MeiliReplay";
    }

    @Override
    public SourceReader<SeaTunnelRow, FakeSourceSplit> createReader(SourceReader.Context context) {
        return new Reader(context, options);
    }

    static final class Reader extends FakeSourceReader {
        private volatile long firstSnapshot = Long.MAX_VALUE;
        private volatile boolean released;
        private volatile boolean assigned;
        private long assignedAt;
        private boolean emitted;

        Reader(Context context, ReadonlyConfig options) {
            super(context, new MultipleTableFakeSourceConfig(options), "meili-replay");
        }

        @Override
        public void addSplits(List<FakeSourceSplit> splits) {
            super.addSplits(splits);
            // On restore only the uncommitted split is reassigned.
            released = splits.size() == 1;
            assignedAt = System.nanoTime();
            assigned = true;
        }

        @Override
        public void pollNext(Collector<SeaTunnelRow> output) throws InterruptedException {
            if (!assigned || (emitted && !released)) {
                if (assigned && System.nanoTime() - assignedAt > Duration.ofMinutes(1).toNanos()) {
                    throw new IllegalStateException(
                            "First Meilisearch split was never checkpointed");
                }
                // Return outside the checkpoint lock so the barrier can pass.
                Thread.sleep(25);
                return;
            }
            super.pollNext(output);
            emitted = true;
        }

        @Override
        public List<FakeSourceSplit> snapshotState(long checkpointId) throws Exception {
            List<FakeSourceSplit> remaining = super.snapshotState(checkpointId);
            if (remaining.size() == 1 && firstSnapshot == Long.MAX_VALUE) {
                firstSnapshot = checkpointId;
            }
            return remaining;
        }

        @Override
        public void notifyCheckpointComplete(long checkpointId) {
            if (checkpointId >= firstSnapshot) {
                released = true;
            }
        }
    }

    public static final class Factory extends FakeSourceFactory {
        @Override
        public String factoryIdentifier() {
            return "MeiliReplay";
        }

        @Override
        public Class<? extends SeaTunnelSource> getSourceClass() {
            return ReplaySource.class;
        }

        @Override
        @SuppressWarnings("unchecked")
        public <T, SplitT extends SourceSplit, StateT extends Serializable>
                TableSource<T, SplitT, StateT> createSource(TableSourceFactoryContext context) {
            return () ->
                    (SeaTunnelSource<T, SplitT, StateT>) new ReplaySource(context.getOptions());
        }
    }
}
