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

import org.apache.seatunnel.api.common.JobContext;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.MetricValue;
import org.apache.seatunnel.api.source.SeaTunnelSource;
import org.apache.seatunnel.api.source.SourceEnumeratorMetrics;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.source.SourceReaderMetrics;
import org.apache.seatunnel.api.source.SourceSplit;
import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.api.table.connector.TableSource;
import org.apache.seatunnel.api.table.factory.Factory;
import org.apache.seatunnel.api.table.factory.TableSourceFactoryContext;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.fake.config.MultipleTableFakeSourceConfig;
import org.apache.seatunnel.connectors.seatunnel.fake.source.FakeSource;
import org.apache.seatunnel.connectors.seatunnel.fake.source.FakeSourceFactory;
import org.apache.seatunnel.connectors.seatunnel.fake.source.FakeSourceReader;
import org.apache.seatunnel.connectors.seatunnel.fake.source.FakeSourceSplit;
import org.apache.seatunnel.connectors.seatunnel.fake.source.FakeSourceSplitEnumerator;
import org.apache.seatunnel.connectors.seatunnel.fake.state.FakeSourceState;

import com.google.auto.service.AutoService;

import java.io.Serializable;
import java.util.Collections;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

/** Engine fixture for reports collected from a worker before and after a master change. */
@AutoService(Factory.class)
public class ReportingFakeSourceFactory extends FakeSourceFactory {
    static final AtomicInteger generated = new AtomicInteger();

    @Override
    public String factoryIdentifier() {
        return "ReportingFake";
    }

    @Override
    @SuppressWarnings("unchecked")
    public <T, SplitT extends SourceSplit, StateT extends Serializable>
            TableSource<T, SplitT, StateT> createSource(TableSourceFactoryContext context) {
        return () -> (SeaTunnelSource<T, SplitT, StateT>) new ReportingSource(context.getOptions());
    }

    @Override
    public Class<? extends SeaTunnelSource> getSourceClass() {
        return ReportingSource.class;
    }

    static final class ReportingSource extends FakeSource {
        private final MultipleTableFakeSourceConfig options;
        private String jobId;

        ReportingSource(ReadonlyConfig config) {
            super(config);
            options = new MultipleTableFakeSourceConfig(config);
        }

        @Override
        public void setJobContext(JobContext context) {
            super.setJobContext(context);
            jobId = context.getJobId();
        }

        @Override
        public SourceReader<SeaTunnelRow, FakeSourceSplit> createReader(
                SourceReader.Context context) {
            return new FakeSourceReader(context, options, jobId) {
                @Override
                public void pollNext(Collector<SeaTunnelRow> output) throws InterruptedException {
                    Thread.sleep(50);
                    synchronized (output.getCheckpointLock()) {
                        output.collect(
                                new SeaTunnelRow(new Object[] {generated.incrementAndGet()}));
                    }
                }

                @Override
                public SourceReaderMetrics getReaderMetrics() {
                    return new SourceReaderMetrics(
                            "READING",
                            null,
                            MetricValue.unsupported(),
                            0L,
                            null,
                            Collections.singletonMap("fixture", "reader"));
                }
            };
        }

        @Override
        public SourceSplitEnumerator<FakeSourceSplit, FakeSourceState> createEnumerator(
                SourceSplitEnumerator.Context<FakeSourceSplit> context) {
            return enumerator(context, Collections.emptySet());
        }

        @Override
        public SourceSplitEnumerator<FakeSourceSplit, FakeSourceState> restoreEnumerator(
                SourceSplitEnumerator.Context<FakeSourceSplit> context, FakeSourceState state) {
            return enumerator(context, state.getAssignedSplits());
        }

        private FakeSourceSplitEnumerator enumerator(
                SourceSplitEnumerator.Context<FakeSourceSplit> context,
                Set<FakeSourceSplit> assigned) {
            return new FakeSourceSplitEnumerator(context, options, assigned) {
                @Override
                public SourceEnumeratorMetrics getEnumeratorMetrics() {
                    return new SourceEnumeratorMetrics(
                            "ASSIGNING",
                            MetricValue.unsupported(),
                            MetricValue.unsupported(),
                            MetricValue.unsupported(),
                            MetricValue.unsupported(),
                            MetricValue.unsupported(),
                            Collections.singletonMap("fixture", "enumerator"));
                }
            };
        }
    }
}
