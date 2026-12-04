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

package org.apache.seatunnel.benchmark;

import org.apache.seatunnel.api.common.metrics.AbstractMetricsContext;
import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.event.EventListener;
import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceEvent;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.connectors.cdc.base.source.event.SnapshotSplitWatermark;
import org.apache.seatunnel.connectors.cdc.base.source.offset.Offset;
import org.apache.seatunnel.connectors.cdc.base.source.offset.OffsetFactory;
import org.apache.seatunnel.connectors.cdc.base.source.reader.IncrementalSourceRecordEmitter;
import org.apache.seatunnel.connectors.cdc.base.source.split.CompletedSnapshotSplitInfo;
import org.apache.seatunnel.connectors.cdc.base.source.split.IncrementalSplit;
import org.apache.seatunnel.connectors.cdc.base.source.split.SourceRecords;
import org.apache.seatunnel.connectors.cdc.base.source.split.state.IncrementalSplitState;
import org.apache.seatunnel.connectors.cdc.debezium.DebeziumDeserializationSchema;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.source.offset.BinlogOffset;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.OperationsPerInvocation;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.Threads;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.RunnerException;
import org.openjdk.jmh.runner.options.CommandLineOptionException;
import org.openjdk.jmh.runner.options.CommandLineOptions;
import org.openjdk.jmh.runner.options.Options;
import org.openjdk.jmh.runner.options.OptionsBuilder;
import org.openjdk.jmh.runner.options.VerboseMode;

import io.debezium.data.Envelope;
import io.debezium.relational.TableId;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Measures the incremental record emitter bookkeeping for a batch of binlog records.
 * Deserialization is stubbed out, so the benchmark isolates the work the emitter itself performs
 * per record: metrics reporting, split state updates and the pure increment phase check.
 *
 * <p>The {@code phase} parameter selects whether the split still has to check every record against
 * the snapshot split high watermark, which is the window in which the record offset is needed
 * twice.
 */
@Threads(1)
@Fork(
        value = 3,
        jvmArgsAppend = {
            "-Xms4g",
            "-Xmx4g",
            "-XX:+UseG1GC",
            "-XX:+AlwaysPreTouch",
            "-XX:+DisableExplicitGC",
            "-XX:ActiveProcessorCount=4",
            "-Djava.net.preferIPv4Stack=true"
        })
public class CdcEmitterOffsetBenchmark extends BenchmarkBase {

    private static final int BATCH_EVENTS = 256;
    private static final String PHASE_BEFORE_PURE_INCREMENT = "before-pure-increment";
    private static final String PHASE_PURE_INCREMENT = "pure-increment";
    private static final String TOPIC = "mysql.server1.inventory.customers";
    private static final String BINLOG_FILE = "mysql-bin.000001";
    private static final Map<String, String> PARTITION =
            Collections.singletonMap("server", "mysql");
    private static final TableId TABLE_ID = new TableId("inventory", null, "customers");
    private static final SeaTunnelRowType SPLIT_KEY_TYPE =
            new SeaTunnelRowType(
                    new String[] {"id"}, new SeaTunnelDataType<?>[] {BasicType.LONG_TYPE});

    @Param({PHASE_BEFORE_PURE_INCREMENT, PHASE_PURE_INCREMENT})
    private String phase;

    private IncrementalSourceRecordEmitter<Long> emitter;
    private IncrementalSplitState splitState;
    private SourceRecords records;
    private CountingCollector collector;

    public static void main(String[] args) throws RunnerException, CommandLineOptionException {
        Options options =
                new OptionsBuilder()
                        .parent(new CommandLineOptions(args))
                        .verbosity(VerboseMode.NORMAL)
                        .include(CdcEmitterOffsetBenchmark.class.getCanonicalName())
                        .build();

        new Runner(options).run();
    }

    @Setup(Level.Trial)
    public void setUp() {
        Schema keySchema =
                SchemaBuilder.struct()
                        .name(TOPIC + ".Key")
                        .field("id", Schema.INT64_SCHEMA)
                        .build();
        Schema rowSchema =
                SchemaBuilder.struct()
                        .name(TOPIC + ".Value")
                        .field("id", Schema.INT64_SCHEMA)
                        .field("name", Schema.STRING_SCHEMA)
                        .build();
        Schema sourceSchema =
                SchemaBuilder.struct()
                        .name("io.debezium.connector.mysql.Source")
                        .field("db", Schema.STRING_SCHEMA)
                        .field("table", Schema.STRING_SCHEMA)
                        .field("ts_ms", Schema.INT64_SCHEMA)
                        .field("file", Schema.STRING_SCHEMA)
                        .field("pos", Schema.INT64_SCHEMA)
                        .field("row", Schema.INT32_SCHEMA)
                        .build();
        Envelope envelope =
                Envelope.defineSchema()
                        .withName(TOPIC + ".Envelope")
                        .withRecord(rowSchema)
                        .withSource(sourceSchema)
                        .build();

        long timestamp = System.currentTimeMillis();
        List<SourceRecord> batch = new ArrayList<>(BATCH_EVENTS);
        for (long position = 1; position <= BATCH_EVENTS; position++) {
            Struct source =
                    new Struct(sourceSchema)
                            .put("db", "inventory")
                            .put("table", "customers")
                            .put("ts_ms", timestamp)
                            .put("file", BINLOG_FILE)
                            .put("pos", position)
                            .put("row", 0);
            Map<String, Object> offset = new HashMap<>();
            offset.put("file", BINLOG_FILE);
            offset.put("pos", position);
            offset.put("row", 0L);
            offset.put("ts_sec", timestamp / 1000);
            offset.put("server_id", 1L);
            Struct after =
                    new Struct(rowSchema).put("id", position).put("name", "name-" + position);
            batch.add(
                    new SourceRecord(
                            PARTITION,
                            offset,
                            TOPIC,
                            keySchema,
                            new Struct(keySchema).put("id", position),
                            envelope.schema(),
                            envelope.create(after, source, Instant.ofEpochMilli(timestamp))));
        }
        records = new SourceRecords(batch);
        collector = new CountingCollector();
        splitState = new IncrementalSplitState(incrementalSplit());
        emitter =
                new IncrementalSourceRecordEmitter<>(
                        new CountingDeserializationSchema(),
                        new BinlogOffsetFactory(),
                        StubContext.INSTANCE);
    }

    @Benchmark
    @OperationsPerInvocation(BATCH_EVENTS)
    public long emitBatch() throws Exception {
        collector.count = 0;
        emitter.emitRecord(records, collector, splitState);
        return collector.count;
    }

    private IncrementalSplit incrementalSplit() {
        List<CompletedSnapshotSplitInfo> completedSnapshotSplitInfos = new ArrayList<>();
        if (PHASE_BEFORE_PURE_INCREMENT.equals(phase)) {
            completedSnapshotSplitInfos.add(
                    new CompletedSnapshotSplitInfo(
                            "completed-split",
                            TABLE_ID,
                            SPLIT_KEY_TYPE,
                            null,
                            null,
                            new SnapshotSplitWatermark(
                                    "completed-split",
                                    new BinlogOffset(BINLOG_FILE, 0),
                                    new BinlogOffset(BINLOG_FILE, Long.MAX_VALUE / 2))));
        }
        return new IncrementalSplit(
                "benchmark-binlog",
                Collections.singletonList(TABLE_ID),
                new BinlogOffset(BINLOG_FILE, 0),
                null,
                completedSnapshotSplitInfos);
    }

    private static final class CountingDeserializationSchema
            implements DebeziumDeserializationSchema<Long> {

        private static final long serialVersionUID = 1L;

        @Override
        public void deserialize(SourceRecord record, Collector<Long> out) {
            out.collect(1L);
        }

        @Override
        public List<CatalogTable> getProducedType() {
            return Collections.emptyList();
        }

        @Override
        public Map<TableId, byte[]> getHistoryTableChanges() {
            return Collections.emptyMap();
        }
    }

    private static final class CountingCollector implements Collector<Long> {

        private long count;

        @Override
        public void collect(Long record) {
            count++;
        }

        @Override
        public Object getCheckpointLock() {
            return this;
        }
    }

    private static final class BinlogOffsetFactory extends OffsetFactory {

        private static final long serialVersionUID = 1L;

        @Override
        public Offset earliest() {
            return new BinlogOffset(BINLOG_FILE, 0);
        }

        @Override
        public Offset neverStop() {
            return BinlogOffset.NO_STOPPING_OFFSET;
        }

        @Override
        public Offset latest() {
            return new BinlogOffset(BINLOG_FILE, 0);
        }

        @Override
        public Offset specific(Map<String, String> offset) {
            return new BinlogOffset(offset);
        }

        @Override
        public Offset specific(String filename, Long position) {
            return new BinlogOffset(filename, position);
        }

        @Override
        public Offset timestamp(long timestamp) {
            return new BinlogOffset(timestamp);
        }
    }

    /** Supplies the metrics context and the event listener the emitter requires. */
    private enum StubContext implements SourceReader.Context {
        INSTANCE;

        private final MetricsContext metricsContext = new StubMetricsContext();

        private final EventListener eventListener = event -> {};

        @Override
        public int getIndexOfSubtask() {
            return 0;
        }

        @Override
        public Boundedness getBoundedness() {
            return Boundedness.UNBOUNDED;
        }

        @Override
        public void signalNoMoreElement() {}

        @Override
        public void sendSplitRequest() {}

        @Override
        public void sendSourceEventToEnumerator(SourceEvent sourceEvent) {}

        @Override
        public MetricsContext getMetricsContext() {
            return metricsContext;
        }

        @Override
        public EventListener getEventListener() {
            return eventListener;
        }
    }

    private static final class StubMetricsContext extends AbstractMetricsContext {

        private static final long serialVersionUID = 1L;
    }
}
