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

import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.benchmark.cdc.CdcSplitKeyFixture;
import org.apache.seatunnel.connectors.cdc.base.config.JdbcSourceConfig;
import org.apache.seatunnel.connectors.cdc.base.relational.JdbcSourceEventDispatcher;
import org.apache.seatunnel.connectors.cdc.base.source.offset.Offset;
import org.apache.seatunnel.connectors.cdc.base.source.reader.external.JdbcSourceFetchTaskContext;
import org.apache.seatunnel.connectors.cdc.base.source.split.SourceSplitBase;
import org.apache.seatunnel.connectors.cdc.base.utils.SourceRecordUtils;

import org.apache.kafka.connect.source.SourceRecord;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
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

import io.debezium.config.Configuration;
import io.debezium.connector.SourceInfoStructMaker;
import io.debezium.connector.base.ChangeEventQueue;
import io.debezium.pipeline.DataChangeEvent;
import io.debezium.pipeline.ErrorHandler;
import io.debezium.pipeline.spi.OffsetContext;
import io.debezium.pipeline.spi.Partition;
import io.debezium.relational.Column;
import io.debezium.relational.ColumnFilterMode;
import io.debezium.relational.RelationalDatabaseConnectorConfig;
import io.debezium.relational.RelationalDatabaseSchema;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;
import io.debezium.relational.Tables;

import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.TimeUnit;

/**
 * Measures the cost of the per-record split range check of the incremental CDC fetcher.
 *
 * <p>While a table switches from snapshot to incremental reading, every change record of that table
 * is checked against the ranges of its finished snapshot splits. The check used to resolve the
 * split key type of the table, adjust the split key field name and compare the key to the split
 * bounds for every record.
 *
 * <p>{@link #productionIsRecordBetween()} is the measurement that tracks the production code: it
 * calls {@link JdbcSourceFetchTaskContext#isRecordBetween} with the table, the record and the split
 * bounds prepared in {@link #setUp()}. A change that bypasses the production split key cache
 * therefore changes the measured workload. The remaining methods are the isolated steps of the
 * former per-record resolution, kept to attribute the cost of each step; {@link
 * #checkBeforeOptimization()} models what one record used to cost and is not a measurement of an
 * end-to-end record.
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
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
public class CdcSplitKeyBenchmark extends BenchmarkBase {

    @Param({"20"})
    private int columns;

    private CdcSplitKeyFixture fixture;
    private SeaTunnelRowType splitKeyType;
    private JdbcSourceFetchTaskContext taskContext;

    public static void main(String[] args) throws RunnerException, CommandLineOptionException {
        Options options =
                new OptionsBuilder()
                        .parent(new CommandLineOptions(args))
                        .verbosity(VerboseMode.NORMAL)
                        .include(CdcSplitKeyBenchmark.class.getCanonicalName())
                        .build();

        new Runner(options).run();
    }

    @Setup(Level.Trial)
    public void setUp() {
        fixture = new CdcSplitKeyFixture(columns);
        splitKeyType = fixture.buildSplitKeyType();
        taskContext = new BenchmarkFetchTaskContext(fixture.getTable());
    }

    /**
     * The production split range check of one record in the transition window. This is the
     * measurement that follows the connector: it goes through {@link
     * JdbcSourceFetchTaskContext#isRecordBetween}, so a regression that resolves the split key per
     * record again is visible here.
     */
    @Benchmark
    public boolean productionIsRecordBetween() {
        return taskContext.isRecordBetween(
                fixture.getRecord(), fixture.getSplitKeyStart(), fixture.getSplitKeyEnd());
    }

    /** Collects the primary key columns, the first step of the per-record resolution. */
    @Benchmark
    public List<Column> primaryKeyColumnsResolution() {
        return fixture.resolvePrimaryKeyColumns();
    }

    /** Builds the split key type, the allocation that closes the per-record resolution. */
    @Benchmark
    public SeaTunnelRowType splitKeyTypeAllocation() {
        return fixture.buildSplitKeyType();
    }

    /** Resolves the split key type of the table, as the check did for every record before. */
    @Benchmark
    public SeaTunnelRowType splitKeyTypeResolution() {
        fixture.resolvePrimaryKeyColumns();
        return fixture.buildSplitKeyType();
    }

    /** Adjusts the split key field name, as the check did for every record before. */
    @Benchmark
    public String adjustedFieldName() {
        return fixture.getNameAdjuster().adjust(splitKeyType.getFieldNames()[0]);
    }

    /** Reads the split key of the record with an already adjusted field name. */
    @Benchmark
    public Object[] splitKeyExtraction() {
        return SourceRecordUtils.getSplitKey(fixture.getRecord(), fixture.getSplitKeyColumn());
    }

    /** The current allocation-free range check. */
    @Benchmark
    public boolean splitKeyRangeContains() {
        return SourceRecordUtils.splitKeyRangeContains(
                new Object[] {500L}, fixture.getSplitKeyStart(), fixture.getSplitKeyEnd());
    }

    /** The previous stream based range check, kept for comparison. */
    @Benchmark
    public boolean baselineSplitKeyRangeContains() {
        return CdcSplitKeyFixture.baselineSplitKeyRangeContains(
                new Object[] {500L}, fixture.getSplitKeyStart(), fixture.getSplitKeyEnd());
    }

    /**
     * Everything one record used to cost in the transition window, minus the schema registry lookup
     * and the table identity check. A modeled estimate, see the class documentation.
     */
    @Benchmark
    public boolean checkBeforeOptimization() {
        SeaTunnelRowType type = splitKeyTypeResolution();
        String fieldName = fixture.getNameAdjuster().adjust(type.getFieldNames()[0]);
        Object[] key = SourceRecordUtils.getSplitKey(fixture.getRecord(), fieldName);
        return CdcSplitKeyFixture.baselineSplitKeyRangeContains(
                key, fixture.getSplitKeyStart(), fixture.getSplitKeyEnd());
    }

    /**
     * The production fetch task context with the Debezium table of the fixture as its only schema
     * entry, so {@link #productionIsRecordBetween()} runs the real split key resolution and range
     * comparison instead of a benchmark-owned cache.
     */
    private static final class BenchmarkFetchTaskContext extends JdbcSourceFetchTaskContext {

        private final RelationalDatabaseSchema databaseSchema;

        private BenchmarkFetchTaskContext(Table table) {
            super(new BenchmarkSourceConfig(), null);
            this.databaseSchema = new SingleTableSchema(table);
        }

        @Override
        public RelationalDatabaseSchema getDatabaseSchema() {
            return databaseSchema;
        }

        @Override
        public SeaTunnelRowType getSplitType(Table table) {
            String splitKeyName = table.primaryKeyColumns().get(0).name();
            return new SeaTunnelRowType(
                    new String[] {splitKeyName}, new SeaTunnelDataType<?>[] {BasicType.LONG_TYPE});
        }

        @Override
        public void configure(SourceSplitBase sourceSplitBase) {}

        @Override
        public Offset getStreamOffset(SourceRecord record) {
            return null;
        }

        @Override
        public ErrorHandler getErrorHandler() {
            return null;
        }

        @Override
        public JdbcSourceEventDispatcher getDispatcher() {
            return null;
        }

        @Override
        public OffsetContext getOffsetContext() {
            return null;
        }

        @Override
        public Partition getPartition() {
            return null;
        }

        @Override
        public ChangeEventQueue<DataChangeEvent> getQueue() {
            return null;
        }

        @Override
        public Tables.TableFilter getTableFilter() {
            return null;
        }

        @Override
        public void close() {}
    }

    /** Hands out the single Debezium table of the fixture for every table id. */
    private static final class SingleTableSchema extends RelationalDatabaseSchema {

        private final Table table;

        private SingleTableSchema(Table table) {
            super(new BenchmarkConnectorConfig(), null, null, null, null, false, null);
            this.table = table;
        }

        @Override
        public Table tableFor(TableId tableId) {
            return table;
        }
    }

    /** The minimal connector configuration the Debezium schema constructor requires. */
    private static final class BenchmarkConnectorConfig extends RelationalDatabaseConnectorConfig {

        private BenchmarkConnectorConfig() {
            super(
                    Configuration.empty(),
                    "cdc-split-key-benchmark",
                    null,
                    null,
                    0,
                    ColumnFilterMode.CATALOG);
        }

        @Override
        public String getContextName() {
            return "cdc-split-key-benchmark";
        }

        @Override
        public String getConnectorName() {
            return "cdc-split-key-benchmark";
        }

        @Override
        protected SourceInfoStructMaker<?> getSourceInfoStructMaker(Version version) {
            return null;
        }
    }

    /** The minimal source configuration the fetch task context constructor requires. */
    private static final class BenchmarkSourceConfig extends JdbcSourceConfig {

        private final RelationalDatabaseConnectorConfig dbzConnectorConfig =
                new BenchmarkConnectorConfig();

        private BenchmarkSourceConfig() {
            super(
                    null,
                    null,
                    Collections.emptyList(),
                    Collections.emptyList(),
                    0,
                    Collections.emptyMap(),
                    0d,
                    0d,
                    0,
                    0,
                    false,
                    new Properties(),
                    "benchmark-driver",
                    "localhost",
                    0,
                    "benchmark",
                    "benchmark",
                    "jdbc:benchmark",
                    0,
                    "UTC",
                    0L,
                    0,
                    0,
                    true);
        }

        @Override
        public RelationalDatabaseConnectorConfig getDbzConnectorConfig() {
            return dbzConnectorConfig;
        }
    }
}
