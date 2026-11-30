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

import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.benchmark.cdc.CdcSplitKeyFixture;
import org.apache.seatunnel.connectors.cdc.base.utils.SourceRecordUtils;

import org.openjdk.jmh.Main;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;

import io.debezium.relational.Column;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

/**
 * Measures the cost of the per-record split range check of the incremental CDC fetcher.
 *
 * <p>While a table switches from snapshot to incremental reading, every change record of that table
 * is checked against the ranges of its finished snapshot splits. The check used to resolve the
 * split key type of the table, adjust the split key field name and compare the key to the split
 * bounds for every record.
 *
 * <p>Model scope: the composite benchmarks ({@code checkBeforeOptimization}, {@code
 * checkAfterOptimization}) model one record of the transition window with a {@code BIGINT} primary
 * key. They intentionally leave out the schema registry lookup and the table identity check that
 * the fetcher performs per record, so their numbers are modeled estimates of the production cost,
 * useful for comparing the two implementations, not a measurement of an end-to-end record. The
 * field name lookup is a {@code String} map lookup and the split key type is built by the fixture
 * for the MySQL {@code BIGINT} case instead of calling the dialect.
 */
@State(Scope.Thread)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Fork(1)
@Warmup(iterations = 2)
@Measurement(iterations = 3)
public class CdcSplitKeyBenchmark {

    @Param({"20"})
    private int columns;

    private CdcSplitKeyFixture fixture;
    private SeaTunnelRowType splitKeyType;
    private ConcurrentHashMap<Object, String> splitKeyMetadataCache;

    public static void main(String[] args) throws IOException {
        String[] options = new String[args.length + 1];
        options[0] = CdcSplitKeyBenchmark.class.getCanonicalName();
        System.arraycopy(args, 0, options, 1, args.length);
        Main.main(options);
    }

    @Setup(Level.Trial)
    public void setUp() {
        fixture = new CdcSplitKeyFixture(columns);
        splitKeyType = fixture.buildSplitKeyType();
        splitKeyMetadataCache = new ConcurrentHashMap<>();
        splitKeyMetadataCache.put(fixture.getTableId(), fixture.getSplitKeyColumn());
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

    /** The lookup that replaced the per-record split key type resolution. */
    @Benchmark
    public String splitKeyMetadataLookup() {
        return splitKeyMetadataCache.get(fixture.getTableId());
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
     * Everything one record costs now, minus the schema registry lookup and the table identity
     * check. A modeled estimate, see the class documentation.
     */
    @Benchmark
    public boolean checkAfterOptimization() {
        String fieldName = splitKeyMetadataCache.get(fixture.getTableId());
        Object[] key = SourceRecordUtils.getSplitKey(fixture.getRecord(), fieldName);
        return SourceRecordUtils.splitKeyRangeContains(
                key, fixture.getSplitKeyStart(), fixture.getSplitKeyEnd());
    }
}
