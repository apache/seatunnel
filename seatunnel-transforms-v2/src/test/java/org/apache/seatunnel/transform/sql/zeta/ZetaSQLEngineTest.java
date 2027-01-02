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

package org.apache.seatunnel.transform.sql.zeta;

import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.DecimalType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.transform.calcite.engine.CalciteSQLEngine;
import org.apache.seatunnel.transform.exception.TransformException;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Locale;

public class ZetaSQLEngineTest {

    private SeaTunnelRowType simpleRowType() {
        return new SeaTunnelRowType(
                new String[] {"id", "name", "age"},
                new SeaTunnelDataType[] {
                    BasicType.INT_TYPE, BasicType.STRING_TYPE, BasicType.INT_TYPE
                });
    }

    @Test
    public void testTypeMappingAndTransformBySQL() {
        SeaTunnelRowType rowType = simpleRowType();
        ZetaSQLEngine engine = new ZetaSQLEngine();
        engine.init("test", "test", rowType, "select id, name, age + 1 as age_next from test");

        List<String> inputColumnsMapping = new ArrayList<>();
        SeaTunnelRowType outType = engine.typeMapping(inputColumnsMapping);

        Assertions.assertArrayEquals(
                new String[] {"id", "name", "age_next"}, outType.getFieldNames());

        SeaTunnelRow inputRow = new SeaTunnelRow(new Object[] {1, "Alice", 20});
        List<SeaTunnelRow> outRows = engine.transformBySQL(inputRow, outType);
        Assertions.assertNotNull(outRows);
        Assertions.assertEquals(1, outRows.size());

        SeaTunnelRow outRow = outRows.get(0);
        Assertions.assertEquals(1, outRow.getField(0));
        Assertions.assertEquals("Alice", outRow.getField(1));
        Assertions.assertEquals(21, outRow.getField(2));
    }

    @Test
    public void testWhereFilterDropsRow() {
        SeaTunnelRowType rowType = simpleRowType();
        ZetaSQLEngine engine = new ZetaSQLEngine();
        engine.init("test", "test", rowType, "select id from test where age > 18");

        SeaTunnelRowType outType = engine.typeMapping(new ArrayList<>());

        SeaTunnelRow young = new SeaTunnelRow(new Object[] {1, "Bob", 17});
        List<SeaTunnelRow> outYoung = engine.transformBySQL(young, outType);
        Assertions.assertNull(outYoung);

        SeaTunnelRow adult = new SeaTunnelRow(new Object[] {2, "Carol", 20});
        List<SeaTunnelRow> outAdult = engine.transformBySQL(adult, outType);
        Assertions.assertNotNull(outAdult);
        Assertions.assertEquals(1, outAdult.size());
        Assertions.assertEquals(2, outAdult.get(0).getField(0));
    }

    @Test
    public void testNullOperandsInWhere() {
        assertKeptIds("name <> 'Bob'", 1, 4);
        assertKeptIds("'Bob' <> name", 1, 4);
        assertKeptIds("age <> 20", 1);
        assertKeptIds("name <> CAST(NULL AS VARCHAR)");
        assertKeptIds("name <> 'Bob' OR name IS NULL", 1, 3, 4, 5);

        assertKeptIds("name IN ('Alice', 'Bob')", 1, 2, 4);
        assertKeptIds("name IN ('Alice', CAST(NULL AS VARCHAR))", 1, 4);
        assertKeptIds("name IN (CAST(NULL AS VARCHAR), 'Alice')", 1, 4);
        assertKeptIds("name IN ('Carol', CAST(NULL AS VARCHAR))");

        assertKeptIds("name NOT IN ('Bob', 'Carol')", 1, 4);
        assertKeptIds("name NOT IN ('Bob', CAST(NULL AS VARCHAR))");
        assertKeptIds("name NOT IN (CAST(NULL AS VARCHAR), 'Bob')");
        assertKeptIds("age NOT IN (20, CAST(NULL AS INT))");

        assertKeptIds("name <> 'Bob' AND age <> 20", 1);
        assertKeptIds("name <> 'Bob' OR age = 20", 1, 2, 4, 5);
    }

    @Test
    public void testNullOperandsInConditions() {
        SeaTunnelRow row = new SeaTunnelRow(new Object[] {3, null, null});
        for (String expression :
                new String[] {
                    "CASE WHEN name <> 'Bob' THEN 'yes' ELSE 'no' END",
                    "CASE WHEN name NOT IN ('Bob') THEN 'yes' ELSE 'no' END",
                    "CASE WHEN age IN (20, CAST(NULL AS INT)) THEN 'yes' ELSE 'no' END",
                    "IF(name <> 'Bob', 'yes', 'no')",
                    "IF(age IN (20, CAST(NULL AS INT)), 'yes', 'no')",
                    "MULTI_IF(name <> 'Bob', 'yes', 'no')"
                }) {
            ZetaSQLEngine engine = new ZetaSQLEngine();
            engine.init(
                    "test", "test", simpleRowType(), "select " + expression + " as v from test");
            SeaTunnelRowType outType = engine.typeMapping(new ArrayList<>());
            Assertions.assertEquals(
                    "no", engine.transformBySQL(row, outType).get(0).getField(0), expression);
        }
    }

    /** Checks which rows a condition keeps, and that the Calcite transform keeps the same rows. */
    private void assertKeptIds(String condition, Integer... expectedIds) {
        String sql = "select id from test where " + condition;
        ZetaSQLEngine engine = new ZetaSQLEngine();
        engine.init("test", "test", simpleRowType(), sql);
        SeaTunnelRowType outType = engine.typeMapping(new ArrayList<>());
        CalciteSQLEngine calciteEngine = new CalciteSQLEngine(sql, "test", simpleRowType());
        calciteEngine.init();

        List<Object> ids = new ArrayList<>();
        List<Object> calciteIds = new ArrayList<>();
        Object[][] rows = {
            {1, "Alice", 10}, {2, "Bob", 20}, {3, null, null}, {4, "Alice", null}, {5, null, 20}
        };
        for (Object[] fields : rows) {
            List<SeaTunnelRow> kept = engine.transformBySQL(new SeaTunnelRow(fields), outType);
            if (kept != null) {
                kept.forEach(row -> ids.add(row.getField(0)));
            }
            calciteEngine
                    .execute(new SeaTunnelRow(fields))
                    .forEach(row -> calciteIds.add(row.getField(0)));
        }
        calciteEngine.close();
        Assertions.assertEquals(Arrays.asList(expectedIds), ids, condition);
        Assertions.assertEquals(Arrays.asList(expectedIds), calciteIds, "Calcite: " + condition);
    }

    @Test
    public void testInvalidSqlThrowsTransformException() {
        SeaTunnelRowType rowType = simpleRowType();
        ZetaSQLEngine engine = new ZetaSQLEngine();

        Assertions.assertThrows(
                TransformException.class,
                () ->
                        engine.init(
                                "test",
                                "test",
                                rowType,
                                "insert into test(id, name, age) values (1, 'bad', 10)"));
    }

    @Test
    public void testSchemaInferenceShouldNotOpenUdf() {
        TrackingUdf trackingUdf = new TrackingUdf("tracking", false);
        ZetaSQLEngine engine = new TestableZetaSQLEngine(Collections.singletonList(trackingUdf));
        engine.init("test", "test", simpleRowType(), "select id, name from test");

        SeaTunnelRowType outType = engine.typeMapping(new ArrayList<>());

        Assertions.assertNotNull(outType);
        Assertions.assertEquals(0, trackingUdf.getOpenCount());
        Assertions.assertEquals(0, trackingUdf.getCloseCount());
    }

    @Test
    public void testOpenUdfWhenExecuteAndCloseOnEngineClose() {
        TrackingUdf trackingUdf = new TrackingUdf("tracking", false);
        ZetaSQLEngine engine = new TestableZetaSQLEngine(Collections.singletonList(trackingUdf));
        engine.init("test", "test", simpleRowType(), "select tracking(name) from test");
        SeaTunnelRowType outType = engine.typeMapping(new ArrayList<>());
        engine.openReferencedUdfs();
        Assertions.assertEquals(1, trackingUdf.getOpenCount());

        SeaTunnelRow inputRow = new SeaTunnelRow(new Object[] {1, "Alice", 20});
        engine.transformBySQL(inputRow, outType);
        engine.transformBySQL(inputRow, outType);

        Assertions.assertEquals(1, trackingUdf.getOpenCount());
        Assertions.assertEquals(0, trackingUdf.getCloseCount());

        engine.close();

        Assertions.assertEquals(1, trackingUdf.getCloseCount());
    }

    @Test
    public void testOpenFailureShouldCloseFailedAndOpenedUdfs() {
        TrackingUdf firstUdf = new TrackingUdf("first_udf", false);
        TrackingUdf failedUdf = new TrackingUdf("failed_udf", true);
        ZetaSQLEngine engine = new TestableZetaSQLEngine(Arrays.asList(firstUdf, failedUdf));
        engine.init(
                "test",
                "test",
                simpleRowType(),
                "select first_udf(name), failed_udf(name) from test");
        engine.typeMapping(new ArrayList<>());

        Assertions.assertThrows(TransformException.class, engine::openReferencedUdfs);

        Assertions.assertEquals(1, firstUdf.getOpenCount());
        Assertions.assertEquals(1, firstUdf.getCloseCount());
        Assertions.assertEquals(1, failedUdf.getOpenCount());
        Assertions.assertEquals(1, failedUdf.getCloseCount());
    }

    @Test
    public void testPlainProjectionSkipsMetadataSnapshotWithAnUnusedProvider() {
        TrackingUdf unused = new TrackingUdf("unused", true);
        ZetaSQLEngine engine = new TestableZetaSQLEngine(Collections.singletonList(unused));
        CatalogTable input =
                CatalogTable.of(
                        TableIdentifier.of("catalog", "db", null, "test"),
                        TableSchema.builder()
                                .column(
                                        PhysicalColumn.of(
                                                "id",
                                                BasicType.INT_TYPE,
                                                10L,
                                                true,
                                                new Object(),
                                                null))
                                .build(),
                        Collections.emptyMap(),
                        Collections.emptyList(),
                        "test");
        engine.init("test", "test", input.getSeaTunnelRowType(), "select id from test", input);
        SeaTunnelRowType output = engine.typeMapping(new ArrayList<>());
        engine.openReferencedUdfs();
        Assertions.assertEquals(
                7,
                engine.transformBySQL(new SeaTunnelRow(new Object[] {7}), output)
                        .get(0)
                        .getField(0));
        Assertions.assertEquals(0, unused.getOpenCount());
        engine.close();
    }

    @Test
    public void testOnlyReferencedUdfsOpenAtStartup() {
        TrackingUdf referenced = new TrackingUdf("tracking", false);
        TrackingUdf unreferenced = new TrackingUdf("unused", true);
        ZetaSQLEngine engine = new TestableZetaSQLEngine(Arrays.asList(referenced, unreferenced));
        engine.init(
                "test",
                "test",
                simpleRowType(),
                "select upper(tracking(name)) from test where tracking(name) = 'a'");
        engine.typeMapping(new ArrayList<>());
        Assertions.assertEquals(0, referenced.getOpenCount());
        engine.openReferencedUdfs();
        engine.openReferencedUdfs();
        Assertions.assertEquals(1, referenced.getOpenCount());
        Assertions.assertEquals(0, unreferenced.getOpenCount());
        engine.close();
        Assertions.assertEquals(1, referenced.getCloseCount());
        Assertions.assertEquals(0, unreferenced.getCloseCount());
    }

    @Test
    public void testOpenLinkageErrorClosesFailedAndPreviouslyOpenedUdfs() {
        TrackingUdf first = new TrackingUdf("first_udf", false);
        LinkageError missingDependency = new NoClassDefFoundError("test dependency");
        TrackingUdf failed =
                new TrackingUdf("failed_udf", false) {
                    @Override
                    public void open() throws Exception {
                        super.open();
                        throw missingDependency;
                    }
                };
        ZetaSQLEngine engine = new TestableZetaSQLEngine(Arrays.asList(first, failed));
        engine.init(
                "test",
                "test",
                simpleRowType(),
                "select first_udf(name), failed_udf(name) from test");

        TransformException failure =
                Assertions.assertThrows(TransformException.class, engine::openReferencedUdfs);
        Assertions.assertSame(missingDependency, failure.getCause());
        Assertions.assertEquals(1, first.getCloseCount());
        Assertions.assertEquals(1, failed.getCloseCount());
    }

    @Test
    public void testTimeZoneUdfOpensBeforeAnyRows() {
        TrackingUdf zone = new TrackingUdf("zone_udf", false);
        ZetaSQLEngine engine = new TestableZetaSQLEngine(Collections.singletonList(zone));
        engine.init(
                "test",
                "test",
                simpleRowType(),
                "select TIMESTAMP '2025-01-01 00:00:00' AT TIME ZONE zone_udf(name) from test");
        engine.typeMapping(new ArrayList<>());

        engine.openReferencedUdfs();
        engine.close();

        Assertions.assertEquals(1, zone.getOpenCount());
        Assertions.assertEquals(1, zone.getCloseCount());
    }

    @Test
    public void testStartupUsesBuiltInPrecedenceAndFindsSpiUdfInUntakenCaseBranch() {
        TrackingUdf shadowed = new TrackingUdf("UPPER", true);
        TrackingUdf external = new TrackingUdf("external", false);
        ZetaSQLEngine engine = new TestableZetaSQLEngine(Arrays.asList(shadowed, external));
        engine.init(
                "test",
                "test",
                simpleRowType(),
                "select case when 1 = 1 then UpPeR(name) else ExTeRnAl(name) end from test");
        SeaTunnelRowType outType = engine.typeMapping(new ArrayList<>());

        engine.openReferencedUdfs();
        Assertions.assertEquals(0, shadowed.getOpenCount());
        Assertions.assertEquals(1, external.getOpenCount());
        List<SeaTunnelRow> rows =
                engine.transformBySQL(new SeaTunnelRow(new Object[] {1, "Alice", 20}), outType);
        Assertions.assertEquals("ALICE", rows.get(0).getField(0));
        engine.close();
        Assertions.assertEquals(0, shadowed.getCloseCount());
        Assertions.assertEquals(1, external.getCloseCount());
    }

    @Test
    public void testDirectColumnProjection() {
        SeaTunnelRowType rowType = simpleRowType();
        ZetaSQLEngine engine = new ZetaSQLEngine();
        engine.init("test", "test", rowType, "select id as id2, name as name2 from test");

        SeaTunnelRowType outType = engine.typeMapping(new ArrayList<>());
        Assertions.assertArrayEquals(new String[] {"id2", "name2"}, outType.getFieldNames());

        List<SeaTunnelRow> outRows =
                engine.transformBySQL(new SeaTunnelRow(new Object[] {1, "Alice", 20}), outType);

        Assertions.assertNotNull(outRows);
        Assertions.assertEquals(1, outRows.size());
        Assertions.assertArrayEquals(new Object[] {1, "Alice"}, outRows.get(0).getFields());
        engine.close();
    }

    @Test
    public void testDirectColumnProjectionReordersAndQuotesColumns() {
        SeaTunnelRowType rowType = simpleRowType();
        ZetaSQLEngine engine = new ZetaSQLEngine();
        engine.init("test", "test", rowType, "select `name`, id from test");

        SeaTunnelRowType outType = engine.typeMapping(new ArrayList<>());

        List<SeaTunnelRow> outRows =
                engine.transformBySQL(new SeaTunnelRow(new Object[] {1, "Alice", 20}), outType);

        Assertions.assertNotNull(outRows);
        Assertions.assertEquals(1, outRows.size());
        Assertions.assertArrayEquals(new Object[] {"Alice", 1}, outRows.get(0).getFields());
        engine.close();
    }

    private static final class TestableZetaSQLEngine extends ZetaSQLEngine {

        private final List<ZetaUDF> testUdfs;

        private TestableZetaSQLEngine(List<ZetaUDF> testUdfs) {
            this.testUdfs = testUdfs;
        }

        @Override
        protected List<ZetaUDF> loadUDFs() {
            return new ArrayList<>(testUdfs);
        }
    }

    private static class TrackingUdf implements ZetaUDF {
        private final String functionName;
        private final boolean failOnOpen;
        private int openCount;
        private int closeCount;

        private TrackingUdf(String functionName, boolean failOnOpen) {
            this.functionName = functionName;
            this.failOnOpen = failOnOpen;
        }

        @Override
        public String functionName() {
            return functionName;
        }

        @Override
        public SeaTunnelDataType<?> resultType(List<SeaTunnelDataType<?>> argsType) {
            return BasicType.STRING_TYPE;
        }

        @Override
        public Object evaluate(List<Object> args) {
            return null;
        }

        @Override
        public void open() throws Exception {
            openCount++;
            if (failOnOpen) {
                throw new Exception("open failed");
            }
        }

        @Override
        public void close() {
            closeCount++;
        }

        private int getOpenCount() {
            return openCount;
        }

        private int getCloseCount() {
            return closeCount;
        }
    }
    // ---- integral CAST range checking, issue #12571 ----

    private SeaTunnelRowType integralRowType() {
        return new SeaTunnelRowType(
                new String[] {"c_tinyint", "c_smallint", "c_int", "c_bigint", "c_str"},
                new SeaTunnelDataType[] {
                    BasicType.BYTE_TYPE,
                    BasicType.SHORT_TYPE,
                    BasicType.INT_TYPE,
                    BasicType.LONG_TYPE,
                    BasicType.STRING_TYPE
                });
    }

    /** Runs one expression and returns its single output value. */
    private Object castResult(String sql, Object[] row) {
        ZetaSQLEngine engine = new ZetaSQLEngine();
        engine.init("test", "test", integralRowType(), sql);
        SeaTunnelRowType outType = engine.typeMapping(new ArrayList<>());
        return engine.transformBySQL(new SeaTunnelRow(row), outType).get(0).getField(0);
    }

    private Object[] rowWith(long bigintValue, String stringValue) {
        return new Object[] {(byte) 0, (short) 0, 0, bigintValue, stringValue};
    }

    @Test
    public void testCastBigintToIntAcceptsTheExactBoundaries() {
        Assertions.assertEquals(
                Integer.MIN_VALUE,
                castResult(
                        "select cast(c_bigint as INT) as r from test",
                        rowWith(Integer.MIN_VALUE, "x")));
        Assertions.assertEquals(
                Integer.MAX_VALUE,
                castResult(
                        "select cast(c_bigint as INT) as r from test",
                        rowWith(Integer.MAX_VALUE, "x")));
        Assertions.assertEquals(
                0, castResult("select cast(c_bigint as INT) as r from test", rowWith(0L, "x")));
    }

    @Test
    public void testCastBigintToIntRejectsJustOutsideTheBoundaries() {
        // Before this change these wrapped silently: MIN-1 produced +2147483647 and MAX+1
        // produced -2147483648, so a negative input could surface as the largest positive int.
        for (long out : new long[] {Integer.MIN_VALUE - 1L, Integer.MAX_VALUE + 1L, 3000000000L}) {
            Assertions.assertThrows(
                    TransformException.class,
                    () ->
                            castResult(
                                    "select cast(c_bigint as INT) as r from test",
                                    rowWith(out, "x")),
                    "expected CAST to reject " + out);
        }
    }

    @Test
    public void testTryCastReturnsNullWhereCastNowFails() {
        // The point of failing rather than wrapping: TRY_CAST can finally report it as null.
        for (long out : new long[] {Integer.MIN_VALUE - 1L, Integer.MAX_VALUE + 1L}) {
            Assertions.assertNull(
                    castResult(
                            "select try_cast(c_bigint as INT) as r from test", rowWith(out, "x")),
                    "expected TRY_CAST to yield null for " + out);
        }
        Assertions.assertEquals(
                Integer.MAX_VALUE,
                castResult(
                        "select try_cast(c_bigint as INT) as r from test",
                        rowWith(Integer.MAX_VALUE, "x")));
    }

    @Test
    public void testStringSourceBoundariesAreUnchangedForEveryIntegralTarget() {
        Object[][] accepted = {
            {"TINYINT", String.valueOf(Byte.MIN_VALUE), (byte) Byte.MIN_VALUE},
            {"TINYINT", String.valueOf(Byte.MAX_VALUE), (byte) Byte.MAX_VALUE},
            {"SMALLINT", String.valueOf(Short.MIN_VALUE), (short) Short.MIN_VALUE},
            {"SMALLINT", String.valueOf(Short.MAX_VALUE), (short) Short.MAX_VALUE},
            {"INT", String.valueOf(Integer.MIN_VALUE), Integer.MIN_VALUE},
            {"INT", String.valueOf(Integer.MAX_VALUE), Integer.MAX_VALUE}
        };
        for (Object[] c : accepted) {
            Assertions.assertEquals(
                    c[2],
                    castResult(
                            String.format("select cast(c_str as %s) as r from test", c[0]),
                            rowWith(0L, (String) c[1])),
                    c[0] + " should accept " + c[1]);
        }

        String[][] rejected = {
            {"TINYINT", String.valueOf(Byte.MIN_VALUE - 1)},
            {"TINYINT", String.valueOf(Byte.MAX_VALUE + 1)},
            {"SMALLINT", String.valueOf(Short.MIN_VALUE - 1)},
            {"SMALLINT", String.valueOf(Short.MAX_VALUE + 1)},
            {"INT", String.valueOf(Integer.MIN_VALUE - 1L)},
            {"INT", String.valueOf(Integer.MAX_VALUE + 1L)}
        };
        for (String[] c : rejected) {
            Assertions.assertThrows(
                    Exception.class,
                    () ->
                            castResult(
                                    String.format("select cast(c_str as %s) as r from test", c[0]),
                                    rowWith(0L, c[1])),
                    c[0] + " should reject " + c[1]);
            Assertions.assertNull(
                    castResult(
                            String.format("select try_cast(c_str as %s) as r from test", c[0]),
                            rowWith(0L, c[1])),
                    c[0] + " TRY_CAST should be null for " + c[1]);
        }
    }

    @Test
    public void testWideningAndIdentityCastsAreUnchanged() {
        SeaTunnelRowType rowType = integralRowType();
        Object[] row = {(byte) 42, (short) 4242, 424242, 42424242424L, "42"};
        String[][] pairs = {
            {"c_tinyint", "SMALLINT"},
            {"c_tinyint", "INT"},
            {"c_tinyint", "BIGINT"},
            {"c_smallint", "INT"},
            {"c_smallint", "BIGINT"},
            {"c_int", "BIGINT"},
            {"c_tinyint", "TINYINT"},
            {"c_smallint", "SMALLINT"},
            {"c_int", "INT"},
            {"c_bigint", "BIGINT"}
        };
        Object[] expected = {
            (short) 42, 42, 42L, 4242, 4242L, 424242L, (byte) 42, (short) 4242, 424242, 42424242424L
        };
        for (int i = 0; i < pairs.length; i++) {
            ZetaSQLEngine engine = new ZetaSQLEngine();
            engine.init(
                    "test",
                    "test",
                    rowType,
                    String.format(
                            "select cast(%s as %s) as r from test", pairs[i][0], pairs[i][1]));
            SeaTunnelRowType outType = engine.typeMapping(new ArrayList<>());
            Assertions.assertEquals(
                    expected[i],
                    engine.transformBySQL(new SeaTunnelRow(row), outType).get(0).getField(0),
                    pairs[i][0] + " -> " + pairs[i][1]);
        }
    }

    @Test
    public void testCoalesceAndIfnullAlsoRejectAnOutOfRangeNarrowing() {
        // COALESCE and IFNULL reach the same castAs boundary, and ZetaSQLType infers their type
        // from the first non-null argument rather than the widest one. So COALESCE(int, bigint)
        // targets INT, and before this change an overflowing bigint arrived silently truncated,
        // exactly as it did through CAST. Pinned here so the shared behaviour is deliberate.
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"c_int", "c_bigint"},
                        new SeaTunnelDataType[] {BasicType.INT_TYPE, BasicType.LONG_TYPE});

        for (String sql :
                new String[] {
                    "select coalesce(c_int, c_bigint) as r from test",
                    "select ifnull(c_int, c_bigint) as r from test"
                }) {
            ZetaSQLEngine overflowEngine = new ZetaSQLEngine();
            overflowEngine.init("test", "test", rowType, sql);
            SeaTunnelRowType overflowType = overflowEngine.typeMapping(new ArrayList<>());
            Assertions.assertThrows(
                    TransformException.class,
                    () ->
                            overflowEngine.transformBySQL(
                                    new SeaTunnelRow(new Object[] {null, 3000000000L}),
                                    overflowType),
                    sql + " should reject an out-of-range bigint");

            ZetaSQLEngine inRangeEngine = new ZetaSQLEngine();
            inRangeEngine.init("test", "test", rowType, sql);
            SeaTunnelRowType inRangeType = inRangeEngine.typeMapping(new ArrayList<>());
            Assertions.assertEquals(
                    5,
                    inRangeEngine
                            .transformBySQL(new SeaTunnelRow(new Object[] {null, 5L}), inRangeType)
                            .get(0)
                            .getField(0),
                    sql + " should still pass an in-range value through");
        }
    }

    @Test
    public void testCoalesceRejectsADecimalBeyondLongRange() {
        // Pins that the DECIMAL source is range-checked exactly rather than widened through
        // Number.longValue(). 2^64 is the case that separates the two: longValue() wraps it to 0,
        // which is inside int range, so a check performed after widening would accept it and
        // silently emit 0. toBigInteger() keeps the true magnitude, so it is rejected.
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"c_int", "c_decimal"},
                        new SeaTunnelDataType[] {BasicType.INT_TYPE, new DecimalType(38, 0)});

        String sql = "select coalesce(c_int, c_decimal) as r from test";
        ZetaSQLEngine engine = new ZetaSQLEngine();
        engine.init("test", "test", rowType, sql);
        SeaTunnelRowType outType = engine.typeMapping(new ArrayList<>());

        Assertions.assertEquals(
                0L,
                new BigDecimal("18446744073709551616").longValue(),
                "2^64 must wrap to 0 through longValue(), otherwise this test proves nothing");

        Assertions.assertThrows(
                TransformException.class,
                () ->
                        engine.transformBySQL(
                                new SeaTunnelRow(
                                        new Object[] {
                                            null, new BigDecimal("18446744073709551616")
                                        }),
                                outType),
                "a decimal beyond long range must be rejected, not wrapped to 0");

        ZetaSQLEngine inRangeEngine = new ZetaSQLEngine();
        inRangeEngine.init("test", "test", rowType, sql);
        SeaTunnelRowType inRangeType = inRangeEngine.typeMapping(new ArrayList<>());
        Assertions.assertEquals(
                7,
                inRangeEngine
                        .transformBySQL(
                                new SeaTunnelRow(new Object[] {null, new BigDecimal("7")}),
                                inRangeType)
                        .get(0)
                        .getField(0),
                "an in-range decimal must still convert");
    }

    @Test
    public void testFractionalStringSourceIsRejectedForEveryIntegralTarget() {
        // This is the measurement the scope decision rests on. TINYINT, SMALLINT and BYTE are
        // left untouched because Byte.parseByte and Short.parseShort already reject a fractional
        // string, whereas routing them through the numeric helper would have gone through
        // Number.longValue() and quietly truncated '5.7' to 5. Pinned so a later unification of
        // the integral targets cannot loosen them without turning this red.
        for (String target : new String[] {"TINYINT", "SMALLINT", "INT"}) {
            Assertions.assertThrows(
                    Exception.class,
                    () ->
                            castResult(
                                    String.format(
                                            "select cast(c_str as %s) as r from test", target),
                                    rowWith(0L, "5.7")),
                    target + " should reject the fractional string 5.7");
            Assertions.assertNull(
                    castResult(
                            String.format("select try_cast(c_str as %s) as r from test", target),
                            rowWith(0L, "5.7")),
                    target + " TRY_CAST should be null for the fractional string 5.7");
        }
        // Control: the same targets still accept an integral string, so the rejection above is
        // about the fractional part and not about the cast failing outright.
        Assertions.assertEquals(
                (byte) 5,
                castResult("select cast(c_str as TINYINT) as r from test", rowWith(0L, "5")),
                "TINYINT should still accept an integral string");
    }

    @Test
    public void testNarrowingAndFloatingSourcesAreRejectedWhileThePlanIsPrepared() {
        // The docs note shipped with this change states that a narrowing or floating-point source
        // is rejected earlier, while the statement is prepared rather than while a row is read,
        // and that TRY_CAST does not turn those into NULL. Both halves are pinned here: the throw
        // comes out of typeMapping, before any row exists, and TRY_CAST behaves identically
        // because its catch sits in the per-row path that is never reached.
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"c_tinyint", "c_bigint", "c_double"},
                        new SeaTunnelDataType[] {
                            BasicType.BYTE_TYPE, BasicType.LONG_TYPE, BasicType.DOUBLE_TYPE
                        });

        String[][] cases = {
            {"cast(c_double as INT)", "Unsupported CAST FROM DOUBLE AS type: INT"},
            {"try_cast(c_double as INT)", "Unsupported CAST FROM DOUBLE AS type: INT"},
            {"cast(c_bigint as TINYINT)", "Unsupported CAST FROM BIGINT AS type: TINYINT"},
            {"try_cast(c_bigint as TINYINT)", "Unsupported CAST FROM BIGINT AS type: TINYINT"}
        };
        for (String[] c : cases) {
            ZetaSQLEngine engine = new ZetaSQLEngine();
            engine.init("test", "test", rowType, "select " + c[0] + " as r from test");
            TransformException thrown =
                    Assertions.assertThrows(
                            TransformException.class,
                            () -> engine.typeMapping(new ArrayList<>()),
                            c[0] + " should be rejected while the plan is prepared");
            Assertions.assertTrue(
                    thrown.getMessage().contains(c[1]),
                    c[0] + " should report \"" + c[1] + "\" but reported: " + thrown.getMessage());
        }
    }

    @Test
    public void testCoalesceTruncatesAFractionalSourceTowardsZero() {
        // The one route by which a fractional value reaches an integral target: COALESCE and
        // IFNULL infer the target from the first non-null argument, so the user writes no cast and
        // the double is narrowed. The docs note states it truncates towards zero; this pins both
        // signs, because truncation and rounding differ for 5.7 and agree for nothing useful.
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"c_int", "c_double"},
                        new SeaTunnelDataType[] {BasicType.INT_TYPE, BasicType.DOUBLE_TYPE});

        for (String fn : new String[] {"coalesce", "ifnull"}) {
            for (Object[] c : new Object[][] {{5.7d, 5}, {-5.7d, -5}}) {
                ZetaSQLEngine engine = new ZetaSQLEngine();
                engine.init(
                        "test",
                        "test",
                        rowType,
                        "select " + fn + "(c_int, c_double) as r from test");
                SeaTunnelRowType outType = engine.typeMapping(new ArrayList<>());
                Assertions.assertEquals(
                        c[1],
                        engine.transformBySQL(new SeaTunnelRow(new Object[] {null, c[0]}), outType)
                                .get(0)
                                .getField(0),
                        fn + " should truncate " + c[0] + " towards zero");
            }
        }
    }

    @Test
    public void testCaseExpressionWidensAndIsUnaffected() {
        // CASE also reaches castAs, but ZetaSQLType infers the widest branch type for it, so no
        // narrowing happens and the range check cannot fire. Pinned so a later change to that
        // inference does not quietly start failing CASE expressions.
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"c_int", "c_bigint"},
                        new SeaTunnelDataType[] {BasicType.INT_TYPE, BasicType.LONG_TYPE});
        for (String sql :
                new String[] {
                    "select case when c_int is null then c_bigint else c_int end as r from test",
                    "select case when c_int is not null then c_int else c_bigint end as r from test"
                }) {
            ZetaSQLEngine engine = new ZetaSQLEngine();
            engine.init("test", "test", rowType, sql);
            SeaTunnelRowType outType = engine.typeMapping(new ArrayList<>());
            Assertions.assertEquals(
                    3000000000L,
                    engine.transformBySQL(
                                    new SeaTunnelRow(new Object[] {null, 3000000000L}), outType)
                            .get(0)
                            .getField(0),
                    sql + " should widen to BIGINT and keep the value");
        }
    }

    @Test
    public void testUpperCaseSqlIsUnaffectedByTheDefaultLocale() {
        Locale original = Locale.getDefault();
        try {
            // The counterpart of the test below, and the control behind this PR's claim that an
            // all-uppercase spelling is safe on every locale: Turkish uppercasing only moves
            // lowercase "i" to "İ", so a keyword that is already uppercase is unchanged.
            // Pinned because the natural way to regress these sites is to compare
            // toLowerCase() against lowercase constants, which keeps lowercase SQL working while
            // breaking uppercase SQL, so the test below would stay green on its own.
            Locale.setDefault(Locale.forLanguageTag("tr-TR"));

            SeaTunnelRowType rowType = simpleRowType();
            ZetaSQLEngine engine = new ZetaSQLEngine();
            engine.init(
                    "test",
                    "test",
                    rowType,
                    "SELECT SIGN(age) AS s, CAST(age AS INT) AS c,"
                            + " CURRENT_TIMESTAMP AS ts FROM test");

            SeaTunnelRowType outType = engine.typeMapping(new ArrayList<>());
            Assertions.assertArrayEquals(new String[] {"s", "c", "ts"}, outType.getFieldNames());

            List<SeaTunnelRow> outRows =
                    engine.transformBySQL(new SeaTunnelRow(new Object[] {1, "Alice", 20}), outType);
            Assertions.assertNotNull(outRows);
            Assertions.assertEquals(1, outRows.size());

            SeaTunnelRow outRow = outRows.get(0);
            Assertions.assertEquals(1, ((Number) outRow.getField(0)).intValue());
            Assertions.assertEquals(20, outRow.getField(1));
            Assertions.assertNotNull(outRow.getField(2));
        } finally {
            Locale.setDefault(original);
        }
    }

    @Test
    public void testLowerCaseSqlResolvesUnderAnyDefaultLocale() {
        Locale original = Locale.getDefault();
        try {
            // In tr-TR "sin".toUpperCase() is "S\u0130N" and "int".toUpperCase() is "\u0130NT",
            // so a default-locale conversion no longer matches the dispatch keywords.
            Locale.setDefault(Locale.forLanguageTag("tr-TR"));

            SeaTunnelRowType rowType = simpleRowType();
            ZetaSQLEngine engine = new ZetaSQLEngine();
            engine.init(
                    "test",
                    "test",
                    rowType,
                    "select sign(age) as s, cast(age as int) as c,"
                            + " current_timestamp as ts from test");

            SeaTunnelRowType outType = engine.typeMapping(new ArrayList<>());
            Assertions.assertArrayEquals(new String[] {"s", "c", "ts"}, outType.getFieldNames());

            List<SeaTunnelRow> outRows =
                    engine.transformBySQL(new SeaTunnelRow(new Object[] {1, "Alice", 20}), outType);
            Assertions.assertNotNull(outRows);
            Assertions.assertEquals(1, outRows.size());

            SeaTunnelRow outRow = outRows.get(0);
            Assertions.assertEquals(1, ((Number) outRow.getField(0)).intValue());
            Assertions.assertEquals(20, outRow.getField(1));
            Assertions.assertNotNull(outRow.getField(2));
        } finally {
            Locale.setDefault(original);
        }
    }

    @Test
    public void testCoalesceRejectsWideAndNonFiniteSourcesForABigintTarget() {
        // The reachable route for #12612. COALESCE and IFNULL infer their type from the first
        // non-null argument, so COALESCE(bigint, decimal) targets BIGINT and the decimal is
        // narrowed here. These are the four values measured on dev, which arrived as 5, 0, 0 and
        // Long.MAX_VALUE respectively instead of failing.
        SeaTunnelRowType decimalRowType =
                new SeaTunnelRowType(
                        new String[] {"c_bigint", "c_decimal"},
                        new SeaTunnelDataType[] {BasicType.LONG_TYPE, new DecimalType(38, 0)});
        SeaTunnelRowType doubleRowType =
                new SeaTunnelRowType(
                        new String[] {"c_bigint", "c_double"},
                        new SeaTunnelDataType[] {BasicType.LONG_TYPE, BasicType.DOUBLE_TYPE});

        // Proves the test is about the magnitude and not about the conversion failing generally:
        // longValue() silently produces these, which is the defect being fixed.
        Assertions.assertEquals(
                5L,
                new BigDecimal("18446744073709551621").longValue(),
                "2^64+5 must wrap to 5 through longValue(), otherwise this test proves nothing");
        Assertions.assertEquals(
                0L,
                new BigDecimal("18446744073709551616").longValue(),
                "2^64 must wrap to 0 through longValue(), otherwise this test proves nothing");
        Assertions.assertEquals(
                0L,
                Double.valueOf(Double.NaN).longValue(),
                "NaN must map to 0 through longValue(), as the docs note for this change states");
        Assertions.assertEquals(
                Long.MAX_VALUE,
                Double.valueOf(1.0e30d).longValue(),
                "1e30 must saturate at Long.MAX_VALUE through longValue(), per the docs note");

        for (String fn : new String[] {"coalesce", "ifnull"}) {
            for (Object v :
                    new Object[] {
                        new BigDecimal("18446744073709551621"),
                        new BigDecimal("18446744073709551616"),
                        new BigDecimal("-18446744073709551621")
                    }) {
                ZetaSQLEngine engine = new ZetaSQLEngine();
                String sql = "select " + fn + "(c_bigint, c_decimal) as r from test";
                engine.init("test", "test", decimalRowType, sql);
                SeaTunnelRowType outType = engine.typeMapping(new ArrayList<>());
                Assertions.assertThrows(
                        TransformException.class,
                        () ->
                                engine.transformBySQL(
                                        new SeaTunnelRow(new Object[] {null, v}), outType),
                        sql + " should reject " + v);
            }

            for (Object v : new Object[] {Double.NaN, 1.0e30d, -1.0e30d}) {
                ZetaSQLEngine engine = new ZetaSQLEngine();
                String sql = "select " + fn + "(c_bigint, c_double) as r from test";
                engine.init("test", "test", doubleRowType, sql);
                SeaTunnelRowType outType = engine.typeMapping(new ArrayList<>());
                Assertions.assertThrows(
                        TransformException.class,
                        () ->
                                engine.transformBySQL(
                                        new SeaTunnelRow(new Object[] {null, v}), outType),
                        sql + " should reject " + v);
            }
        }

        // Controls: an in-range decimal and an in-range double still convert, and a fractional
        // double is still truncated towards zero rather than rejected.
        ZetaSQLEngine decimalEngine = new ZetaSQLEngine();
        String decimalSql = "select coalesce(c_bigint, c_decimal) as r from test";
        decimalEngine.init("test", "test", decimalRowType, decimalSql);
        SeaTunnelRowType decimalOut = decimalEngine.typeMapping(new ArrayList<>());
        Assertions.assertEquals(
                7L,
                decimalEngine
                        .transformBySQL(
                                new SeaTunnelRow(new Object[] {null, new BigDecimal("7")}),
                                decimalOut)
                        .get(0)
                        .getField(0),
                "an in-range decimal must still convert to BIGINT");

        ZetaSQLEngine doubleEngine = new ZetaSQLEngine();
        String doubleSql = "select coalesce(c_bigint, c_double) as r from test";
        doubleEngine.init("test", "test", doubleRowType, doubleSql);
        SeaTunnelRowType doubleOut = doubleEngine.typeMapping(new ArrayList<>());
        Assertions.assertEquals(
                5L,
                doubleEngine
                        .transformBySQL(new SeaTunnelRow(new Object[] {null, 5.7d}), doubleOut)
                        .get(0)
                        .getField(0),
                "a fractional double must still truncate towards zero for BIGINT");
    }

    @Test
    public void testStringSourceBoundariesForABigintTargetIncludingTryCast() {
        // BIGINT was the one integral target missing from the string-source matrix above. It is
        // also the only route by which TRY_CAST can return NULL for a BIGINT target, because
        // Long.parseLong reports its own overflow per row; see the next test for why the numeric
        // sources have no TRY_CAST form at all.
        Assertions.assertEquals(
                Long.MIN_VALUE,
                castResult(
                        "select cast(c_str as BIGINT) as r from test",
                        rowWith(0L, String.valueOf(Long.MIN_VALUE))),
                "BIGINT should accept the exact Long.MIN_VALUE string");
        Assertions.assertEquals(
                Long.MAX_VALUE,
                castResult(
                        "select cast(c_str as BIGINT) as r from test",
                        rowWith(0L, String.valueOf(Long.MAX_VALUE))),
                "BIGINT should accept the exact Long.MAX_VALUE string");

        // One step beyond each bound, written out because long arithmetic cannot express them.
        for (String v : new String[] {"9223372036854775808", "-9223372036854775809"}) {
            Assertions.assertThrows(
                    Exception.class,
                    () -> castResult("select cast(c_str as BIGINT) as r from test", rowWith(0L, v)),
                    "BIGINT should reject the string " + v);
            Assertions.assertNull(
                    castResult("select try_cast(c_str as BIGINT) as r from test", rowWith(0L, v)),
                    "BIGINT TRY_CAST should be null for the string " + v);
        }
    }

    @Test
    public void testBigintTargetCannotBeReachedByAnExplicitCastFromDecimalOrDouble() {
        // Why the four numeric values in #12612 have no TRY_CAST form: CastFunction.LONG_CAST_TYPES
        // admits only TINYINT, SMALLINT, INT, BIGINT and STRING, so a DECIMAL or DOUBLE source is
        // refused while the statement is prepared, before any row exists. TRY_CAST's catch sits in
        // the per-row path and is never reached, so it cannot turn these into NULL. Pinned so the
        // PR's claim about TRY_CAST stays true if that type list is ever widened.
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"c_decimal", "c_double"},
                        new SeaTunnelDataType[] {new DecimalType(38, 0), BasicType.DOUBLE_TYPE});

        String[][] cases = {
            {"cast(c_decimal as BIGINT)", "Unsupported CAST FROM DECIMAL AS type: BIGINT"},
            {"try_cast(c_decimal as BIGINT)", "Unsupported CAST FROM DECIMAL AS type: BIGINT"},
            {"cast(c_double as BIGINT)", "Unsupported CAST FROM DOUBLE AS type: BIGINT"},
            {"try_cast(c_double as BIGINT)", "Unsupported CAST FROM DOUBLE AS type: BIGINT"}
        };
        for (String[] c : cases) {
            ZetaSQLEngine engine = new ZetaSQLEngine();
            engine.init("test", "test", rowType, "select " + c[0] + " as r from test");
            TransformException thrown =
                    Assertions.assertThrows(
                            TransformException.class,
                            () -> engine.typeMapping(new ArrayList<>()),
                            c[0] + " should be rejected while the plan is prepared");
            Assertions.assertTrue(
                    thrown.getMessage().contains(c[1]),
                    c[0] + " should report \"" + c[1] + "\" but reported: " + thrown.getMessage());
        }
    }
}
