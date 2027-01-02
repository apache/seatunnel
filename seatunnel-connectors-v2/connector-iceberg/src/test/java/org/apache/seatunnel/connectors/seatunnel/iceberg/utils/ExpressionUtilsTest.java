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

package org.apache.seatunnel.connectors.seatunnel.iceberg.utils;

import org.apache.iceberg.Schema;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.expressions.Evaluator;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.DateTimeUtil;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import net.sf.jsqlparser.JSQLParserException;
import net.sf.jsqlparser.parser.CCJSqlParserUtil;
import net.sf.jsqlparser.statement.Statement;
import net.sf.jsqlparser.statement.delete.Delete;

import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

public class ExpressionUtilsTest {

    @Test
    void testTimestampComparisonBoundariesBeforeEpoch() throws Exception {
        Schema schema =
                new Schema(
                        Types.NestedField.optional(
                                1, "event_time", Types.TimestampType.withZone()));
        String[] operators = {"=", "!=", ">", ">=", "<", "<="};
        boolean[][] expected = {
            {false, true, false},
            {true, false, true},
            {false, false, true},
            {false, true, true},
            {true, false, false},
            {true, true, false}
        };
        for (int i = 0; i < operators.length; i++) {
            Expression expression =
                    timestampExpression(
                            "event_time " + operators[i] + " '1970-01-01 05:29:59.999999+05:30'",
                            true);
            Evaluator evaluator = new Evaluator(schema.asStruct(), expression);
            for (int j = 0; j < 3; j++) {
                GenericRecord row = GenericRecord.create(schema);
                row.setField("event_time", (long) j - 2);
                assertEquals(
                        expected[i][j],
                        evaluator.eval(row),
                        operators[i] + " at " + ((long) j - 2));
            }
        }
    }

    @Test
    void testTimestampWithZoneLiterals() throws Exception {
        long expected =
                DateTimeUtil.microsFromTimestamptz(
                        OffsetDateTime.parse("2026-09-12T04:30:00.123456Z"));
        for (String literal :
                new String[] {
                    "2026-09-12 04:30:00.123456Z",
                    "2026-09-12 10:00:00.123456+05:30",
                    "2026-09-12 10:00:00.123456999+05:30",
                    "2026-09-11 23:30:00.123456-05:00",
                    "2026-09-12 04:30:00.123456"
                }) {
            assertEquals(
                    Expressions.equal("event_time", expected).toString(),
                    timestampExpression("event_time = '" + literal + "'", true).toString());
        }
    }

    @Test
    void testTimestampPredicatesRetainSchema() throws Exception {
        long expected =
                DateTimeUtil.microsFromTimestamptz(
                        OffsetDateTime.parse("2026-09-12T04:30:00.123456Z"));
        String literal = "'2026-09-12 10:00:00.123456+05:30'";
        assertEquals(
                Expressions.in("event_time", expected).toString(),
                timestampExpression("event_time IN (" + literal + ")", true).toString());
        assertEquals(
                Expressions.notIn("event_time", expected).toString(),
                timestampExpression("event_time NOT IN (" + literal + ")", true).toString());
    }

    @Test
    void testTimestampWithoutZoneRejectsOffsets() {
        Assertions.assertThrows(
                DateTimeParseException.class,
                () -> timestampExpression("event_time = '2026-09-12 10:00:00+05:30'", false));
    }

    @Test
    void testInvalidTimestampWithZoneRejected() {
        for (String literal :
                new String[] {
                    "invalid", "2026-09-12 10:00:00+25:00", "2026-09-12 10:00:00+05:30 trailing"
                }) {
            Assertions.assertThrows(
                    DateTimeParseException.class,
                    () -> timestampExpression("event_time = '" + literal + "'", true));
        }
    }

    @Test
    void testCaseInsensitiveColumnNamesResolveToSchemaNames() throws Exception {
        Schema schema =
                new Schema(
                        Types.NestedField.optional(1, "OBJECT_ID", Types.StringType.get()),
                        Types.NestedField.optional(2, "TRADEDATE", Types.IntegerType.get()),
                        Types.NestedField.optional(3, "EVENT_DATE", Types.DateType.get()));
        Delete delete =
                (Delete)
                        CCJSqlParserUtil.parse(
                                "DELETE FROM iceberg_case_test WHERE tradedate >= 20170101"
                                        + " AND tradedate <= 20170131 AND object_id = '1'"
                                        + " AND event_date = '2026-01-01'");
        Expression expression = ExpressionUtils.convert(delete.getWhere(), schema, false);
        assertEquals(
                Expressions.and(
                                Expressions.and(
                                        Expressions.and(
                                                Expressions.greaterThanOrEqual(
                                                        "TRADEDATE", 20170101L),
                                                Expressions.lessThanOrEqual(
                                                        "TRADEDATE", 20170131L)),
                                        Expressions.equal("OBJECT_ID", "1")),
                                Expressions.equal(
                                        "EVENT_DATE",
                                        DateTimeUtil.daysFromDate(
                                                java.time.LocalDate.of(2026, 1, 1))))
                        .toString(),
                expression.toString());

        Delete sensitiveDelete =
                (Delete) CCJSqlParserUtil.parse("DELETE FROM t WHERE tradedate IS NULL");
        assertEquals(
                Expressions.isNull("tradedate").toString(),
                ExpressionUtils.convert(sensitiveDelete.getWhere(), schema, true).toString());
    }

    @Test
    void testCaseInsensitiveAmbiguousColumnNamesAreRejected() throws Exception {
        Schema schema =
                new Schema(
                        Types.NestedField.optional(1, "Name", Types.StringType.get()),
                        Types.NestedField.optional(2, "NAME", Types.StringType.get()));
        Delete delete = (Delete) CCJSqlParserUtil.parse("DELETE FROM t WHERE name = '1'");
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> ExpressionUtils.convert(delete.getWhere(), schema, false));
        // An exact spelling still binds unambiguously to that one field.
        Delete exactDelete = (Delete) CCJSqlParserUtil.parse("DELETE FROM t WHERE Name = '1'");
        assertEquals(
                Expressions.equal("Name", "1").toString(),
                ExpressionUtils.convert(exactDelete.getWhere(), schema, false).toString());
    }

    @Test
    void testQualifiedNestedColumnNamesKeepCanonicalPath() throws Exception {
        Schema schema =
                new Schema(
                        Types.NestedField.optional(
                                1,
                                "info",
                                Types.StructType.of(
                                        Types.NestedField.optional(
                                                2, "Name", Types.StringType.get()))));
        Delete delete = (Delete) CCJSqlParserUtil.parse("DELETE FROM t WHERE INFO.name = '1'");
        assertEquals(
                Expressions.equal("info.Name", "1").toString(),
                ExpressionUtils.convert(delete.getWhere(), schema, false).toString());
        Delete exactDelete = (Delete) CCJSqlParserUtil.parse("DELETE FROM t WHERE info.Name = '1'");
        assertEquals(
                Expressions.equal("info.Name", "1").toString(),
                ExpressionUtils.convert(exactDelete.getWhere(), schema, true).toString());
    }

    @Test
    void testUnresolvedNestedReferenceDoesNotBindTopLevelField() throws Exception {
        // A top-level name plus an info struct without a name child:
        // info.name must not degrade to the top-level name predicate.
        Schema schema =
                new Schema(
                        Types.NestedField.optional(1, "name", Types.StringType.get()),
                        Types.NestedField.optional(
                                2,
                                "info",
                                Types.StructType.of(
                                        Types.NestedField.optional(
                                                3, "other", Types.StringType.get()))));
        for (boolean caseSensitive : new boolean[] {false, true}) {
            for (String predicate :
                    new String[] {
                        "info.name IS NULL",
                        "INFO.name IS NULL",
                        "t.info.name IS NULL",
                        "test.events.info.name IS NULL"
                    }) {
                Delete delete = (Delete) CCJSqlParserUtil.parse("DELETE FROM t WHERE " + predicate);
                Assertions.assertThrows(
                        IllegalArgumentException.class,
                        () -> ExpressionUtils.convert(delete.getWhere(), schema, caseSensitive),
                        predicate + ", case_sensitive=" + caseSensitive);
            }
            // A plain table qualifier still binds the top-level field.
            Delete qualifiedDelete =
                    (Delete) CCJSqlParserUtil.parse("DELETE FROM t WHERE t.name IS NULL");
            assertEquals(
                    Expressions.isNull("name").toString(),
                    ExpressionUtils.convert(qualifiedDelete.getWhere(), schema, caseSensitive)
                            .toString());
        }
    }

    @Test
    void testNamespaceTableQualifierIsStrippedBeforeResolving() throws Exception {
        // The full DELETE target prefix (namespace.table) must be dropped
        // before the field path is resolved, in both case modes.
        Schema schema =
                new Schema(
                        Types.NestedField.optional(1, "TRADEDATE", Types.IntegerType.get()),
                        Types.NestedField.optional(
                                2,
                                "info",
                                Types.StructType.of(
                                        Types.NestedField.optional(
                                                3, "Name", Types.StringType.get()))));
        Delete delete =
                (Delete)
                        CCJSqlParserUtil.parse(
                                "DELETE FROM test.events WHERE test.events.tradedate >= 20170101"
                                        + " AND test.events.tradedate <= 20170131");
        assertEquals(
                Expressions.and(
                                Expressions.greaterThanOrEqual("TRADEDATE", 20170101L),
                                Expressions.lessThanOrEqual("TRADEDATE", 20170131L))
                        .toString(),
                ExpressionUtils.convert(delete.getWhere(), schema, false).toString());
        Delete exactDelete =
                (Delete)
                        CCJSqlParserUtil.parse(
                                "DELETE FROM test.events WHERE test.events.TRADEDATE = 20170101"
                                        + " AND test.events.info.Name = '1'");
        assertEquals(
                Expressions.and(
                                Expressions.equal("TRADEDATE", 20170101L),
                                Expressions.equal("info.Name", "1"))
                        .toString(),
                ExpressionUtils.convert(exactDelete.getWhere(), schema, true).toString());
    }

    @Test
    void testDeleteTargetMatchingColumnNameIsStrippedFirst() throws Exception {
        // Table test.object_id with columns OBJECT_ID/TRADEDATE: the fully
        // qualified reference must not be read as a nested path under the
        // OBJECT_ID column.
        Schema schema =
                new Schema(
                        Types.NestedField.optional(1, "OBJECT_ID", Types.StringType.get()),
                        Types.NestedField.optional(2, "TRADEDATE", Types.IntegerType.get()));
        for (String predicate :
                new String[] {
                    "test.object_id.TRADEDATE >= 20170101",
                    "test.object_id.tradedate >= 20170101",
                    "object_id.TRADEDATE >= 20170101",
                    "object_id.tradedate >= 20170101"
                }) {
            Delete delete =
                    (Delete) CCJSqlParserUtil.parse("DELETE FROM test.object_id WHERE " + predicate);
            assertEquals(
                    Expressions.greaterThanOrEqual("TRADEDATE", 20170101L).toString(),
                    ExpressionUtils.convert(
                                    delete.getWhere(),
                                    schema,
                                    false,
                                    delete.getTable().getFullyQualifiedName())
                            .toString(),
                    predicate);
        }
        Delete exactDelete =
                (Delete)
                        CCJSqlParserUtil.parse(
                                "DELETE FROM test.object_id WHERE test.object_id.TRADEDATE"
                                        + " >= 20170101");
        assertEquals(
                Expressions.greaterThanOrEqual("TRADEDATE", 20170101L).toString(),
                ExpressionUtils.convert(
                                exactDelete.getWhere(),
                                schema,
                                true,
                                exactDelete.getTable().getFullyQualifiedName())
                        .toString());
        // A struct column named like the table keeps binding as a nested
        // reference instead of being stripped as a table qualifier.
        Schema structSchema =
                new Schema(
                        Types.NestedField.optional(
                                1,
                                "object_id",
                                Types.StructType.of(
                                        Types.NestedField.optional(
                                                3, "TRADEDATE", Types.IntegerType.get()))),
                        Types.NestedField.optional(2, "TRADEDATE", Types.IntegerType.get()));
        Delete structDelete =
                (Delete)
                        CCJSqlParserUtil.parse(
                                "DELETE FROM test.object_id WHERE object_id.TRADEDATE"
                                        + " >= 20170101");
        assertEquals(
                Expressions.greaterThanOrEqual("object_id.TRADEDATE", 20170101L).toString(),
                ExpressionUtils.convert(
                                structDelete.getWhere(),
                                structSchema,
                                false,
                                structDelete.getTable().getFullyQualifiedName())
                        .toString());
    }

    @Test
    void testUnresolvedReferencesEmitLeafName() throws Exception {
        // Source query pushdown converts with a null schema: a table-qualified
        // column must keep emitting its leaf name, as before, so Iceberg binds
        // it instead of reading t.tradedate as a nested path.
        assertEquals(
                Expressions.greaterThanOrEqual("tradedate", 20170101L).toString(),
                ExpressionUtils.parseWhereClauseToIcebergExpression(
                                "select * from t where t.tradedate >= 20170101")
                        .toString());
        // With a schema, an unknown qualified column is likewise emitted by
        // leaf name for Iceberg's binder to reject.
        Schema schema =
                new Schema(Types.NestedField.optional(1, "TRADEDATE", Types.IntegerType.get()));
        Delete delete = (Delete) CCJSqlParserUtil.parse("DELETE FROM t WHERE t.unknown_col = 1");
        assertEquals(
                Expressions.equal("unknown_col", 1).toString(),
                ExpressionUtils.convert(delete.getWhere(), schema, false).toString());
    }

    private Expression timestampExpression(String predicate, boolean withZone) throws Exception {
        Delete delete = (Delete) CCJSqlParserUtil.parse("DELETE FROM events WHERE " + predicate);
        Schema schema =
                new Schema(
                        Types.NestedField.optional(
                                1,
                                "event_time",
                                withZone
                                        ? Types.TimestampType.withZone()
                                        : Types.TimestampType.withoutZone()));
        return ExpressionUtils.convert(delete.getWhere(), schema);
    }

    @Test
    public void testSqlToExpression() throws JSQLParserException {
        String sql = "delete from test.a where id = 1";

        Expression expression = ExpressionUtils.convertDeleteSQL(sql);
        Assertions.assertEquals(Expressions.equal("id", 1).toString(), expression.toString());

        sql = "delete from test.a where id != 1";
        expression = ExpressionUtils.convertDeleteSQL(sql);

        Assertions.assertEquals(Expressions.notEqual("id", 1).toString(), expression.toString());

        sql = "delete from test.a where id > 1";
        expression = ExpressionUtils.convertDeleteSQL(sql);

        Assertions.assertEquals(Expressions.greaterThan("id", 1).toString(), expression.toString());

        sql = "delete from test.a where id >= 1";
        expression = ExpressionUtils.convertDeleteSQL(sql);

        Assertions.assertEquals(
                Expressions.greaterThanOrEqual("id", 1).toString(), expression.toString());

        sql = "delete from test.a where id < 1";
        expression = ExpressionUtils.convertDeleteSQL(sql);

        Assertions.assertEquals(Expressions.lessThan("id", 1).toString(), expression.toString());

        sql = "delete from test.a where id <= 1";
        expression = ExpressionUtils.convertDeleteSQL(sql);

        Assertions.assertEquals(
                Expressions.lessThanOrEqual("id", 1).toString(), expression.toString());

        sql = "delete from test.a where id is null";
        expression = ExpressionUtils.convertDeleteSQL(sql);

        Assertions.assertEquals(Expressions.isNull("id").toString(), expression.toString());

        sql = "delete from test.a where id is not null";
        expression = ExpressionUtils.convertDeleteSQL(sql);

        Assertions.assertEquals(Expressions.notNull("id").toString(), expression.toString());

        sql = "delete from test.a where id in (1,2,3)";
        expression = ExpressionUtils.convertDeleteSQL(sql);

        Assertions.assertEquals(Expressions.in("id", 1, 2, 3).toString(), expression.toString());

        sql = "delete from test.a where id not in (1,2,3)";
        expression = ExpressionUtils.convertDeleteSQL(sql);

        Assertions.assertEquals(Expressions.notIn("id", 1, 2, 3).toString(), expression.toString());

        sql = "delete from test.a where id is true";
        expression = ExpressionUtils.convertDeleteSQL(sql);

        Assertions.assertEquals(Expressions.equal("id", true).toString(), expression.toString());

        sql = "delete from test.a where id = 1 and name = a or (age >=1 and age < 1)";
        expression = ExpressionUtils.convertDeleteSQL(sql);

        Assertions.assertEquals(
                Expressions.or(
                                Expressions.and(
                                        Expressions.equal("id", 1), Expressions.equal("name", "a")),
                                Expressions.and(
                                        Expressions.greaterThanOrEqual("age", 1),
                                        Expressions.lessThan("age", 1)))
                        .toString(),
                expression.toString());

        sql = "delete from test.a where id = 'a'";
        expression = ExpressionUtils.convertDeleteSQL(sql);

        Assertions.assertEquals(Expressions.equal("id", "a").toString(), expression.toString());

        sql =
                "delete from test.a where f1 = '2024-01-01' and f2 = '12:00:00.001' and f3 = '2024-01-01 12:00:00.001'";
        Statement statement = CCJSqlParserUtil.parse(sql);
        Delete delete = (Delete) statement;
        Schema schema =
                new Schema(
                        Types.NestedField.optional(1, "f1", Types.DateType.get()),
                        Types.NestedField.optional(2, "f2", Types.TimeType.get()),
                        Types.NestedField.optional(3, "f3", Types.TimestampType.withoutZone()));
        expression = ExpressionUtils.convert(delete.getWhere(), schema);

        Assertions.assertEquals(
                Expressions.and(
                                Expressions.equal("f1", 19723),
                                Expressions.equal("f2", 43200001000L),
                                Expressions.equal("f3", 1704110400001000L))
                        .toString(),
                expression.toString());
    }

    @Test
    public void testSimpleConditions() throws Exception {
        // test integer comparison
        String whereClause1 = "SELECT * FROM t WHERE  age = 30";
        Expression expr1 = ExpressionUtils.parseWhereClauseToIcebergExpression(whereClause1);
        assertEquals(Expressions.equal("age", 30).toString(), expr1.toString());

        // test string comparison
        String whereClause2 = "SELECT * FROM t WHERE name = 'John'";
        Expression expr2 = ExpressionUtils.parseWhereClauseToIcebergExpression(whereClause2);
        assertEquals(Expressions.equal("name", "John").toString(), expr2.toString());

        // test float comparison
        String whereClause3 = "SELECT * FROM t WHERE salary > 50000.5";
        Expression expr3 = ExpressionUtils.parseWhereClauseToIcebergExpression(whereClause3);
        assertEquals(Expressions.greaterThan("salary", 50000.5).toString(), expr3.toString());

        // test boolean comparison
        String whereClause4 = "SELECT * FROM t WHERE is_active is true";
        Expression expr4 = ExpressionUtils.parseWhereClauseToIcebergExpression(whereClause4);
        assertEquals(Expressions.equal("is_active", true).toString(), expr4.toString());
    }

    @Test
    public void testLogicalCombinations() throws Exception {
        // test AND
        String whereClause1 = "SELECT * FROM t WHERE age > 30 AND name = 'John'";
        Expression expr1 = ExpressionUtils.parseWhereClauseToIcebergExpression(whereClause1);
        assertEquals(
                Expressions.and(
                                Expressions.greaterThan("age", 30),
                                Expressions.equal("name", "John"))
                        .toString(),
                expr1.toString());

        // OR
        String whereClause2 = "SELECT * FROM t WHERE salary < 50000 OR is_active is true";
        Expression expr2 = ExpressionUtils.parseWhereClauseToIcebergExpression(whereClause2);
        assertEquals(
                Expressions.or(
                                Expressions.lessThan("salary", 50000),
                                Expressions.equal("is_active", true))
                        .toString(),
                expr2.toString());

        // test combination of AND and OR
        String whereClause3 =
                "SELECT * FROM t WHERE (age > 30 AND name = 'John') OR salary < 50000";
        Expression expr3 = ExpressionUtils.parseWhereClauseToIcebergExpression(whereClause3);
        assertEquals(
                Expressions.or(
                                Expressions.and(
                                        Expressions.greaterThan("age", 30),
                                        Expressions.equal("name", "John")),
                                Expressions.lessThan("salary", 50000))
                        .toString(),
                expr3.toString());
    }

    @Test
    public void testComplexNestedExpressions() throws Exception {
        // test nested AND and OR
        String whereClause1 =
                "SELECT * FROM t WHERE ((age > 30 AND name = 'John') OR salary < 50000) AND is_active is true";
        Expression expr1 = ExpressionUtils.parseWhereClauseToIcebergExpression(whereClause1);
        assertEquals(
                Expressions.and(
                                Expressions.or(
                                        Expressions.and(
                                                Expressions.greaterThan("age", 30),
                                                Expressions.equal("name", "John")),
                                        Expressions.lessThan("salary", 50000)),
                                Expressions.equal("is_active", true))
                        .toString(),
                expr1.toString());

        // test nested AND and OR with multiple levels
        String whereClause2 =
                "SELECT * FROM t WHERE age > 30 AND (name = 'John' OR (salary < 50000 AND is_active is true))";
        Expression expr2 = ExpressionUtils.parseWhereClauseToIcebergExpression(whereClause2);
        assertEquals(
                Expressions.and(
                                Expressions.greaterThan("age", 30),
                                Expressions.or(
                                        Expressions.equal("name", "John"),
                                        Expressions.and(
                                                Expressions.lessThan("salary", 50000),
                                                Expressions.equal("is_active", true))))
                        .toString(),
                expr2.toString());
    }

    @Test
    public void testSpecialScenarios() throws Exception {
        // IS NULL
        String whereClause1 = "SELECT * FROM t WHERE name IS NULL";
        Expression expr1 = ExpressionUtils.parseWhereClauseToIcebergExpression(whereClause1);
        assertEquals(Expressions.isNull("name").toString(), expr1.toString());

        // IS NOT NULL
        String whereClause2 = "SELECT * FROM t WHERE name IS NOT NULL";
        Expression expr2 = ExpressionUtils.parseWhereClauseToIcebergExpression(whereClause2);
        assertEquals(Expressions.notNull("name").toString(), expr2.toString());

        // NOT
        String whereClause3 = "SELECT * FROM t WHERE NOT (age > 30)";
        Expression expr3 = ExpressionUtils.parseWhereClauseToIcebergExpression(whereClause3);
        assertEquals(
                Expressions.not(Expressions.greaterThan("age", 30)).toString(), expr3.toString());

        // IN
        String whereClause4 = "SELECT * FROM t WHERE age IN (30, 40, 50)";
        Expression expr4 = ExpressionUtils.parseWhereClauseToIcebergExpression(whereClause4);
        assertEquals(Expressions.in("age", new Object[] {30, 40, 50}).toString(), expr4.toString());

        // start with
        String whereClause5 = "SELECT * FROM t WHERE name LIKE 'John%'";
        Expression expr5 = ExpressionUtils.parseWhereClauseToIcebergExpression(whereClause5);
        assertEquals(Expressions.startsWith("name", "John%").toString(), expr5.toString());
    }

    @Test
    void parseSelectColumns() {
        String sql = "SELECT id, name, age FROM test.a";
        List<String> columns = ExpressionUtils.parseSelectColumns(sql);
        assertEquals(3, columns.size());
        assertEquals("id", columns.get(0));
        assertEquals("name", columns.get(1));
        assertEquals("age", columns.get(2));

        sql = "SELECT * FROM test.a";
        columns = ExpressionUtils.parseSelectColumns(sql);
        assertEquals(1, columns.size());
        assertEquals("*", columns.get(0));
    }
}
