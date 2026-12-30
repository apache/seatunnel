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

import org.apache.seatunnel.shade.org.apache.commons.lang3.StringUtils;

import org.apache.commons.collections.CollectionUtils;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.DateTimeUtil;

import lombok.SneakyThrows;
import net.sf.jsqlparser.JSQLParserException;
import net.sf.jsqlparser.expression.DoubleValue;
import net.sf.jsqlparser.expression.LongValue;
import net.sf.jsqlparser.expression.NotExpression;
import net.sf.jsqlparser.expression.Parenthesis;
import net.sf.jsqlparser.expression.StringValue;
import net.sf.jsqlparser.expression.operators.conditional.AndExpression;
import net.sf.jsqlparser.expression.operators.conditional.OrExpression;
import net.sf.jsqlparser.expression.operators.relational.EqualsTo;
import net.sf.jsqlparser.expression.operators.relational.ExpressionList;
import net.sf.jsqlparser.expression.operators.relational.GreaterThan;
import net.sf.jsqlparser.expression.operators.relational.GreaterThanEquals;
import net.sf.jsqlparser.expression.operators.relational.InExpression;
import net.sf.jsqlparser.expression.operators.relational.IsBooleanExpression;
import net.sf.jsqlparser.expression.operators.relational.IsNullExpression;
import net.sf.jsqlparser.expression.operators.relational.LikeExpression;
import net.sf.jsqlparser.expression.operators.relational.MinorThan;
import net.sf.jsqlparser.expression.operators.relational.MinorThanEquals;
import net.sf.jsqlparser.expression.operators.relational.NotEqualsTo;
import net.sf.jsqlparser.parser.CCJSqlParserUtil;
import net.sf.jsqlparser.schema.Column;
import net.sf.jsqlparser.statement.Statement;
import net.sf.jsqlparser.statement.delete.Delete;
import net.sf.jsqlparser.statement.select.PlainSelect;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.temporal.ChronoField;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

import static java.time.format.DateTimeFormatter.ISO_LOCAL_DATE;
import static java.time.format.DateTimeFormatter.ISO_LOCAL_TIME;

public class ExpressionUtils {
    private static final DateTimeFormatter LOCAL_DATE_TIME_FORMATTER =
            new DateTimeFormatterBuilder()
                    .parseCaseInsensitive()
                    .append(ISO_LOCAL_DATE)
                    .appendLiteral(' ')
                    .append(ISO_LOCAL_TIME)
                    .toFormatter();

    private static final DateTimeFormatter OFFSET_DATE_TIME_FORMATTER =
            new DateTimeFormatterBuilder()
                    .append(LOCAL_DATE_TIME_FORMATTER)
                    .optionalStart()
                    .appendOffsetId()
                    .optionalEnd()
                    .parseDefaulting(ChronoField.OFFSET_SECONDS, 0)
                    .toFormatter();

    public static List<String> parseSelectColumns(String selectQuery) {
        if (StringUtils.isNotBlank(selectQuery)) {
            try {
                Statement statement = CCJSqlParserUtil.parse(selectQuery);
                PlainSelect select = (PlainSelect) statement;
                if (CollectionUtils.isNotEmpty(select.getSelectItems())) {
                    return select.getSelectItems().stream()
                            .map(selectItem -> selectItem.toString())
                            .collect(Collectors.toList());
                }
            } catch (JSQLParserException e) {
                throw new RuntimeException("Failed to parse select columns: " + e.getMessage());
            }
        }
        return new ArrayList<>();
    }

    public static Expression parseWhereClauseToIcebergExpression(String selectQuery)
            throws JSQLParserException {
        // use the JsqlParser to parse the where clause
        Statement statement = CCJSqlParserUtil.parse(selectQuery);
        PlainSelect select = (PlainSelect) statement;
        return convert(select.getWhere(), null);
    }

    public static Expression convertDeleteSQL(String sql) throws JSQLParserException {
        Statement statement = CCJSqlParserUtil.parse(sql);
        Delete delete = (Delete) statement;
        return convert(delete.getWhere(), null);
    }

    public static Expression convert(net.sf.jsqlparser.expression.Expression condition) {
        return convert(condition, null);
    }

    public static Expression convert(
            net.sf.jsqlparser.expression.Expression condition, org.apache.iceberg.Schema schema) {
        return convert(condition, schema, false);
    }

    public static Expression convert(
            net.sf.jsqlparser.expression.Expression condition,
            org.apache.iceberg.Schema schema,
            boolean caseSensitive) {
        return convert(condition, schema, caseSensitive, null);
    }

    /**
     * @param deleteTarget fully qualified name of the DELETE target table (for example {@code
     *     test.object_id}), or {@code null} when unknown. A predicate reference that starts with
     *     this exact prefix has it stripped before the remaining field path is resolved, so a
     *     table whose name matches a column (table {@code test.object_id}, column {@code
     *     OBJECT_ID}) is not misread as a nested field path.
     */
    public static Expression convert(
            net.sf.jsqlparser.expression.Expression condition,
            org.apache.iceberg.Schema schema,
            boolean caseSensitive,
            String deleteTarget) {
        if (condition == null) {
            return Expressions.alwaysTrue();
        }

        if (condition instanceof AndExpression) {
            return Expressions.and(
                    convert(
                            ((AndExpression) condition).getLeftExpression(),
                            schema,
                            caseSensitive,
                            deleteTarget),
                    convert(
                            ((AndExpression) condition).getRightExpression(),
                            schema,
                            caseSensitive,
                            deleteTarget));
        }
        if (condition instanceof OrExpression) {
            return Expressions.or(
                    convert(
                            ((OrExpression) condition).getLeftExpression(),
                            schema,
                            caseSensitive,
                            deleteTarget),
                    convert(
                            ((OrExpression) condition).getRightExpression(),
                            schema,
                            caseSensitive,
                            deleteTarget));
        }
        if (condition instanceof Parenthesis) {
            return convert(
                    ((Parenthesis) condition).getExpression(),
                    schema,
                    caseSensitive,
                    deleteTarget);
        }

        if (condition instanceof EqualsTo) {
            EqualsTo equalsTo = (EqualsTo) condition;
            Column column = (Column) equalsTo.getLeftExpression();
            Object value =
                    schema == null
                            ? convertValueExpression(equalsTo.getRightExpression())
                            : convertValueExpression(
                                    equalsTo.getRightExpression(),
                                    resolveField(
                                            schema,
                                            qualifiedName(column),
                                            caseSensitive,
                                            deleteTarget));
            return Expressions.equal(
                    resolveColumnName(schema, column, caseSensitive, deleteTarget), value);
        }
        if (condition instanceof NotEqualsTo) {
            NotEqualsTo notEqualsTo = (NotEqualsTo) condition;
            Column column = (Column) notEqualsTo.getLeftExpression();
            Object value =
                    schema == null
                            ? convertValueExpression(notEqualsTo.getRightExpression())
                            : convertValueExpression(
                                    notEqualsTo.getRightExpression(),
                                    resolveField(
                                            schema,
                                            qualifiedName(column),
                                            caseSensitive,
                                            deleteTarget));
            return Expressions.notEqual(
                    resolveColumnName(schema, column, caseSensitive, deleteTarget), value);
        }
        if (condition instanceof NotExpression) {
            NotExpression expr = (NotExpression) condition;
            return Expressions.not(
                    convert(expr.getExpression(), schema, caseSensitive, deleteTarget));
        }
        if (condition instanceof GreaterThan) {
            GreaterThan greaterThan = (GreaterThan) condition;
            Column column = (Column) greaterThan.getLeftExpression();
            Object value =
                    schema == null
                            ? convertValueExpression(greaterThan.getRightExpression())
                            : convertValueExpression(
                                    greaterThan.getRightExpression(),
                                    resolveField(
                                            schema,
                                            qualifiedName(column),
                                            caseSensitive,
                                            deleteTarget));
            return Expressions.greaterThan(
                    resolveColumnName(schema, column, caseSensitive, deleteTarget), value);
        }
        if (condition instanceof GreaterThanEquals) {
            GreaterThanEquals greaterThanEquals = (GreaterThanEquals) condition;
            Column column = (Column) greaterThanEquals.getLeftExpression();
            Object value =
                    schema == null
                            ? convertValueExpression(greaterThanEquals.getRightExpression())
                            : convertValueExpression(
                                    greaterThanEquals.getRightExpression(),
                                    resolveField(
                                            schema,
                                            qualifiedName(column),
                                            caseSensitive,
                                            deleteTarget));
            return Expressions.greaterThanOrEqual(
                    resolveColumnName(schema, column, caseSensitive, deleteTarget), value);
        }
        if (condition instanceof MinorThan) {
            MinorThan minorThan = (MinorThan) condition;
            Column column = (Column) minorThan.getLeftExpression();
            Object value =
                    schema == null
                            ? convertValueExpression(minorThan.getRightExpression())
                            : convertValueExpression(
                                    minorThan.getRightExpression(),
                                    resolveField(
                                            schema,
                                            qualifiedName(column),
                                            caseSensitive,
                                            deleteTarget));
            return Expressions.lessThan(
                    resolveColumnName(schema, column, caseSensitive, deleteTarget), value);
        }
        if (condition instanceof MinorThanEquals) {
            MinorThanEquals minorThanEquals = (MinorThanEquals) condition;
            Column column = (Column) minorThanEquals.getLeftExpression();
            Object value =
                    schema == null
                            ? convertValueExpression(minorThanEquals.getRightExpression())
                            : convertValueExpression(
                                    minorThanEquals.getRightExpression(),
                                    resolveField(
                                            schema,
                                            qualifiedName(column),
                                            caseSensitive,
                                            deleteTarget));
            return Expressions.lessThanOrEqual(
                    resolveColumnName(schema, column, caseSensitive, deleteTarget), value);
        }
        if (condition instanceof IsNullExpression) {
            IsNullExpression isNullExpression = (IsNullExpression) condition;
            Column column = (Column) isNullExpression.getLeftExpression();
            if (isNullExpression.isNot()) {
                return Expressions.notNull(
                        resolveColumnName(schema, column, caseSensitive, deleteTarget));
            }
            return Expressions.isNull(
                        resolveColumnName(schema, column, caseSensitive, deleteTarget));
        }
        if (condition instanceof InExpression) {
            InExpression inExpression = (InExpression) condition;
            Column column = (Column) inExpression.getLeftExpression();
            ExpressionList<net.sf.jsqlparser.expression.Expression> itemsList =
                    (ExpressionList) inExpression.getRightExpression();
            List<Object> values =
                    itemsList.getExpressions().stream()
                            .map(
                                    e ->
                                            schema == null
                                                    ? convertValueExpression(e)
                                                    : convertValueExpression(
                                                            e,
                                                            resolveField(
                                                                    schema,
                                                                    qualifiedName(column),
                                                                    caseSensitive,
                                                                    deleteTarget)))
                            .collect(Collectors.toList());
            if (inExpression.isNot()) {
                return Expressions.notIn(
                        resolveColumnName(schema, column, caseSensitive, deleteTarget), values);
            }
            return Expressions.in(
                        resolveColumnName(schema, column, caseSensitive, deleteTarget), values);
        }
        if (condition instanceof IsBooleanExpression) {
            IsBooleanExpression booleanExpression = (IsBooleanExpression) condition;
            Column column = (Column) booleanExpression.getLeftExpression();
            if (booleanExpression.isNot()) {
                return Expressions.notEqual(
                        resolveColumnName(schema, column, caseSensitive, deleteTarget),
                        booleanExpression.isTrue());
            }
            return Expressions.equal(
                    resolveColumnName(schema, column, caseSensitive, deleteTarget),
                    booleanExpression.isTrue());
        }
        if (condition instanceof LikeExpression) {
            LikeExpression expr = (LikeExpression) condition;
            String columnName =
                    resolveColumnName(
                            schema,
                            (Column) expr.getLeftExpression(),
                            caseSensitive,
                            deleteTarget);
            String value = ((StringValue) expr.getRightExpression()).getValue();
            LikeExpression.KeyWord keyWord = expr.getLikeKeyWord();
            if (keyWord == LikeExpression.KeyWord.LIKE) {
                return Expressions.startsWith(columnName, value);
            } else {
                throw new UnsupportedOperationException("Unsupported like keyword: " + keyWord);
            }
        }

        throw new UnsupportedOperationException(
                "Unsupported condition: " + condition.getClass().getName());
    }

    /**
     * Resolves a predicate reference to the single schema field it binds to.
     *
     * <p>An exact (case-sensitive) match always wins. With {@code caseSensitive=false}, a reference
     * that matches more than one field at any path segment is ambiguous and rejected with {@link
     * IllegalArgumentException} instead of silently binding to the first match, so a delete filter
     * can never target a different column than intended. Qualified nested references (for example
     * {@code info.name}) resolve segment by segment and keep their full canonical path; a leading
     * qualifier that matches no schema field even ignoring case is treated as a table qualifier and
     * dropped, segment by segment, so a namespace.table prefix (test.events.tradedate) is
     * stripped in full before the field path is resolved. Unresolved references return
     * {@code null} here; {@link #resolveColumnName} then
     * rejects unresolved nested references outright and emits other unresolved names by their leaf
     * name, leaving those for Iceberg's binder to reject.
     */
    private static Types.NestedField resolveField(
            org.apache.iceberg.Schema schema,
            String columnName,
            boolean caseSensitive,
            String deleteTarget) {
        if (schema == null || columnName == null) {
            return null;
        }
        // Match the known DELETE target first: when the table name itself
        // matches a column (table test.object_id, column OBJECT_ID), the
        // reference test.object_id.TRADEDATE would otherwise be read as a
        // nested path under that column and never resolve.
        String stripped = stripDeleteTarget(columnName, deleteTarget, caseSensitive);
        if (stripped != null) {
            Types.NestedField field = resolveField(schema, stripped, caseSensitive, null);
            if (field != null) {
                return field;
            }
        }
        // The predicate may also use only the table segment of the target as
        // its qualifier (object_id.TRADEDATE for DELETE FROM
        // test.object_id). Recognize it when the same-named column is a
        // scalar, so it cannot be a nested path; a struct column of that
        // name keeps binding as a nested reference.
        String tableQualified =
                stripTableOnlyQualifier(schema, columnName, deleteTarget, caseSensitive);
        if (tableQualified != null) {
            Types.NestedField field = resolveField(schema, tableQualified, caseSensitive, null);
            if (field != null) {
                return field;
            }
        }
        Types.NestedField field = schema.findField(columnName);
        if (field != null) {
            return field;
        }
        String[] segments = columnName.split("\\.");
        while (true) {
            if (!caseSensitive) {
                field = resolveCaseInsensitive(schema, columnName, segments);
                if (field != null) {
                    return field;
                }
            }
            if (segments.length <= 1 || isTopLevelField(schema, segments[0])) {
                // Nothing left to strip, or the leading segment names a schema
                // field (for example the info struct in info.name): never strip
                // it, so an unresolved nested reference cannot degrade to a
                // same-named top-level field.
                return null;
            }
            // Leading qualifier that matches no schema field even ignoring
            // case: a table qualifier, or one segment of a namespace.table
            // prefix (for example test.events.tradedate). Strip it and retry
            // the remainder, so the full DELETE target prefix is dropped
            // before the field path is resolved.
            String remainder = columnName.substring(columnName.indexOf('.') + 1);
            field = schema.findField(remainder);
            if (field != null) {
                return field;
            }
            columnName = remainder;
            segments = remainder.split("\\.");
        }
    }

    private static Types.NestedField resolveCaseInsensitive(
            org.apache.iceberg.Schema schema, String columnName, String[] segments) {
        List<Types.NestedField> level = schema.columns();
        Types.NestedField resolved = null;
        for (String segment : segments) {
            List<Types.NestedField> matches = new ArrayList<>();
            for (Types.NestedField candidate : level) {
                if (candidate.name().equalsIgnoreCase(segment)) {
                    matches.add(candidate);
                }
            }
            if (matches.isEmpty()) {
                return null;
            }
            if (matches.size() > 1) {
                throw new IllegalArgumentException(
                        "Ambiguous column reference '"
                                + columnName
                                + "' with case_sensitive=false matches multiple schema fields: "
                                + matches.stream()
                                        .map(Types.NestedField::name)
                                        .collect(Collectors.joining(", ")));
            }
            resolved = matches.get(0);
            level =
                    resolved.type().isStructType()
                            ? resolved.type().asStructType().fields()
                            : new ArrayList<>();
        }
        return resolved;
    }

    private static String qualifiedName(Column column) {
        // Fully qualified so nested references (info.name) keep their path;
        // resolveField drops a leading table qualifier when present.
        return column.getFullyQualifiedName();
    }

    // A differently cased struct name must never be stripped as a table qualifier.
    private static boolean isTopLevelField(org.apache.iceberg.Schema schema, String name) {
        for (Types.NestedField column : schema.columns()) {
            if (column.name().equalsIgnoreCase(name)) {
                return true;
            }
        }
        return false;
    }

    // Returns the reference with the DELETE target prefix removed, or null
    // when the reference does not start with that exact prefix. Segment
    // comparison follows the case-sensitivity mode, and at least one field
    // segment must remain.
    private static String stripDeleteTarget(
            String columnName, String deleteTarget, boolean caseSensitive) {
        if (deleteTarget == null || deleteTarget.isEmpty()) {
            return null;
        }
        String[] targetSegments = deleteTarget.split("\\.");
        String[] segments = columnName.split("\\.");
        if (segments.length <= targetSegments.length) {
            return null;
        }
        for (int i = 0; i < targetSegments.length; i++) {
            boolean matches =
                    caseSensitive
                            ? segments[i].equals(targetSegments[i])
                            : segments[i].equalsIgnoreCase(targetSegments[i]);
            if (!matches) {
                return null;
            }
        }
        return String.join(
                ".",
                java.util.Arrays.copyOfRange(segments, targetSegments.length, segments.length));
    }

    // Returns the reference with a table-only qualifier removed, or null
    // when the leading segment is not the DELETE target's table segment, or
    // names a struct column (a genuine nested reference). At least one field
    // segment must remain.
    private static String stripTableOnlyQualifier(
            org.apache.iceberg.Schema schema,
            String columnName,
            String deleteTarget,
            boolean caseSensitive) {
        if (deleteTarget == null || deleteTarget.isEmpty()) {
            return null;
        }
        String[] targetSegments = deleteTarget.split("\\.");
        String tableSegment = targetSegments[targetSegments.length - 1];
        String[] segments = columnName.split("\\.");
        if (segments.length <= 1) {
            return null;
        }
        boolean matches =
                caseSensitive
                        ? segments[0].equals(tableSegment)
                        : segments[0].equalsIgnoreCase(tableSegment);
        if (!matches) {
            return null;
        }
        for (Types.NestedField column : schema.columns()) {
            if (column.name().equalsIgnoreCase(segments[0])
                    && column.type().isStructType()) {
                return null;
            }
        }
        return String.join(".", java.util.Arrays.copyOfRange(segments, 1, segments.length));
    }

    private static String resolveColumnName(
            org.apache.iceberg.Schema schema,
            Column column,
            boolean caseSensitive,
            String deleteTarget) {
        Types.NestedField field =
                resolveField(schema, qualifiedName(column), caseSensitive, deleteTarget);
        if (field == null) {
            String qualifiedName = qualifiedName(column);
            if (schema != null && isNestedSchemaReference(schema, qualifiedName)) {
                // The schema identifies a nested path (for example the info
                // struct in info.name) but the full path does not resolve.
                // Emitting the leaf name could silently bind a same-named
                // top-level field, so fail before any delete is created.
                throw new IllegalArgumentException(
                        "Unresolved nested column reference '"
                                + qualifiedName
                                + "' does not match any schema field");
            }
            // Other unresolved references emit the leaf name exactly as
            // before this change, so the source query pushdown (which
            // converts with a null schema) keeps binding table-qualified
            // columns such as t.tradedate, and unknown delete columns are
            // left for Iceberg's binder to reject by their leaf name.
            return column.getColumnName();
        }
        // Emit the field's full canonical path (for example info.Name), not
        // just its leaf name, so nested predicates keep binding to the same
        // field Iceberg resolved.
        String canonical = schema.findColumnName(field.fieldId());
        return canonical != null ? canonical : field.name();
    }

    private static boolean isNestedSchemaReference(
            org.apache.iceberg.Schema schema, String qualifiedName) {
        // A reference is nested when a schema field appears before the leaf
        // segment, allowing for a leading table qualifier (t.info.name).
        // Matching is case-insensitive even for case-sensitive deletes: a
        // differently-cased struct name (INFO.name) must not fall back to a
        // top-level leaf either. A qualifier alone (t.name) is not nested.
        String[] segments = qualifiedName.split("\\.");
        for (int i = 0; i < segments.length - 1; i++) {
            if (isTopLevelField(schema, segments[i])) {
                return true;
            }
        }
        return false;
    }

    @SneakyThrows
    private static Object convertValueExpression(
            net.sf.jsqlparser.expression.Expression valueExpression,
            Types.NestedField icebergColumn) {
        if (icebergColumn == null) {
            // Unresolved reference: convert the literal plainly and let
            // Iceberg's binder reject the unknown column.
            return convertValueExpression(valueExpression);
        }
        switch (icebergColumn.type().typeId()) {
            case DECIMAL:
                return new BigDecimal(valueExpression.toString());
            case DATE:
                if (valueExpression instanceof StringValue) {
                    LocalDate date =
                            LocalDate.parse(
                                    ((StringValue) valueExpression).getValue(), ISO_LOCAL_DATE);
                    return DateTimeUtil.daysFromDate(date);
                }
            case TIME:
                if (valueExpression instanceof StringValue) {
                    LocalTime time =
                            LocalTime.parse(
                                    ((StringValue) valueExpression).getValue(), ISO_LOCAL_TIME);
                    return DateTimeUtil.microsFromTime(time);
                }
            case TIMESTAMP:
                if (valueExpression instanceof StringValue) {
                    if (((Types.TimestampType) icebergColumn.type()).shouldAdjustToUTC()) {
                        return DateTimeUtil.microsFromTimestamptz(
                                OffsetDateTime.parse(
                                        ((StringValue) valueExpression).getValue(),
                                        OFFSET_DATE_TIME_FORMATTER));
                    }
                    LocalDateTime dateTime =
                            LocalDateTime.parse(
                                    ((StringValue) valueExpression).getValue(),
                                    LOCAL_DATE_TIME_FORMATTER);
                    return DateTimeUtil.microsFromTimestamp(dateTime);
                }
            default:
                return convertValueExpression(valueExpression);
        }
    }

    private static Object convertValueExpression(
            net.sf.jsqlparser.expression.Expression valueExpression) {
        if (valueExpression instanceof LongValue) {
            return ((LongValue) valueExpression).getValue();
        }
        if (valueExpression instanceof DoubleValue) {
            return ((DoubleValue) valueExpression).getValue();
        }
        if (valueExpression instanceof StringValue) {
            return ((StringValue) valueExpression).getValue();
        }
        return valueExpression.toString();
    }
}
