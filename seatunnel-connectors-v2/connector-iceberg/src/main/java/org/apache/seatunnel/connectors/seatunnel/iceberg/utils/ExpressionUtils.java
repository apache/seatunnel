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
        if (condition == null) {
            return Expressions.alwaysTrue();
        }

        if (condition instanceof AndExpression) {
            return Expressions.and(
                    convert(((AndExpression) condition).getLeftExpression(), schema, caseSensitive),
                    convert(
                            ((AndExpression) condition).getRightExpression(),
                            schema,
                            caseSensitive));
        }
        if (condition instanceof OrExpression) {
            return Expressions.or(
                    convert(((OrExpression) condition).getLeftExpression(), schema, caseSensitive),
                    convert(
                            ((OrExpression) condition).getRightExpression(),
                            schema,
                            caseSensitive));
        }
        if (condition instanceof Parenthesis) {
            return convert(((Parenthesis) condition).getExpression(), schema, caseSensitive);
        }

        if (condition instanceof EqualsTo) {
            EqualsTo equalsTo = (EqualsTo) condition;
            Column column = (Column) equalsTo.getLeftExpression();
            Object value =
                    schema == null
                            ? convertValueExpression(equalsTo.getRightExpression())
                            : convertValueExpression(
                                    equalsTo.getRightExpression(),
                                    resolveField(schema, column.getColumnName(), caseSensitive));
            return Expressions.equal(
                    resolveColumnName(schema, column.getColumnName(), caseSensitive), value);
        }
        if (condition instanceof NotEqualsTo) {
            NotEqualsTo notEqualsTo = (NotEqualsTo) condition;
            Column column = (Column) notEqualsTo.getLeftExpression();
            Object value =
                    schema == null
                            ? convertValueExpression(notEqualsTo.getRightExpression())
                            : convertValueExpression(
                                    notEqualsTo.getRightExpression(),
                                    resolveField(schema, column.getColumnName(), caseSensitive));
            return Expressions.notEqual(
                    resolveColumnName(schema, column.getColumnName(), caseSensitive), value);
        }
        if (condition instanceof NotExpression) {
            NotExpression expr = (NotExpression) condition;
            return Expressions.not(convert(expr.getExpression(), schema, caseSensitive));
        }
        if (condition instanceof GreaterThan) {
            GreaterThan greaterThan = (GreaterThan) condition;
            Column column = (Column) greaterThan.getLeftExpression();
            Object value =
                    schema == null
                            ? convertValueExpression(greaterThan.getRightExpression())
                            : convertValueExpression(
                                    greaterThan.getRightExpression(),
                                    resolveField(schema, column.getColumnName(), caseSensitive));
            return Expressions.greaterThan(
                    resolveColumnName(schema, column.getColumnName(), caseSensitive), value);
        }
        if (condition instanceof GreaterThanEquals) {
            GreaterThanEquals greaterThanEquals = (GreaterThanEquals) condition;
            Column column = (Column) greaterThanEquals.getLeftExpression();
            Object value =
                    schema == null
                            ? convertValueExpression(greaterThanEquals.getRightExpression())
                            : convertValueExpression(
                                    greaterThanEquals.getRightExpression(),
                                    resolveField(schema, column.getColumnName(), caseSensitive));
            return Expressions.greaterThanOrEqual(
                    resolveColumnName(schema, column.getColumnName(), caseSensitive), value);
        }
        if (condition instanceof MinorThan) {
            MinorThan minorThan = (MinorThan) condition;
            Column column = (Column) minorThan.getLeftExpression();
            Object value =
                    schema == null
                            ? convertValueExpression(minorThan.getRightExpression())
                            : convertValueExpression(
                                    minorThan.getRightExpression(),
                                    resolveField(schema, column.getColumnName(), caseSensitive));
            return Expressions.lessThan(
                    resolveColumnName(schema, column.getColumnName(), caseSensitive), value);
        }
        if (condition instanceof MinorThanEquals) {
            MinorThanEquals minorThanEquals = (MinorThanEquals) condition;
            Column column = (Column) minorThanEquals.getLeftExpression();
            Object value =
                    schema == null
                            ? convertValueExpression(minorThanEquals.getRightExpression())
                            : convertValueExpression(
                                    minorThanEquals.getRightExpression(),
                                    resolveField(schema, column.getColumnName(), caseSensitive));
            return Expressions.lessThanOrEqual(
                    resolveColumnName(schema, column.getColumnName(), caseSensitive), value);
        }
        if (condition instanceof IsNullExpression) {
            IsNullExpression isNullExpression = (IsNullExpression) condition;
            Column column = (Column) isNullExpression.getLeftExpression();
            if (isNullExpression.isNot()) {
                return Expressions.notNull(
                        resolveColumnName(schema, column.getColumnName(), caseSensitive));
            }
            return Expressions.isNull(
                    resolveColumnName(schema, column.getColumnName(), caseSensitive));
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
                                                                    column.getColumnName(),
                                                                    caseSensitive)))
                            .collect(Collectors.toList());
            if (inExpression.isNot()) {
                return Expressions.notIn(
                        resolveColumnName(schema, column.getColumnName(), caseSensitive), values);
            }
            return Expressions.in(
                    resolveColumnName(schema, column.getColumnName(), caseSensitive), values);
        }
        if (condition instanceof IsBooleanExpression) {
            IsBooleanExpression booleanExpression = (IsBooleanExpression) condition;
            Column column = (Column) booleanExpression.getLeftExpression();
            if (booleanExpression.isNot()) {
                return Expressions.notEqual(
                        resolveColumnName(
                                schema, column.getColumnName(), caseSensitive),
                        booleanExpression.isTrue());
            }
            return Expressions.equal(
                        resolveColumnName(schema, column.getColumnName(), caseSensitive),
                        booleanExpression.isTrue());
        }
        if (condition instanceof LikeExpression) {
            LikeExpression expr = (LikeExpression) condition;
            String columnName =
                    resolveColumnName(
                            schema,
                            ((Column) expr.getLeftExpression()).getColumnName(),
                            caseSensitive);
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

    private static Types.NestedField resolveField(
            org.apache.iceberg.Schema schema, String columnName, boolean caseSensitive) {
        if (schema == null) {
            return null;
        }
        Types.NestedField field = schema.findField(columnName);
        if (field != null || caseSensitive) {
            return field;
        }
        for (Types.NestedField column : schema.columns()) {
            if (column.name().equalsIgnoreCase(columnName)) {
                return column;
            }
        }
        return null;
    }

    private static String resolveColumnName(
            org.apache.iceberg.Schema schema, String columnName, boolean caseSensitive) {
        Types.NestedField field = resolveField(schema, columnName, caseSensitive);
        return field != null ? field.name() : columnName;
    }

    @SneakyThrows
    private static Object convertValueExpression(
            net.sf.jsqlparser.expression.Expression valueExpression,
            Types.NestedField icebergColumn) {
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
