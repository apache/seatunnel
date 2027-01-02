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

package org.apache.seatunnel.connectors.seatunnel.jdbc.source;

import org.apache.seatunnel.shade.org.apache.commons.lang3.StringUtils;
import org.apache.seatunnel.shade.org.apache.commons.lang3.tuple.Pair;

import org.apache.seatunnel.api.table.catalog.Column;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.type.DecimalType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.api.table.type.SqlType;
import org.apache.seatunnel.common.exception.CommonErrorCodeDeprecated;
import org.apache.seatunnel.connectors.seatunnel.jdbc.config.JdbcSourceConfig;
import org.apache.seatunnel.connectors.seatunnel.jdbc.exception.JdbcConnectorException;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.split.JdbcNumericBetweenParametersProvider;

import org.apache.commons.collections4.CollectionUtils;

import lombok.extern.slf4j.Slf4j;

import java.io.Serializable;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.MathContext;
import java.sql.Array;
import java.sql.Date;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Time;
import java.sql.Timestamp;
import java.time.DateTimeException;
import java.time.LocalDate;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;

import static org.apache.seatunnel.shade.com.google.common.base.Preconditions.checkArgument;

@Slf4j
public class FixedChunkSplitter extends ChunkSplitter {

    private static final BigDecimal MAX_DOUBLE = new BigDecimal(Double.MAX_VALUE);

    private final boolean useCharsetBasedStringSplitter =
            StringSplitMode.CHARSET_BASED.equals(config.getStringSplitMode());

    public FixedChunkSplitter(JdbcSourceConfig config) {
        super(config);
    }

    @Override
    protected Collection<JdbcSourceSplit> createSplits(
            JdbcSourceTable table, SeaTunnelRowType splitKey) throws SQLException {

        String splitKeyName = splitKey.getFieldNames()[0];
        SeaTunnelDataType splitKeyType = splitKey.getFieldType(0);
        if (splitKeyType instanceof DecimalType) {
            int scale = ((DecimalType) splitKeyType).getScale();
            if (scale != 0) {
                throw new JdbcConnectorException(
                        CommonErrorCodeDeprecated.ILLEGAL_ARGUMENT,
                        String.format(
                                "The current field is DecimalType containing decimals: %d Unable to support",
                                scale));
            }
        }
        if (SqlType.STRING.equals(splitKeyType.getSqlType())) {
            if (config.getStringSplitStrategy() == null) {
                log.info("useNewStringSplitter is {}", useCharsetBasedStringSplitter);
                if (useCharsetBasedStringSplitter) {
                    return getJdbcSourceStringSplits(table, splitKeyName, splitKeyType);
                } else {
                    return createStringColumnSplits(table, splitKeyName, splitKeyType);
                }
            }
            switch (resolveStringSplitStrategy(table, splitKeyName)) {
                case NONE:
                    return Collections.singletonList(createSingleSplit(table));
                case HASH:
                    return createStringColumnSplits(table, splitKeyName, splitKeyType);
                case RANGE:
                    if (config.getStringSplitStrategy() == StringSplitStrategy.AUTO) {
                        try {
                            return createStringRangeSplits(table, splitKeyName, splitKeyType);
                        } catch (Exception e) {
                            log.warn(
                                    "Range string split failed for table {}, fallback to {} split",
                                    table.getTablePath(),
                                    jdbcDialect.supportHashSplitter() ? "hash" : "single",
                                    e);
                            return jdbcDialect.supportHashSplitter()
                                    ? createStringColumnSplits(table, splitKeyName, splitKeyType)
                                    : Collections.singletonList(createSingleSplit(table));
                        }
                    }
                    return createStringRangeSplits(table, splitKeyName, splitKeyType);
                case AUTO:
                    throw new JdbcConnectorException(
                            CommonErrorCodeDeprecated.ILLEGAL_ARGUMENT,
                            "Unexpected string split strategy: " + config.getStringSplitStrategy());
                default:
                    throw new JdbcConnectorException(
                            CommonErrorCodeDeprecated.ILLEGAL_ARGUMENT,
                            "Unsupported string split strategy: "
                                    + config.getStringSplitStrategy());
            }
        }
        return getJdbcSourceSplits(table, splitKeyName, splitKeyType);
    }

    private Collection<JdbcSourceSplit> getJdbcSourceStringSplits(
            JdbcSourceTable table, String splitKeyName, SeaTunnelDataType splitKeyType)
            throws SQLException {
        String partitionStart = table.getPartitionStart();
        String partitionEnd = table.getPartitionEnd();
        if (partitionStart == null || partitionEnd == null) {
            Pair<String, String> range = findSplitStringColumnRange(table, splitKeyName);
            partitionStart = range.getLeft();
            partitionEnd = range.getRight();
        }
        if (partitionStart == null || partitionEnd == null) {
            JdbcSourceSplit split = createSingleSplit(table);
            return Collections.singletonList(split);
        }
        boolean paddingAtEnd = true;
        boolean isCaseInsensitive = false;
        String collationSequence =
                jdbcDialect.getCollationSequence(
                        getOrEstablishConnection(), config.getStringSplitModeCollate());
        if (collationSequence.matches(".*[aA][Aa].*")) {
            isCaseInsensitive = true;
            collationSequence = filterOutUppercase(collationSequence);
        }
        int radix = collationSequence.length() + 1;
        int maxLength = Math.max(partitionStart.length(), partitionEnd.length());
        BigInteger min =
                CollationBasedSplitter.encodeStringToNumericRange(
                        partitionStart,
                        maxLength,
                        paddingAtEnd,
                        isCaseInsensitive,
                        collationSequence,
                        radix);
        BigInteger max =
                CollationBasedSplitter.encodeStringToNumericRange(
                        partitionEnd,
                        maxLength,
                        paddingAtEnd,
                        isCaseInsensitive,
                        collationSequence,
                        radix);
        Collection<JdbcSourceSplit> numberColumnSplits =
                createNumberColumnSplits(
                        table,
                        splitKeyName,
                        splitKeyType,
                        new BigDecimal(min),
                        new BigDecimal(max));
        if (CollectionUtils.isNotEmpty(numberColumnSplits)) {
            List<JdbcSourceSplit> result = new ArrayList<>();
            int index = 0;
            for (JdbcSourceSplit jdbcSourceSplit : numberColumnSplits) {
                result.add(
                        new JdbcSourceSplit(
                                jdbcSourceSplit.getTablePath(),
                                jdbcSourceSplit.getSplitId(),
                                jdbcSourceSplit.getSplitQuery(),
                                jdbcSourceSplit.getSplitKeyName(),
                                jdbcSourceSplit.getSplitKeyType(),
                                index == 0
                                        ? partitionStart
                                        : CollationBasedSplitter.decodeNumericRangeToString(
                                                jdbcSourceSplit.getSplitStart().toString(),
                                                maxLength,
                                                radix,
                                                collationSequence),
                                index == numberColumnSplits.size() - 1
                                        ? partitionEnd
                                        : CollationBasedSplitter.decodeNumericRangeToString(
                                                jdbcSourceSplit.getSplitEnd().toString(),
                                                maxLength,
                                                radix,
                                                collationSequence)));
                index++;
            }
            return result;
        }
        return numberColumnSplits;
    }

    private Collection<JdbcSourceSplit> getJdbcSourceSplits(
            JdbcSourceTable table, String splitKeyName, SeaTunnelDataType splitKeyType)
            throws SQLException {
        BigDecimal partitionStart = parsePartitionBound(table.getPartitionStart(), splitKeyType);
        BigDecimal partitionEnd = parsePartitionBound(table.getPartitionEnd(), splitKeyType);
        if (partitionStart == null || partitionEnd == null) {
            Pair<BigDecimal, BigDecimal> range =
                    findSplitColumnRange(table, splitKeyName, splitKeyType);
            partitionStart = range.getLeft();
            partitionEnd = range.getRight();
        }
        if (partitionStart == null || partitionEnd == null) {
            JdbcSourceSplit split = createSingleSplit(table);
            return Collections.singletonList(split);
        }
        if (isFloatingPoint(splitKeyType)) {
            return createFloatingPointColumnSplits(
                    table, splitKeyName, splitKeyType, partitionStart, partitionEnd);
        }

        return createNumberColumnSplits(
                table, splitKeyName, splitKeyType, partitionStart, partitionEnd);
    }

    @Override
    protected PreparedStatement createSplitStatement(JdbcSourceSplit split, TableSchema schema)
            throws SQLException {
        if (isHashStringSplit(split)) {
            return createStringColumnSplitStatement(split);
        }
        if (split.getSplitStart() == null && split.getSplitEnd() == null) {
            return createSingleSplitStatement(split);
        }
        if (isStringRangeSplit(split)) {
            return createStringRangeSplitStatement(split);
        }

        return createNumberColumnSplitStatement(split);
    }

    private boolean isHashStringSplit(JdbcSourceSplit split) {
        return SqlType.STRING.equals(split.getSplitKeyType().getSqlType())
                && split.getSplitStart() instanceof Integer
                && split.getSplitEnd() == null;
    }

    private boolean isStringRangeSplit(JdbcSourceSplit split) {
        return config.getStringSplitStrategy() != null
                && SqlType.STRING.equals(split.getSplitKeyType().getSqlType())
                && (split.getSplitStart() instanceof String
                        || split.getSplitEnd() instanceof String);
    }

    private Collection<JdbcSourceSplit> createStringColumnSplits(
            JdbcSourceTable table, String splitKeyName, SeaTunnelDataType splitKeyType) {
        List<JdbcSourceSplit> splits = new ArrayList<>(table.getPartitionNumber());
        Column column =
                table.getCatalogTable().getTableSchema().getColumns().stream()
                        .filter(c -> c.getName().equals(splitKeyName))
                        .findAny()
                        .get();
        for (int i = 0; i < table.getPartitionNumber(); i++) {
            String splitQuery;
            if (StringUtils.isNotBlank(table.getQuery())) {
                splitQuery =
                        String.format(
                                "SELECT * FROM (%s) st_jdbc_splitter WHERE %s = ?",
                                applyUserWhereCondition(table.getQuery()),
                                jdbcDialect.hashModForField(
                                        column.getSourceType(),
                                        splitKeyName,
                                        table.getPartitionNumber()));
            } else {
                if (StringUtils.isNotBlank(config.getWhereConditionClause())) {
                    String userQuery =
                            String.format(
                                    "SELECT * FROM %s",
                                    jdbcDialect.tableIdentifier(table.getTablePath()));
                    splitQuery =
                            String.format(
                                    "SELECT * FROM (%s) st_jdbc_splitter WHERE %s = ?",
                                    applyUserWhereCondition(userQuery),
                                    jdbcDialect.hashModForField(
                                            column.getSourceType(),
                                            splitKeyName,
                                            table.getPartitionNumber()));
                } else {
                    splitQuery =
                            String.format(
                                    "SELECT * FROM %s WHERE %s = ?",
                                    jdbcDialect.tableIdentifier(table.getTablePath()),
                                    jdbcDialect.hashModForField(
                                            column.getSourceType(),
                                            splitKeyName,
                                            table.getPartitionNumber()));
                }
            }

            JdbcSourceSplit split =
                    new JdbcSourceSplit(
                            table.getTablePath(),
                            createSplitId(table.getTablePath(), i),
                            splitQuery,
                            splitKeyName,
                            splitKeyType,
                            i,
                            null);
            splits.add(split);
        }
        return splits;
    }

    private Collection<JdbcSourceSplit> createStringRangeSplits(
            JdbcSourceTable table, String splitKeyName, SeaTunnelDataType splitKeyType)
            throws SQLException {
        Pair<Object, Object> splitColumnRange = queryMinMax(table, splitKeyName);
        String min =
                splitColumnRange.getLeft() == null ? null : splitColumnRange.getLeft().toString();
        String max =
                splitColumnRange.getRight() == null ? null : splitColumnRange.getRight().toString();
        if (min == null || max == null || min.equals(max)) {
            return Collections.singletonList(createSingleSplit(table));
        }

        String[] rangeResult = AsciiStringRangeSplitter.split(min, max, table.getPartitionNumber());
        List<JdbcSourceSplit> splits = new ArrayList<>(rangeResult.length - 1);
        for (int i = 0; i < rangeResult.length - 1; i++) {
            splits.add(
                    new JdbcSourceSplit(
                            table.getTablePath(),
                            createSplitId(table.getTablePath(), i),
                            table.getQuery(),
                            splitKeyName,
                            splitKeyType,
                            i == 0 ? null : rangeResult[i],
                            i == rangeResult.length - 2 ? null : rangeResult[i + 1]));
        }
        return splits;
    }

    private PreparedStatement createStringColumnSplitStatement(JdbcSourceSplit split)
            throws SQLException {
        PreparedStatement statement = createPreparedStatement(split.getSplitQuery());
        statement.setInt(1, (Integer) split.getSplitStart());
        log.info("String column split - param[1]: {}", split.getSplitStart());
        return statement;
    }

    private PreparedStatement createStringRangeSplitStatement(JdbcSourceSplit split)
            throws SQLException {
        String splitKeyName = jdbcDialect.quoteIdentifier(split.getSplitKeyName());
        boolean isFirstSplit = split.getSplitStart() == null;
        boolean isLastSplit = split.getSplitEnd() == null;

        String condition;
        if (isFirstSplit) {
            condition = String.format("%s <= ? AND NOT (%s = ?)", splitKeyName, splitKeyName);
        } else if (isLastSplit) {
            condition = String.format("%s >= ?", splitKeyName);
        } else {
            condition =
                    String.format(
                            "%s >= ? AND NOT (%s = ?) AND %s <= ?",
                            splitKeyName, splitKeyName, splitKeyName);
        }

        String splitQuery;
        if (StringUtils.isNotBlank(split.getSplitQuery())) {
            splitQuery =
                    String.format(
                            "SELECT * FROM (%s) st_jdbc_splitter WHERE %s",
                            applyUserWhereCondition(split.getSplitQuery()), condition);
        } else if (StringUtils.isNotBlank(config.getWhereConditionClause())) {
            String userQuery =
                    String.format(
                            "SELECT * FROM %s", jdbcDialect.tableIdentifier(split.getTablePath()));
            splitQuery =
                    String.format(
                            "SELECT * FROM (%s) st_jdbc_splitter WHERE %s",
                            applyUserWhereCondition(userQuery), condition);
        } else {
            splitQuery =
                    String.format(
                            "SELECT * FROM %s WHERE %s",
                            jdbcDialect.tableIdentifier(split.getTablePath()), condition);
        }

        PreparedStatement statement = createPreparedStatement(splitQuery);
        if (isFirstSplit) {
            statement.setString(1, (String) split.getSplitEnd());
            statement.setString(2, (String) split.getSplitEnd());
        } else if (isLastSplit) {
            statement.setString(1, (String) split.getSplitStart());
        } else {
            statement.setString(1, (String) split.getSplitStart());
            statement.setString(2, (String) split.getSplitEnd());
            statement.setString(3, (String) split.getSplitEnd());
        }
        return statement;
    }

    private Collection<JdbcSourceSplit> createNumberColumnSplits(
            JdbcSourceTable table,
            String splitKeyName,
            SeaTunnelDataType splitKeyType,
            BigDecimal partitionStart,
            BigDecimal partitionEnd) {
        JdbcNumericBetweenParametersProvider jdbcNumericBetweenParametersProvider =
                new JdbcNumericBetweenParametersProvider(partitionStart, partitionEnd)
                        .ofBatchNum(table.getPartitionNumber());
        Serializable[][] parameterValues =
                jdbcNumericBetweenParametersProvider.getParameterValues();
        List<JdbcSourceSplit> splits = new ArrayList<>(table.getPartitionNumber());
        for (int i = 0; i < parameterValues.length; i++) {
            log.info(
                    "Number column split - params: [{}={}, {}={}]",
                    1,
                    parameterValues[i][0],
                    2,
                    parameterValues[i][1]);
            JdbcSourceSplit split =
                    new JdbcSourceSplit(
                            table.getTablePath(),
                            createSplitId(table.getTablePath(), i),
                            table.getQuery(),
                            splitKeyName,
                            splitKeyType,
                            convertSplitBoundary(splitKeyType, parameterValues[i][0]),
                            convertSplitBoundary(splitKeyType, parameterValues[i][1]));
            splits.add(split);
        }
        return splits;
    }

    private static boolean isFloatingPoint(SeaTunnelDataType splitKeyType) {
        return SqlType.DOUBLE.equals(splitKeyType.getSqlType())
                || SqlType.FLOAT.equals(splitKeyType.getSqlType());
    }

    /**
     * Splits a FLOAT or DOUBLE column into ranges that touch. Each split but the last excludes its
     * end, which is the start of the next one, so no value is skipped or read twice. The bounds are
     * bound as doubles, because some drivers reject a BigDecimal such as 1.0E+7.
     */
    private Collection<JdbcSourceSplit> createFloatingPointColumnSplits(
            JdbcSourceTable table,
            String splitKeyName,
            SeaTunnelDataType splitKeyType,
            BigDecimal partitionStart,
            BigDecimal partitionEnd) {
        checkArgument(
                partitionStart.compareTo(partitionEnd) <= 0,
                "partition_lower_bound must not be larger than partition_upper_bound");
        int partitionNumber = table.getPartitionNumber();
        checkArgument(partitionNumber > 0, "partition_num must be positive");
        if (exceedsDouble(partitionStart) || exceedsDouble(partitionEnd)) {
            // Configured bounds that a double cannot hold are used as they are
            return Collections.singletonList(
                    new JdbcSourceSplit(
                            table.getTablePath(),
                            createSplitId(table.getTablePath(), 0),
                            table.getQuery(),
                            splitKeyName,
                            splitKeyType,
                            partitionStart,
                            partitionEnd));
        }
        BigDecimal range = partitionEnd.subtract(partitionStart);
        List<JdbcSourceSplit> splits = new ArrayList<>(partitionNumber);
        double lastEnd = partitionEnd.doubleValue();
        double start = partitionStart.doubleValue();
        for (int i = 1; i <= partitionNumber; i++) {
            boolean lastSplit = i == partitionNumber;
            double end = lastEnd;
            if (!lastSplit) {
                end =
                        partitionStart
                                .add(
                                        range.multiply(BigDecimal.valueOf(i))
                                                .divide(
                                                        BigDecimal.valueOf(partitionNumber),
                                                        MathContext.DECIMAL128))
                                .doubleValue();
                if (end <= start || end >= lastEnd) {
                    // The range is too small for this many splits
                    continue;
                }
            }
            log.info("Floating point column split - start: {}, end: {}", start, end);
            splits.add(
                    new JdbcSourceSplit(
                            table.getTablePath(),
                            createSplitId(table.getTablePath(), splits.size()),
                            table.getQuery(),
                            splitKeyName,
                            splitKeyType,
                            start,
                            end,
                            !lastSplit));
            start = end;
        }
        return splits;
    }

    private PreparedStatement createNumberColumnSplitStatement(JdbcSourceSplit split)
            throws SQLException {
        String splitQuery;
        String endOperator = split.isSplitEndExclusive() ? "<" : "<=";
        String splitKeyName = jdbcDialect.quoteIdentifier(split.getSplitKeyName());
        if (StringUtils.isNotBlank(split.getSplitQuery())) {
            splitQuery =
                    String.format(
                            "SELECT * FROM (%s) st_jdbc_splitter WHERE %s >= ? AND %s %s ?",
                            applyUserWhereCondition(split.getSplitQuery()),
                            splitKeyName,
                            splitKeyName,
                            endOperator);
        } else {
            if (StringUtils.isNotBlank(config.getWhereConditionClause())) {
                String userQuery =
                        String.format(
                                "SELECT * FROM %s",
                                jdbcDialect.tableIdentifier(split.getTablePath()));
                splitQuery =
                        String.format(
                                "SELECT * FROM (%s) st_jdbc_splitter WHERE %s >= ? AND %s %s ?",
                                applyUserWhereCondition(userQuery),
                                splitKeyName,
                                splitKeyName,
                                endOperator);
            } else {
                splitQuery =
                        String.format(
                                "SELECT * FROM %s WHERE %s >= ? AND %s %s ?",
                                jdbcDialect.tableIdentifier(split.getTablePath()),
                                splitKeyName,
                                splitKeyName,
                                endOperator);
            }
        }
        PreparedStatement statement = createPreparedStatement(splitQuery);

        Object[] parameterValues = new Object[] {split.getSplitStart(), split.getSplitEnd()};
        for (int i = 0; i < parameterValues.length; i++) {
            Object param = parameterValues[i];
            if (param instanceof String) {
                statement.setString(i + 1, (String) param);
            } else if (param instanceof Long) {
                statement.setLong(i + 1, (Long) param);
            } else if (param instanceof Integer) {
                statement.setInt(i + 1, (Integer) param);
            } else if (param instanceof Double) {
                statement.setDouble(i + 1, (Double) param);
            } else if (param instanceof Boolean) {
                statement.setBoolean(i + 1, (Boolean) param);
            } else if (param instanceof Float) {
                statement.setFloat(i + 1, (Float) param);
            } else if (param instanceof BigDecimal) {
                statement.setBigDecimal(i + 1, (BigDecimal) param);
            } else if (param instanceof Byte) {
                statement.setByte(i + 1, (Byte) param);
            } else if (param instanceof Short) {
                statement.setShort(i + 1, (Short) param);
            } else if (param instanceof LocalDate) {
                statement.setDate(i + 1, Date.valueOf((LocalDate) param));
            } else if (param instanceof Date) {
                statement.setDate(i + 1, (Date) param);
            } else if (param instanceof Time) {
                statement.setTime(i + 1, (Time) param);
            } else if (param instanceof Timestamp) {
                statement.setTimestamp(i + 1, (Timestamp) param);
            } else if (param instanceof Array) {
                statement.setArray(i + 1, (Array) param);
            } else {
                // extends with other types if needed
                throw new JdbcConnectorException(
                        CommonErrorCodeDeprecated.UNSUPPORTED_DATA_TYPE,
                        "open() failed. Parameter "
                                + i
                                + " of type "
                                + param.getClass()
                                + " is not handled (yet).");
            }
        }

        return statement;
    }

    private Pair<String, String> findSplitStringColumnRange(
            JdbcSourceTable table, String columnName) throws SQLException {
        Pair<Object, Object> splitColumnRange = queryMinMax(table, columnName);
        Object min = splitColumnRange.getLeft();
        Object max = splitColumnRange.getRight();
        if (min != null) {
            min = min.toString();
        }
        if (max != null) {
            max = max.toString();
        }
        return Pair.of(((String) min), ((String) max));
    }

    /** Converts temporal DATE min/max values to epoch days before numeric range arithmetic. */
    private Pair<BigDecimal, BigDecimal> findSplitColumnRange(
            JdbcSourceTable table, String columnName, SeaTunnelDataType splitKeyType)
            throws SQLException {
        Pair<Object, Object> splitColumnRange = queryMinMax(table, columnName);
        Object min = splitColumnRange.getLeft();
        Object max = splitColumnRange.getRight();
        if (min != null) {
            min = convertToBigDecimal(min, splitKeyType);
        }
        if (max != null) {
            max = convertToBigDecimal(max, splitKeyType);
        }
        if (min != null && max != null && SqlType.FLOAT.equals(splitKeyType.getSqlType())) {
            // The text form of a FLOAT is rounded, so it can lie just inside the real range
            min = ((BigDecimal) min).subtract(floatMargin((BigDecimal) min));
            max = ((BigDecimal) max).add(floatMargin((BigDecimal) max));
        } else if (min != null && max != null && SqlType.DOUBLE.equals(splitKeyType.getSqlType())) {
            if (exceedsDouble((BigDecimal) min) || exceedsDouble((BigDecimal) max)) {
                log.warn(
                        "Column {} of table {} has values outside the DOUBLE range, reading it with one split",
                        columnName,
                        table.getTablePath());
                return Pair.of(null, null);
            }
            // DB2 DECFLOAT is mapped to DOUBLE and can have more digits than a double
            double lower = Math.nextDown(((BigDecimal) min).doubleValue());
            double upper = Math.nextUp(((BigDecimal) max).doubleValue());
            min = BigDecimal.valueOf(Math.max(-Double.MAX_VALUE, lower));
            max = BigDecimal.valueOf(Math.min(Double.MAX_VALUE, upper));
        }
        return Pair.of(((BigDecimal) min), ((BigDecimal) max));
    }

    /** DB2 DECFLOAT is mapped to DOUBLE, but its values can be larger than any double. */
    private static boolean exceedsDouble(BigDecimal value) {
        return value.abs().compareTo(MAX_DOUBLE) > 0;
    }

    /** Returns more than the rounding error of a FLOAT printed with 6 significant digits. */
    private static BigDecimal floatMargin(BigDecimal value) {
        return value.abs().movePointLeft(5);
    }

    /**
     * Parses partition bounds into the unit used by the numeric splitter.
     *
     * <p>DATE values use epoch days. The numeric fallback preserves compatibility with existing
     * configurations that supplied raw epoch-day values.
     */
    private BigDecimal parsePartitionBound(String bound, SeaTunnelDataType splitKeyType) {
        if (StringUtils.isBlank(bound)) {
            return null;
        }
        SqlType sqlType = splitKeyType.getSqlType();
        boolean dateSplitKey = SqlType.DATE.equals(sqlType);
        if (SqlType.DATE.equals(sqlType)) {
            try {
                return BigDecimal.valueOf(LocalDate.parse(bound).toEpochDay());
            } catch (DateTimeParseException ignored) {
            }
        }
        try {
            BigDecimal numericBound = new BigDecimal(bound);
            if (dateSplitKey && numericBound.stripTrailingZeros().scale() > 0) {
                throw new JdbcConnectorException(
                        CommonErrorCodeDeprecated.ILLEGAL_ARGUMENT,
                        "DATE partition bounds must be whole numbers: " + bound);
            }
            return numericBound;
        } catch (NumberFormatException e) {
            if (dateSplitKey) {
                String expectedFormat = "yyyy-MM-dd or a whole epoch-day number.";
                throw new JdbcConnectorException(
                        CommonErrorCodeDeprecated.ILLEGAL_ARGUMENT,
                        "Invalid "
                                + sqlType
                                + " partition bound '"
                                + bound
                                + "'. Expected "
                                + expectedFormat,
                        e);
            }
            throw e;
        }
    }

    /** Keeps DATE split boundaries independent of JVM timezones until JDBC parameter binding. */
    private Serializable convertSplitBoundary(
            SeaTunnelDataType splitKeyType, Serializable splitBoundary) {
        if (!(splitBoundary instanceof BigDecimal)) {
            return splitBoundary;
        }
        BigDecimal boundary = (BigDecimal) splitBoundary;
        if (SqlType.DATE.equals(splitKeyType.getSqlType())) {
            try {
                return LocalDate.ofEpochDay(boundary.longValueExact());
            } catch (ArithmeticException | DateTimeException e) {
                throw new JdbcConnectorException(
                        CommonErrorCodeDeprecated.ILLEGAL_ARGUMENT,
                        "DATE partition bound is outside the supported date range: " + boundary,
                        e);
            }
        }
        return splitBoundary;
    }

    /**
     * Converts DATE min/max results to epoch days, including drivers returning DATE as TIMESTAMP.
     */
    private BigDecimal convertToBigDecimal(Object o, SeaTunnelDataType splitKeyType) {
        if (SqlType.DATE.equals(splitKeyType.getSqlType())) {
            if (o instanceof Date) {
                return BigDecimal.valueOf(((Date) o).toLocalDate().toEpochDay());
            } else if (o instanceof Timestamp) {
                return BigDecimal.valueOf(
                        ((Timestamp) o).toLocalDateTime().toLocalDate().toEpochDay());
            }
        }
        return convertToBigDecimal(o);
    }

    private BigDecimal convertToBigDecimal(Object o) {
        if (o instanceof BigDecimal) {
            return (BigDecimal) o;
        } else if (o instanceof Long) {
            return BigDecimal.valueOf((Long) o);
        } else if (o instanceof BigInteger) {
            return new BigDecimal((BigInteger) o);
        } else if (o instanceof Integer) {
            return BigDecimal.valueOf((Integer) o);
        } else if (o instanceof Double) {
            return BigDecimal.valueOf((Double) o);
        } else if (o instanceof Boolean) {
            return BigDecimal.valueOf((Boolean) o ? 1 : 0);
        } else if (o instanceof Float) {
            return new BigDecimal(o.toString());
        } else if (o instanceof Byte) {
            return BigDecimal.valueOf((Byte) o);
        } else if (o instanceof Short) {
            return BigDecimal.valueOf((Short) o);
        } else if (o instanceof Date) {
            return BigDecimal.valueOf(((Date) o).getTime());
        } else if (o instanceof Time) {
            return BigDecimal.valueOf(((Time) o).getTime());
        } else if (o instanceof Timestamp) {
            return BigDecimal.valueOf(((Timestamp) o).getTime());
        } else {
            throw new JdbcConnectorException(
                    CommonErrorCodeDeprecated.UNSUPPORTED_DATA_TYPE,
                    "convert failed. Column "
                            + o.getClass()
                            + " of type "
                            + o.getClass()
                            + " is not handled (yet).");
        }
    }
}
