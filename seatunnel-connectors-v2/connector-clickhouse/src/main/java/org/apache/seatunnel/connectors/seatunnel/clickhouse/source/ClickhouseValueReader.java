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

package org.apache.seatunnel.connectors.seatunnel.clickhouse.source;

import org.apache.seatunnel.shade.org.apache.commons.lang3.StringUtils;

import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.connectors.seatunnel.clickhouse.exception.ClickhouseConnectorErrorCode;
import org.apache.seatunnel.connectors.seatunnel.clickhouse.exception.ClickhouseConnectorException;
import org.apache.seatunnel.connectors.seatunnel.clickhouse.sink.file.ClickhouseTable;
import org.apache.seatunnel.connectors.seatunnel.clickhouse.source.split.ClickhouseSourceSplit;
import org.apache.seatunnel.connectors.seatunnel.clickhouse.util.ClickhouseProxy;
import org.apache.seatunnel.connectors.seatunnel.clickhouse.util.ClickhouseUtil;

import com.clickhouse.client.ClickHouseException;
import com.clickhouse.client.ClickHouseRecord;
import com.clickhouse.client.ClickHouseResponse;
import com.clickhouse.client.ClickHouseUtils;
import lombok.extern.slf4j.Slf4j;

import java.io.Serializable;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.temporal.ChronoField;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingDeque;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

/**
 * ClickhouseValueReader is responsible for reading data from ClickHouse database. It supports two
 * reading modes determined by {@link #shouldUseStreamReader()}:
 *
 * <p>1. Stream Mode: Used when the query is complex, no sorting key exists, or not all sorting key
 * columns are included in the query fields.
 *
 * <p>2. Batch Mode: Used keyset pagination approach by tracking the last row's sorting key values
 * from each batch. This mode requires {@link #isAllSortKeyInRowType()} to be true, meaning all
 * sorting key columns must be included in the query fields.
 */
@Slf4j
public class ClickhouseValueReader implements Serializable {
    private static final long serialVersionUID = 4588012013447713463L;

    private static final DateTimeFormatter TS_FORMATTER =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

    private static final DateTimeFormatter TIMESTAMP_CURSOR_FORMATTER =
            new DateTimeFormatterBuilder()
                    .append(TS_FORMATTER)
                    .appendFraction(ChronoField.NANO_OF_SECOND, 0, 9, true)
                    .toFormatter();

    private final ClickhouseSourceSplit clickhouseSourceSplit;
    private final SeaTunnelRowType rowTypeInfo;
    private final ClickhouseSourceTable clickhouseSourceTable;
    private final Map<String, Integer> timestampTzScales;
    private final String timestampTzReplacements;
    private StreamValueReader streamValueReader;
    private ClickhouseProxy proxy;
    private final boolean nullableTimestampSortKey;
    private final boolean shouldUseStreamReader;

    protected int currentPartIndex = 0;

    private List<SeaTunnelRow> rowBatch;

    // SQL strategy keyset order values
    private List<Object> sqlLastOrderingKeyValues;

    public ClickhouseValueReader(
            ClickhouseSourceSplit clickhouseSourceSplit,
            SeaTunnelRowType seaTunnelRowType,
            ClickhouseSourceTable clickhouseSourceTable) {
        this.clickhouseSourceSplit = clickhouseSourceSplit;
        this.rowTypeInfo = seaTunnelRowType;
        this.clickhouseSourceTable = clickhouseSourceTable;
        this.timestampTzScales =
                Optional.ofNullable(clickhouseSourceTable.getTimestampTzScales())
                        .orElseGet(Collections::emptyMap);
        this.timestampTzReplacements =
                timestampTzScales.keySet().stream()
                        .map(column -> "`" + ClickHouseUtils.escape(column, '`') + "`")
                        .map(column -> "toTimeZone(" + column + ", 'UTC') AS " + column)
                        .collect(Collectors.joining(", "));
        this.proxy = new ClickhouseProxy(clickhouseSourceSplit.getShard().getNode());
        this.nullableTimestampSortKey = hasNullableTimestampSortKey();
        this.shouldUseStreamReader = shouldUseStreamReader();
    }

    public boolean hasNext() {
        if (shouldUseStreamReader) {
            if (streamValueReader == null) {
                streamValueReader = new StreamValueReader();
            }
            return streamValueReader.hasNext();
        } else if (clickhouseSourceTable.isSqlStrategyRead()) {
            return sqlBatchStrategyRead();
        } else {
            return partBatchStrategyRead();
        }
    }

    public List<SeaTunnelRow> next() {
        if (rowBatch == null) {
            throw new ClickhouseConnectorException(
                    ClickhouseConnectorErrorCode.SHOULD_NEVER_HAPPEN, "never happen error !");
        }

        return rowBatch;
    }

    private boolean partBatchStrategyRead() {
        List<ClickhousePart> parts = clickhouseSourceSplit.getParts();
        int partSize = parts.size();

        if (currentPartIndex >= partSize) {
            return false;
        }

        ClickhousePart currentPart = parts.get(currentPartIndex);

        // If current part has been processed, move to the next part
        if (currentPart.isEndOfPart()) {
            currentPartIndex++;
            return currentPartIndex < partSize && partBatchStrategyRead();
        }

        try {
            String query = buildBatchPartQuery(currentPart);
            rowBatch =
                    proxy.batchFetchRecords(
                            query, clickhouseSourceTable.getTablePath(), rowTypeInfo);

            log.debug(
                    "SplitId: {}, partName: {} read rowBatch size: {}",
                    clickhouseSourceSplit.getSplitId(),
                    currentPart.getName(),
                    rowBatch.size());

            if (rowBatch.isEmpty()) {
                currentPart.setEndOfPart(true);
                currentPartIndex++;
                return currentPartIndex < partSize && partBatchStrategyRead();
            }

            // update Keyset cursor (last ordering key values)
            String sortingKey = clickhouseSourceTable.getClickhouseTable().getSortingKey();

            SeaTunnelRow lastRow = rowBatch.get(rowBatch.size() - 1);
            List<Object> keyValues = extractOrderingKeyValuesFromRow(lastRow, sortingKey);
            log.debug("lastRow: {}, extract ordering key values from row: {}", lastRow, keyValues);

            currentPart.setLastOrderingKeyValues(keyValues);

            return true;
        } catch (Exception e) {
            throw new ClickhouseConnectorException(
                    ClickhouseConnectorErrorCode.QUERY_DATA_ERROR,
                    String.format(
                            "Failed to read data from part %s, shard: %s, splitId: %s, message: %s",
                            currentPart.getName(),
                            currentPart.getShard().getNode(),
                            clickhouseSourceSplit.getSplitId(),
                            e.getMessage()),
                    e);
        }
    }

    private boolean sqlBatchStrategyRead() {
        String query = buildBatchSqlQuery();

        try {
            rowBatch =
                    proxy.batchFetchRecords(
                            query, clickhouseSourceTable.getTablePath(), rowTypeInfo);

            String sortingKey = clickhouseSourceTable.getClickhouseTable().getSortingKey();

            if (rowBatch.isEmpty()) {
                return false;
            }
            SeaTunnelRow lastRow = rowBatch.get(rowBatch.size() - 1);

            sqlLastOrderingKeyValues = extractOrderingKeyValuesFromRow(lastRow, sortingKey);

            log.debug(
                    "lastRow: {}, extract ordering key values from row: {}",
                    lastRow,
                    sqlLastOrderingKeyValues);

            return !rowBatch.isEmpty();
        } catch (Exception e) {
            throw new ClickhouseConnectorException(
                    ClickhouseConnectorErrorCode.QUERY_DATA_ERROR,
                    String.format(
                            "Failed to read data from sql %s, shard: %s, splitId %s, message: %s",
                            query,
                            clickhouseSourceSplit.getShard().getNode(),
                            clickhouseSourceSplit.getSplitId(),
                            e.getMessage()),
                    e);
        }
    }

    public void close() {
        if (streamValueReader != null) {
            streamValueReader.close();
        }
        if (proxy != null) {
            proxy.close();
        }
    }

    private boolean shouldUseStreamReader() {
        return clickhouseSourceTable.isComplexSql()
                || StringUtils.isEmpty(clickhouseSourceTable.getClickhouseTable().getSortingKey())
                || !isAllSortKeyInRowType()
                || nullableTimestampSortKey;
    }

    private boolean hasNullableTimestampSortKey() {
        ClickhouseTable table = clickhouseSourceTable.getClickhouseTable();
        if (timestampTzScales.isEmpty()
                || table == null
                || StringUtils.isEmpty(table.getSortingKey())) {
            return false;
        }
        Set<String> keys =
                Arrays.stream(table.getSortingKey().split(","))
                        .map(String::trim)
                        .collect(Collectors.toSet());
        // A tuple > cursor predicate cannot advance through NULL values in the ordering key.
        return clickhouseSourceTable.getCatalogTable().getTableSchema().getColumns().stream()
                .anyMatch(
                        column ->
                                column.isNullable()
                                        && keys.contains(column.getName())
                                        && timestampTzScales.containsKey(column.getName()));
    }

    /** Verify if all sorting key exists in roTypeInfo */
    private boolean isAllSortKeyInRowType() {
        ClickhouseTable clickhouseTable = clickhouseSourceTable.getClickhouseTable();
        if (clickhouseTable == null || StringUtils.isEmpty(clickhouseTable.getSortingKey())) {
            return false;
        }
        String sortingKey = clickhouseTable.getSortingKey();
        List<String> sortingKeyList =
                Arrays.stream(sortingKey.split(",")).map(String::trim).collect(Collectors.toList());

        // check all sort key exists in rowTypeInfo
        Optional<String> sortKeyNotExistOpt =
                sortingKeyList.stream()
                        .filter(key -> rowTypeInfo.indexOf(key, false) == -1)
                        .findAny();

        return !sortKeyNotExistOpt.isPresent();
    }

    private String buildBatchPartQuery(ClickhousePart part) {
        TablePath tablePath = TablePath.of(part.getDatabase(), part.getTable());

        String whereClause = String.format("_part = '%s'", part.getName());
        if (StringUtils.isNotEmpty(clickhouseSourceTable.getFilterQuery())) {
            whereClause += " AND (" + clickhouseSourceTable.getFilterQuery() + ")";
        }

        String sortingKey = clickhouseSourceTable.getClickhouseTable().getSortingKey();

        String orderByClause = " ORDER BY " + sortingKey;

        String keysetWhere = "";
        // Key cursor mode pagination: when sorting key exists, use tuple comparison on
        // lastOrderingKeyValues
        if (part.getLastOrderingKeyValues() != null) {
            keysetWhere = buildKeysetWhereCondition(sortingKey, part.getLastOrderingKeyValues());
            if (!keysetWhere.isEmpty()) {
                whereClause += " AND (" + keysetWhere + ")";
            }
        }

        String sql;

        if (part.getLastOrderingKeyValues() != null) {
            // key cursor mode: no OFFSET, only LIMIT
            sql =
                    String.format(
                            "SELECT * FROM %s.%s WHERE %s %s LIMIT %d WITH TIES",
                            tablePath.getDatabaseName(),
                            tablePath.getTableName(),
                            whereClause,
                            orderByClause,
                            clickhouseSourceTable.getBatchSize());
        } else {
            // for the first sql creation, lastOrderingKeyValues is null
            sql =
                    String.format(
                            "SELECT * FROM %s.%s WHERE %s %s LIMIT %d, %d WITH TIES",
                            tablePath.getDatabaseName(),
                            tablePath.getTableName(),
                            whereClause,
                            orderByClause,
                            0,
                            clickhouseSourceTable.getBatchSize());
        }

        sql = projectTimestamps(sql, orderByClause);
        log.info("generate batch part sql: {}", sql);

        return sql;
    }

    private String buildBatchSqlQuery() {
        String base =
                String.format("SELECT * FROM (%s) AS t", clickhouseSourceSplit.getSplitQuery());

        String sortingKey = clickhouseSourceTable.getClickhouseTable().getSortingKey();

        String whereClause = "";
        if (sqlLastOrderingKeyValues != null) {
            String keyset = buildKeysetWhereCondition(sortingKey, sqlLastOrderingKeyValues);
            if (!keyset.isEmpty()) {
                whereClause = " WHERE (" + keyset + ")";
            }
        }

        // Add filter_query support for SQL batch strategy
        if (StringUtils.isNotEmpty(clickhouseSourceTable.getFilterQuery())) {
            if (whereClause.isEmpty()) {
                whereClause = " WHERE (" + clickhouseSourceTable.getFilterQuery() + ")";
            } else {
                whereClause += " AND (" + clickhouseSourceTable.getFilterQuery() + ")";
            }
        }

        String orderByClause = " ORDER BY " + sortingKey;

        String sql =
                String.format(
                        "%s %s %s LIMIT %d WITH TIES",
                        base, whereClause, orderByClause, clickhouseSourceTable.getBatchSize());
        sql = projectTimestamps(sql, orderByClause);
        log.info("generate batch query sql: {}", sql);

        return sql;
    }

    /**
     * Build WHERE condition using the sorting key and last key values. Supports single or composite
     * keys, and generates lexicographic tuple comparison.
     */
    private String buildKeysetWhereCondition(String sortingKey, List<Object> lastKeyValues) {
        List<String> keyCols =
                Arrays.stream(sortingKey.split(",")).map(String::trim).collect(Collectors.toList());
        if (lastKeyValues == null
                || lastKeyValues.isEmpty()
                || keyCols.size() != lastKeyValues.size()) {
            return "";
        }

        // Build tuple comparison (c1, c2, ...) > (v1, v2, ...)
        String left = "(" + String.join(", ", keyCols) + ")";

        // Convert lastKeyValues to SQL literals based on rowTypeInfo
        String inlinedRight = "(" + buildSqlLiteralsForKeyValues(keyCols, lastKeyValues) + ")";

        return left + " > " + inlinedRight;
    }

    private String buildSqlLiteralsForKeyValues(List<String> keyCols, List<Object> values) {
        List<String> literals = new ArrayList<>();
        for (int i = 0; i < keyCols.size(); i++) {
            String col = keyCols.get(i);
            Object v = values.get(i);
            literals.add(toSqlLiteral(col, v));
        }
        return String.join(", ", literals);
    }

    private String toSqlLiteral(String column, Object value) {
        if (value == null) {
            return "NULL";
        }
        int idx = rowTypeInfo.indexOf(column, false);
        if (idx < 0) {
            // fallback: quote as string
            return quoteString(value.toString());
        }
        SeaTunnelDataType<?> t = rowTypeInfo.getFieldType(idx);
        switch (t.getSqlType()) {
            case STRING:
                return quoteString(value.toString());
            case BOOLEAN:
                return Boolean.TRUE.equals(value) ? "1" : "0";
            case TINYINT:
            case SMALLINT:
            case INT:
            case BIGINT:
            case DOUBLE:
            case DECIMAL:
                return value.toString();
            case FLOAT:
                // The server compares a Float32 with this literal as Float64.
                return Double.toString(((Number) value).doubleValue());
            case DATE:
                if (value instanceof LocalDate) {
                    return quoteString(value.toString());
                }
                return quoteString(String.valueOf(value));
            case TIMESTAMP_TZ:
                OffsetDateTime utc = ((OffsetDateTime) value).withOffsetSameInstant(ZoneOffset.UTC);
                int scale = timestampTzScales.get(rowTypeInfo.getFieldName(idx));
                return "toDateTime64('"
                        + TIMESTAMP_CURSOR_FORMATTER.format(utc)
                        + "', "
                        + scale
                        + ", 'UTC')";
            case TIMESTAMP:
                if (value instanceof LocalDateTime) {
                    // Without the fraction, the next page would start with the same rows again.
                    return quoteString(TIMESTAMP_CURSOR_FORMATTER.format((LocalDateTime) value));
                }
                return quoteString(String.valueOf(value));
            default:
                return quoteString(String.valueOf(value));
        }
    }

    private List<Object> extractOrderingKeyValuesFromRow(SeaTunnelRow row, String sortingKey) {
        List<String> keyCols =
                Arrays.stream(sortingKey.split(",")).map(String::trim).collect(Collectors.toList());
        List<Object> keyValues = new ArrayList<>(keyCols.size());
        for (String col : keyCols) {
            int idx = rowTypeInfo.indexOf(col, false);
            keyValues.add(row.getField(idx));
        }
        return keyValues;
    }

    private String projectTimestamps(String query, String orderByClause) {
        if (timestampTzReplacements.isEmpty()) {
            return query;
        }
        // Keep filters and page boundaries in the original column timezone. The projection
        // changes the timezone only in the result, before the binary client decodes it.
        return "SELECT * REPLACE("
                + timestampTzReplacements
                + ") FROM ("
                + query
                + ")"
                + orderByClause;
    }

    private String quoteString(String s) {
        String escaped = s.replace("\\", "\\\\").replace("'", "''");
        return "'" + escaped + "'";
    }

    private class StreamValueReader implements Serializable {
        private static final long serialVersionUID = -7037116446966849773L;

        private final BlockingQueue<SeaTunnelRow> rowQueue;
        private AtomicBoolean eos = new AtomicBoolean(false);
        private final List<String> sqlList;

        /**
         * Failure of the asynchronous read thread, if any. The thread itself cannot report a
         * failure to the reader: it only flips {@link #eos} in its finally block, which the
         * consumer would otherwise observe as a normal end of stream and silently truncate the
         * split.
         */
        private final AtomicReference<Throwable> asyncFailure = new AtomicReference<>();

        public StreamValueReader() {
            this.rowQueue = new LinkedBlockingDeque<>(clickhouseSourceTable.getBatchSize());
            this.sqlList = buildSqlList();
            asyncReadThread.start();

            log.info("StreamValueReader start.");
        }

        private final Thread asyncReadThread =
                new Thread(
                        new Runnable() {
                            @Override
                            public void run() {
                                String executeSql = "";
                                try {
                                    for (String sql : sqlList) {
                                        if (eos.get()) {
                                            break;
                                        }
                                        executeSql = projectTimestamps(sql, "");
                                        log.info("execute stream sql: {}", executeSql);
                                        try (ClickHouseResponse response =
                                                proxy.getClickhouseConnection()
                                                        .query(executeSql)
                                                        .executeAndWait()) {
                                            for (ClickHouseRecord record : response.records()) {
                                                if (eos.get()) {
                                                    break;
                                                }
                                                rowQueue.put(
                                                        ClickhouseUtil.convertToSeaTunnelRow(
                                                                record,
                                                                rowTypeInfo,
                                                                clickhouseSourceTable
                                                                        .getTablePath()
                                                                        .getFullName()));
                                            }
                                        }
                                    }
                                } catch (InterruptedException e) {
                                    Thread.currentThread().interrupt();
                                    if (!eos.get()) {
                                        asyncFailure.compareAndSet(
                                                null,
                                                new ClickhouseConnectorException(
                                                        ClickhouseConnectorErrorCode
                                                                .ROW_BATCH_GET_FAILED,
                                                        e));
                                    }
                                } catch (ClickHouseException e) {
                                    asyncFailure.compareAndSet(
                                            null,
                                            new ClickhouseConnectorException(
                                                    ClickhouseConnectorErrorCode.QUERY_DATA_ERROR,
                                                    String.format(
                                                            "Failed to execute query: %s",
                                                            executeSql),
                                                    e));
                                } catch (Exception e) {
                                    asyncFailure.compareAndSet(null, e);
                                } finally {
                                    eos.set(true);
                                    log.info("StreamValueReader finished reading data");
                                }
                            }
                        },
                        "clickhouse-stream-reader-" + clickhouseSourceSplit.getSplitId());

        public boolean hasNext() {
            List<SeaTunnelRow> rows = new ArrayList<>();
            while (!eos.get() || !rowQueue.isEmpty()) {
                if (!rowQueue.isEmpty()) {
                    try {
                        SeaTunnelRow seaTunnelRow = rowQueue.take();
                        rows.add(seaTunnelRow);
                        if (rows.size() >= clickhouseSourceTable.getBatchSize()) {
                            rowBatch = rows;
                            return true;
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new ClickhouseConnectorException(
                                ClickhouseConnectorErrorCode.ROW_BATCH_GET_FAILED, e);
                    }
                } else {
                    try {
                        Thread.sleep(10);
                    } catch (InterruptedException e) {
                        // Report the interrupt instead of swallowing it: clearing the flag here
                        // would drop the cancellation signal and keep polling for a batch forever.
                        Thread.currentThread().interrupt();
                        throw new ClickhouseConnectorException(
                                ClickhouseConnectorErrorCode.ROW_BATCH_GET_FAILED, e);
                    }
                }
            }

            if (!rows.isEmpty()) {
                rowBatch = rows;
                return true;
            }

            // Report the read failure instead of returning a clean end of stream, otherwise the job
            // succeeds with the rows after the failed query silently missing.
            Throwable failure = asyncFailure.get();
            if (failure != null) {
                if (failure instanceof ClickhouseConnectorException) {
                    throw (ClickhouseConnectorException) failure;
                }
                throw new ClickhouseConnectorException(
                        ClickhouseConnectorErrorCode.QUERY_DATA_ERROR,
                        "Failed to read data in stream mode",
                        failure);
            }

            return false;
        }

        private List<String> buildSqlList() {
            if (clickhouseSourceTable.isSqlStrategyRead()) {
                String query = clickhouseSourceSplit.getSplitQuery();
                if (nullableTimestampSortKey
                        && StringUtils.isNotEmpty(clickhouseSourceTable.getFilterQuery())) {
                    query =
                            "SELECT * FROM ("
                                    + query
                                    + ") AS t WHERE ("
                                    + clickhouseSourceTable.getFilterQuery()
                                    + ")";
                }
                return Collections.singletonList(query);
            } else {
                return clickhouseSourceSplit.getParts().stream()
                        .map(this::buildStreamPartQuery)
                        .collect(Collectors.toList());
            }
        }

        private String buildStreamPartQuery(ClickhousePart part) {
            TablePath tablePath = TablePath.of(part.getDatabase(), part.getTable());

            String whereClause = String.format("_part = '%s'", part.getName());
            if (StringUtils.isNotEmpty(clickhouseSourceTable.getFilterQuery())) {
                whereClause += " AND (" + clickhouseSourceTable.getFilterQuery() + ")";
            }

            return String.format(
                    "SELECT * FROM %s.%s WHERE %s",
                    tablePath.getDatabaseName(), tablePath.getTableName(), whereClause);
        }

        public void close() {
            eos.set(true);
            asyncReadThread.interrupt();
            rowQueue.clear();
        }
    }
}
