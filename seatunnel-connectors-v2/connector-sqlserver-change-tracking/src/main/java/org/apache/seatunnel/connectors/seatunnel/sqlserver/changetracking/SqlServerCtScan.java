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

package org.apache.seatunnel.connectors.seatunnel.sqlserver.changetracking;

import org.apache.seatunnel.api.table.type.RowKind;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.connectors.seatunnel.jdbc.utils.JdbcFieldTypeUtils;

import java.io.IOException;
import java.io.InputStream;
import java.io.Reader;
import java.sql.Date;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.List;

/**
 * Runs one Change Tracking synchronization cycle in a single database snapshot.
 *
 * <p>The ordered query position is local to the live transaction. No row ordinal or last key
 * becomes a checkpoint offset across different snapshots.
 */
final class SqlServerCtScan {
    private final SqlServerCtConfig config;
    private final SqlServerCtDatabase db;
    private final List<SqlServerCtTable> tables;
    private final List<Long> baselines;

    private boolean initialized;
    private long upper;
    private int tableIndex;
    private long afterVersion;
    private Number afterKey;

    SqlServerCtScan(
            SqlServerCtConfig config,
            SqlServerCtDatabase db,
            List<SqlServerCtTable> tables,
            List<Long> baselines) {
        this.config = config;
        this.db = db;
        this.tables = tables;
        this.baselines = baselines;
    }

    /**
     * Reads a finite keyset page, or closes the completed read transaction.
     *
     * <p>The reader schedules this method after it has emitted all rows of the prior page.
     */
    Page next() throws SQLException {
        try {
            if (!initialized) {
                begin();
            }
            db.check();
            if (tableIndex >= tables.size()) {
                db.complete();
                return Page.completed(upper);
            }

            SqlServerCtTable table = tables.get(tableIndex);
            long baseline = baselines.get(tableIndex);
            if (baseline == upper) {
                advanceTable();
                return Page.records(List.of());
            }
            return Page.records(read(table, baseline));
        } catch (SQLException error) {
            db.close();
            throw SqlServerCtDatabase.sanitized("snapshot query", error);
        } catch (RuntimeException error) {
            db.close();
            throw SqlServerCtDatabase.failure("could not decode a Change Tracking row");
        }
    }

    /**
     * Checks the complete inventory before choosing the new database-wide synchronization version.
     */
    private void begin() throws SQLException {
        db.begin();
        List<Long> minimums = new ArrayList<>(tables.size());
        for (SqlServerCtTable table : tables) {
            minimums.add(
                    SqlServerCtCatalog.minimum(
                            db, table.objectId, table.beginVersion, table.qualified));
            SqlServerCtCatalog.Columns current =
                    SqlServerCtCatalog.columns(
                            db, table.objectId, config.includeCurrent, table.qualified);
            if (!table.columnFingerprint.equals(current.signature)) {
                throw SqlServerCtDatabase.failure(
                        "schema changed for " + table.qualified + "; reinitialize synchronization");
            }
        }
        upper = db.version();
        for (int index = 0; index < tables.size(); index++) {
            SqlServerCtCatalog.validateRange(
                    tables.get(index).qualified, baselines.get(index), minimums.get(index), upper);
        }
        initialized = true;
    }

    private List<SeaTunnelRow> read(SqlServerCtTable table, long baseline) throws SQLException {
        String key = "ct." + SqlServerCtTable.quote(table.primaryKey);
        String version = "ct." + SqlServerCtTable.VERSION;
        StringBuilder sql =
                new StringBuilder("SELECT TOP (?) ")
                        .append(table.projection)
                        .append(" FROM CHANGETABLE(CHANGES ")
                        .append(table.qualified)
                        .append(", ?) AS ct ");
        if (config.includeCurrent) {
            sql.append("LEFT JOIN ")
                    .append(table.qualified)
                    .append(" AS base ON ")
                    .append(key)
                    .append(" = base.")
                    .append(SqlServerCtTable.quote(table.primaryKey))
                    .append(' ');
        }
        sql.append("WHERE ").append(version).append(" <= ?");
        if (afterKey != null) {
            sql.append(" AND (")
                    .append(version)
                    .append(" > ? OR (")
                    .append(version)
                    .append(" = ? AND ")
                    .append(key)
                    .append(" > ?))");
        }
        sql.append(" ORDER BY ").append(version).append(", ").append(key);
        try (PreparedStatement statement = db.statement(sql.toString())) {
            statement.setInt(1, config.pageSize);
            statement.setLong(2, baseline);
            statement.setLong(3, upper);
            statement.setFetchSize(config.pageSize);
            if (afterKey != null) {
                statement.setLong(4, afterVersion);
                statement.setLong(5, afterVersion);
                statement.setObject(6, afterKey);
            }
            try (ResultSet result = statement.executeQuery()) {
                return readPage(table, baseline, result);
            }
        }
    }

    private List<SeaTunnelRow> readPage(SqlServerCtTable table, long baseline, ResultSet result)
            throws SQLException {
        List<SeaTunnelRow> output = new ArrayList<>(config.pageSize);
        SeaTunnelRowType type = table.catalog.getSeaTunnelRowType();
        int versionIndex = type.getTotalFields() - SqlServerCtTable.CT_FIELDS.size();
        int used = 0;
        while (result.next()) {
            db.check();
            RowBudget budget = new RowBudget(config.maxRowBytes);
            Object[] data = new Object[type.getTotalFields()];
            for (int field = 0; field < data.length; field++) {
                data[field] = value(result, field + 1, type, budget);
            }
            if (used + budget.used() > config.maxPageBytes) {
                // The next query uses the still-live snapshot and resumes from the preceding key.
                return output;
            }
            Object primary = data[table.primaryIndex];
            Object rawVersion = data[versionIndex];
            if (!(primary instanceof Number)
                    || !(rawVersion instanceof Long)
                    || (Long) rawVersion <= baseline
                    || (Long) rawVersion > upper) {
                throw SqlServerCtDatabase.failure(
                        "invalid change version or primary key for " + table.qualified);
            }
            SeaTunnelRow row = new SeaTunnelRow(data);
            row.setTableId(table.tableId());
            row.setRowKind(kind(data[versionIndex + 2]));
            output.add(row);
            used += budget.used();
            afterKey = (Number) primary;
            afterVersion = (Long) rawVersion;
        }
        if (output.size() < config.pageSize) {
            advanceTable();
        }
        return output;
    }

    private void advanceTable() {
        tableIndex++;
        afterKey = null;
        afterVersion = 0;
    }

    private static RowKind kind(Object operation) throws SQLException {
        if ("I".equals(operation)) {
            return RowKind.INSERT;
        }
        if ("U".equals(operation)) {
            return RowKind.UPDATE_AFTER;
        }
        if ("D".equals(operation)) {
            return RowKind.DELETE;
        }
        throw SqlServerCtDatabase.failure("invalid SYS_CHANGE_OPERATION");
    }

    private static Object value(
            ResultSet result, int index, SeaTunnelRowType schema, RowBudget budget)
            throws SQLException {
        budget.account(24);
        switch (schema.getFieldType(index - 1).getSqlType()) {
            case STRING:
                return characters(result, index, budget);
            case BYTES:
                return binary(result, index, budget);
            case BOOLEAN:
                return JdbcFieldTypeUtils.getBoolean(result, index);
            case TINYINT:
                return JdbcFieldTypeUtils.getByte(result, index);
            case SMALLINT:
                return JdbcFieldTypeUtils.getShort(result, index);
            case INT:
                return JdbcFieldTypeUtils.getInt(result, index);
            case BIGINT:
                return JdbcFieldTypeUtils.getLong(result, index);
            case FLOAT:
                return JdbcFieldTypeUtils.getFloat(result, index);
            case DOUBLE:
                return JdbcFieldTypeUtils.getDouble(result, index);
            case DECIMAL:
                return JdbcFieldTypeUtils.getBigDecimal(result, index);
            case DATE:
                Date value = JdbcFieldTypeUtils.getDate(result, index);
                return value == null ? null : value.toLocalDate();
            case TIME:
                Timestamp time = JdbcFieldTypeUtils.getTimestamp(result, index);
                return time == null ? null : time.toLocalDateTime().toLocalTime();
            case TIMESTAMP:
                return JdbcFieldTypeUtils.getLocalDateTime(result, index);
            case TIMESTAMP_TZ:
                return JdbcFieldTypeUtils.getOffsetDateTime(result, index);
            default:
                throw SqlServerCtDatabase.failure(
                        "unsupported SQL Server column type in current view");
        }
    }

    private static String characters(ResultSet result, int index, RowBudget budget)
            throws SQLException {
        try (Reader reader = result.getCharacterStream(index)) {
            if (reader == null) {
                return null;
            }
            StringBuilder value = new StringBuilder();
            char[] block = new char[4096];
            int count;
            while ((count =
                            reader.read(
                                    block, 0, Math.min(block.length, budget.remaining() / 2 + 1)))
                    != -1) {
                budget.account(count * 2);
                value.append(block, 0, count);
            }
            return value.toString();
        } catch (IOException ignored) {
            throw SqlServerCtDatabase.failure("could not read a SQL Server character field");
        }
    }

    private static byte[] binary(ResultSet result, int index, RowBudget budget)
            throws SQLException {
        try (InputStream input = result.getBinaryStream(index)) {
            if (input == null) {
                return null;
            }
            byte[] value = input.readNBytes(budget.remaining() + 1);
            budget.account(value.length);
            return value;
        } catch (IOException ignored) {
            throw SqlServerCtDatabase.failure("could not read a SQL Server binary field");
        }
    }

    /**
     * Holds one fully decoded result batch or a completed synchronization watermark.
     *
     * <p>The reader advances its saved version only after it observes a completion page.
     */
    static final class Page {
        final List<SeaTunnelRow> rows;
        final Long completeVersion;

        private Page(List<SeaTunnelRow> rows, Long completeVersion) {
            this.rows = rows;
            this.completeVersion = completeVersion;
        }

        static Page records(List<SeaTunnelRow> rows) {
            return new Page(rows, null);
        }

        static Page completed(long version) {
            return new Page(List.of(), version);
        }
    }

    /**
     * Charges fixed fields and variable-width content against one row's retained-size budget.
     *
     * <p>A bounded decoder can reject a large cell before constructing an unbounded row.
     */
    private static final class RowBudget {
        private final int max;
        private int used;

        RowBudget(int max) {
            this.max = max;
        }

        void account(int bytes) throws SQLException {
            if (bytes > max - used) {
                throw SqlServerCtDatabase.failure("row exceeds max_row_bytes");
            }
            used += bytes;
        }

        int remaining() {
            return max - used;
        }

        int used() {
            return used;
        }
    }
}
