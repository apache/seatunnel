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

package org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.duckdb;

import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.type.RowKind;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.api.table.type.SqlType;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.executor.JdbcBatchStatementExecutor;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.List;

/** Writes each buffered INSERT batch through a short-lived native DuckDB Appender. */
public final class DuckDBAppenderBatchStatementExecutor
        implements JdbcBatchStatementExecutor<SeaTunnelRow> {
    private final TablePath table;
    private final SeaTunnelRowType rowType;
    private final List<SeaTunnelRow> pending = new ArrayList<>();
    private final Method[] appendValue;
    private SQLException enqueueFailure;
    private Connection connection;
    private Connection driverConnection;
    private Method newAppender;
    private Method beginRow;
    private Method endRow;
    private Method appendNull;
    private Method flushAppender;

    public DuckDBAppenderBatchStatementExecutor(TablePath table, SeaTunnelRowType rowType) {
        this.table = table;
        this.rowType = rowType;
        appendValue = new Method[rowType.getTotalFields()];
    }

    @Override
    public void prepareStatements(Connection connection) throws SQLException {
        if (connection.getAutoCommit()) {
            throw new SQLException("DuckDB Appender requires manual commit");
        }
        requireMatchingColumns(connection);
        this.connection = connection;
        driverConnection = connection.unwrap(Connection.class);
        try {
            newAppender =
                    driverConnection
                            .getClass()
                            .getMethod("createAppender", String.class, String.class);
            Class<?> appender = newAppender.getReturnType();
            beginRow = appender.getMethod("beginRow");
            endRow = appender.getMethod("endRow");
            appendNull = appender.getMethod("appendNull");
            flushAppender = appender.getMethod("flush");
            for (int i = 0; i < appendValue.length; i++) {
                appendValue[i] =
                        appender.getMethod(
                                "append", argumentType(rowType.getFieldType(i).getSqlType()));
            }
        } catch (ReflectiveOperationException e) {
            throw new SQLException("DuckDB JDBC does not expose the required Appender API", e);
        }
    }

    private void requireMatchingColumns(Connection connection) throws SQLException {
        String[] inputNames = rowType.getFieldNames();
        String qualifiedTable = quote(table.getSchemaName()) + "." + quote(table.getTableName());
        try (Statement statement = connection.createStatement();
                ResultSet rows =
                        statement.executeQuery(
                                "SELECT * FROM " + qualifiedTable + " WHERE false")) {
            ResultSetMetaData metadata = rows.getMetaData();
            String detail =
                    "DuckDB Appender requires the input columns to match the target table in order";
            if (metadata.getColumnCount() != inputNames.length) {
                throw new SQLException(detail);
            }
            for (int i = 0; i < inputNames.length; i++) {
                if (!inputNames[i].equals(metadata.getColumnLabel(i + 1))) {
                    throw new SQLException(detail + ": " + inputNames[i]);
                }
            }
        }
    }

    private static Class<?> argumentType(SqlType inputType) throws SQLException {
        switch (inputType) {
            case STRING:
                return String.class;
            case BOOLEAN:
                return boolean.class;
            case TINYINT:
                return byte.class;
            case SMALLINT:
                return short.class;
            case INT:
                return int.class;
            case BIGINT:
                return long.class;
            case FLOAT:
                return float.class;
            case DOUBLE:
                return double.class;
            case DECIMAL:
                return BigDecimal.class;
            case BYTES:
                return byte[].class;
            case DATE:
                return LocalDate.class;
            case TIME:
                return LocalTime.class;
            case TIMESTAMP:
                return LocalDateTime.class;
            default:
                throw new SQLException("Unsupported DuckDB Appender input type: " + inputType);
        }
    }

    private static String quote(String identifier) {
        return "\"" + identifier.replace("\"", "\"\"") + "\"";
    }

    @Override
    public void addToBatch(SeaTunnelRow row) throws SQLException {
        if (enqueueFailure != null) {
            throw enqueueFailure;
        }
        if (row.getRowKind() != RowKind.INSERT) {
            // Teardown may flush the writer after a failed enqueue.
            pending.clear();
            enqueueFailure = new SQLException("DuckDB Appender accepts INSERT rows only");
            throw enqueueFailure;
        }
        pending.add(row);
    }

    @Override
    public void executeBatch() throws SQLException {
        if (enqueueFailure != null) {
            throw enqueueFailure;
        }
        if (pending.isEmpty()) {
            return;
        }
        try (AutoCloseable appender =
                (AutoCloseable)
                        invoke(
                                newAppender,
                                driverConnection,
                                table.getSchemaName(),
                                table.getTableName())) {
            for (SeaTunnelRow row : pending) {
                invoke(beginRow, appender);
                for (int i = 0; i < appendValue.length; i++) {
                    Object value = row.getField(i);
                    if (value == null) {
                        invoke(appendNull, appender);
                    } else {
                        invoke(appendValue[i], appender, value);
                    }
                }
                invoke(endRow, appender);
            }
            // Flush explicitly so the native driver reports constraint violations before close.
            invoke(flushAppender, appender);
        } catch (Exception cause) {
            // Appender.close may have sent part of the batch into the uncommitted transaction.
            SQLException failure =
                    cause instanceof SQLException ? (SQLException) cause : new SQLException(cause);
            try {
                connection.rollback();
            } catch (SQLException rollbackFailure) {
                failure.addSuppressed(rollbackFailure);
            }
            throw failure;
        }
        pending.clear();
    }

    private static Object invoke(Method method, Object target, Object... arguments)
            throws SQLException {
        try {
            return method.invoke(target, arguments);
        } catch (InvocationTargetException e) {
            Throwable failure = e.getCause();
            if (failure instanceof SQLException) {
                throw (SQLException) failure;
            }
            throw new SQLException(failure);
        } catch (IllegalAccessException e) {
            throw new SQLException(e);
        }
    }

    @Override
    public void clearBatch() {
        pending.clear();
    }

    @Override
    public void closeStatements() {
        clearBatch();
    }
}
