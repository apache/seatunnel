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

package org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect;

import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.Map;

/**
 * Detached copy of a {@link ResultSetMetaData}. Some drivers (e.g. SQLite) invalidate the metadata
 * object once its owning statement or result set is closed, while callers such as the JDBC catalog
 * read the metadata after {@link JdbcDialect#getResultSetMetaData} has closed its statement. This
 * snapshot reads every metadata value up front so it stays usable after the statement is closed. A
 * getter that failed on the live metadata keeps failing with the same exception here.
 */
final class ResultSetMetaDataSnapshot implements ResultSetMetaData {

    private static final int M_AUTO_INCREMENT = 0;
    private static final int M_CASE_SENSITIVE = 1;
    private static final int M_SEARCHABLE = 2;
    private static final int M_CURRENCY = 3;
    private static final int M_NULLABLE = 4;
    private static final int M_SIGNED = 5;
    private static final int M_DISPLAY_SIZE = 6;
    private static final int M_LABEL = 7;
    private static final int M_NAME = 8;
    private static final int M_SCHEMA_NAME = 9;
    private static final int M_PRECISION = 10;
    private static final int M_SCALE = 11;
    private static final int M_TABLE_NAME = 12;
    private static final int M_CATALOG_NAME = 13;
    private static final int M_COLUMN_TYPE = 14;
    private static final int M_TYPE_NAME = 15;
    private static final int M_READ_ONLY = 16;
    private static final int M_WRITABLE = 17;
    private static final int M_DEFINITELY_WRITABLE = 18;
    private static final int M_COLUMN_CLASS_NAME = 19;

    @FunctionalInterface
    private interface MetadataCall {
        void read() throws SQLException;
    }

    private final int columnCount;
    private final boolean[] autoIncrement;
    private final boolean[] caseSensitive;
    private final boolean[] searchable;
    private final boolean[] currency;
    private final int[] nullable;
    private final boolean[] signed;
    private final int[] displaySize;
    private final String[] label;
    private final String[] name;
    private final String[] schemaName;
    private final int[] precision;
    private final int[] scale;
    private final String[] tableName;
    private final String[] catalogName;
    private final int[] columnType;
    private final String[] typeName;
    private final boolean[] readOnly;
    private final boolean[] writable;
    private final boolean[] definitelyWritable;
    private final String[] columnClassName;
    private final Map<Long, SQLException> failures = new HashMap<>();

    ResultSetMetaDataSnapshot(ResultSetMetaData metadata) throws SQLException {
        this.columnCount = metadata.getColumnCount();
        int size = Math.max(columnCount, 0);
        this.autoIncrement = new boolean[size];
        this.caseSensitive = new boolean[size];
        this.searchable = new boolean[size];
        this.currency = new boolean[size];
        this.nullable = new int[size];
        this.signed = new boolean[size];
        this.displaySize = new int[size];
        this.label = new String[size];
        this.name = new String[size];
        this.schemaName = new String[size];
        this.precision = new int[size];
        this.scale = new int[size];
        this.tableName = new String[size];
        this.catalogName = new String[size];
        this.columnType = new int[size];
        this.typeName = new String[size];
        this.readOnly = new boolean[size];
        this.writable = new boolean[size];
        this.definitelyWritable = new boolean[size];
        this.columnClassName = new String[size];
        for (int i = 1; i <= columnCount; i++) {
            final int column = i;
            final int index = i - 1;
            capture(
                    M_AUTO_INCREMENT,
                    index,
                    () -> autoIncrement[index] = metadata.isAutoIncrement(column));
            capture(
                    M_CASE_SENSITIVE,
                    index,
                    () -> caseSensitive[index] = metadata.isCaseSensitive(column));
            capture(M_SEARCHABLE, index, () -> searchable[index] = metadata.isSearchable(column));
            capture(M_CURRENCY, index, () -> currency[index] = metadata.isCurrency(column));
            capture(M_NULLABLE, index, () -> nullable[index] = metadata.isNullable(column));
            capture(M_SIGNED, index, () -> signed[index] = metadata.isSigned(column));
            capture(
                    M_DISPLAY_SIZE,
                    index,
                    () -> displaySize[index] = metadata.getColumnDisplaySize(column));
            capture(M_LABEL, index, () -> label[index] = metadata.getColumnLabel(column));
            capture(M_NAME, index, () -> name[index] = metadata.getColumnName(column));
            capture(M_SCHEMA_NAME, index, () -> schemaName[index] = metadata.getSchemaName(column));
            capture(M_PRECISION, index, () -> precision[index] = metadata.getPrecision(column));
            capture(M_SCALE, index, () -> scale[index] = metadata.getScale(column));
            capture(M_TABLE_NAME, index, () -> tableName[index] = metadata.getTableName(column));
            capture(
                    M_CATALOG_NAME,
                    index,
                    () -> catalogName[index] = metadata.getCatalogName(column));
            capture(M_COLUMN_TYPE, index, () -> columnType[index] = metadata.getColumnType(column));
            capture(M_TYPE_NAME, index, () -> typeName[index] = metadata.getColumnTypeName(column));
            capture(M_READ_ONLY, index, () -> readOnly[index] = metadata.isReadOnly(column));
            capture(M_WRITABLE, index, () -> writable[index] = metadata.isWritable(column));
            capture(
                    M_DEFINITELY_WRITABLE,
                    index,
                    () -> definitelyWritable[index] = metadata.isDefinitelyWritable(column));
            capture(
                    M_COLUMN_CLASS_NAME,
                    index,
                    () -> columnClassName[index] = metadata.getColumnClassName(column));
        }
    }

    private void capture(int method, int index, MetadataCall call) {
        try {
            call.read();
        } catch (SQLException e) {
            failures.put(key(method, index), e);
        }
    }

    private static long key(int method, int index) {
        return ((long) method << 32) | (index & 0xffffffffL);
    }

    private void checkColumn(int column, int method) throws SQLException {
        if (column < 1 || column > columnCount) {
            throw new SQLException(
                    String.format(
                            "Invalid column index %d, column count is %d", column, columnCount));
        }
        SQLException e = failures.get(key(method, column - 1));
        if (e != null) {
            throw e;
        }
    }

    @Override
    public int getColumnCount() {
        return columnCount;
    }

    @Override
    public boolean isAutoIncrement(int column) throws SQLException {
        checkColumn(column, M_AUTO_INCREMENT);
        return autoIncrement[column - 1];
    }

    @Override
    public boolean isCaseSensitive(int column) throws SQLException {
        checkColumn(column, M_CASE_SENSITIVE);
        return caseSensitive[column - 1];
    }

    @Override
    public boolean isSearchable(int column) throws SQLException {
        checkColumn(column, M_SEARCHABLE);
        return searchable[column - 1];
    }

    @Override
    public boolean isCurrency(int column) throws SQLException {
        checkColumn(column, M_CURRENCY);
        return currency[column - 1];
    }

    @Override
    public int isNullable(int column) throws SQLException {
        checkColumn(column, M_NULLABLE);
        return nullable[column - 1];
    }

    @Override
    public boolean isSigned(int column) throws SQLException {
        checkColumn(column, M_SIGNED);
        return signed[column - 1];
    }

    @Override
    public int getColumnDisplaySize(int column) throws SQLException {
        checkColumn(column, M_DISPLAY_SIZE);
        return displaySize[column - 1];
    }

    @Override
    public String getColumnLabel(int column) throws SQLException {
        checkColumn(column, M_LABEL);
        return label[column - 1];
    }

    @Override
    public String getColumnName(int column) throws SQLException {
        checkColumn(column, M_NAME);
        return name[column - 1];
    }

    @Override
    public String getSchemaName(int column) throws SQLException {
        checkColumn(column, M_SCHEMA_NAME);
        return schemaName[column - 1];
    }

    @Override
    public int getPrecision(int column) throws SQLException {
        checkColumn(column, M_PRECISION);
        return precision[column - 1];
    }

    @Override
    public int getScale(int column) throws SQLException {
        checkColumn(column, M_SCALE);
        return scale[column - 1];
    }

    @Override
    public String getTableName(int column) throws SQLException {
        checkColumn(column, M_TABLE_NAME);
        return tableName[column - 1];
    }

    @Override
    public String getCatalogName(int column) throws SQLException {
        checkColumn(column, M_CATALOG_NAME);
        return catalogName[column - 1];
    }

    @Override
    public int getColumnType(int column) throws SQLException {
        checkColumn(column, M_COLUMN_TYPE);
        return columnType[column - 1];
    }

    @Override
    public String getColumnTypeName(int column) throws SQLException {
        checkColumn(column, M_TYPE_NAME);
        return typeName[column - 1];
    }

    @Override
    public boolean isReadOnly(int column) throws SQLException {
        checkColumn(column, M_READ_ONLY);
        return readOnly[column - 1];
    }

    @Override
    public boolean isWritable(int column) throws SQLException {
        checkColumn(column, M_WRITABLE);
        return writable[column - 1];
    }

    @Override
    public boolean isDefinitelyWritable(int column) throws SQLException {
        checkColumn(column, M_DEFINITELY_WRITABLE);
        return definitelyWritable[column - 1];
    }

    @Override
    public String getColumnClassName(int column) throws SQLException {
        checkColumn(column, M_COLUMN_CLASS_NAME);
        return columnClassName[column - 1];
    }

    @Override
    public <T> T unwrap(Class<T> iface) throws SQLException {
        if (iface != null && iface.isAssignableFrom(getClass())) {
            return iface.cast(this);
        }
        throw new SQLException("Cannot unwrap to " + iface);
    }

    @Override
    public boolean isWrapperFor(Class<?> iface) {
        return iface != null && iface.isAssignableFrom(getClass());
    }
}
