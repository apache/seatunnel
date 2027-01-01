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

package org.apache.seatunnel.connectors.seatunnel.jdbc.catalog.utils;

import org.apache.seatunnel.shade.org.apache.commons.lang3.StringUtils;
import org.apache.seatunnel.shade.org.apache.commons.lang3.tuple.Pair;

import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.Column;
import org.apache.seatunnel.api.table.catalog.ConstraintKey;
import org.apache.seatunnel.api.table.catalog.PrimaryKey;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.common.exception.CommonError;
import org.apache.seatunnel.common.exception.CommonErrorCode;
import org.apache.seatunnel.common.exception.SeaTunnelRuntimeException;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.JdbcDialect;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.JdbcDialectTypeMapper;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.dialectenum.FieldIdeEnum;

import org.apache.commons.collections4.CollectionUtils;

import lombok.extern.slf4j.Slf4j;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.stream.Collectors;

@Slf4j
public class CatalogUtils {
    public static String getFieldIde(String identifier, String fieldIde) {
        if (StringUtils.isBlank(fieldIde)) {
            return identifier;
        }
        // Locale.ROOT: under a Turkish or Azerbaijani default locale, upper casing "original"
        // gives a dotted capital I that matches no FieldIdeEnum constant, and identifiers that
        // contain i or I would change differently from every other worker.
        switch (FieldIdeEnum.valueOf(fieldIde.toUpperCase(Locale.ROOT))) {
            case LOWERCASE:
                return identifier.toLowerCase(Locale.ROOT);
            case UPPERCASE:
                return identifier.toUpperCase(Locale.ROOT);
            default:
                return identifier;
        }
    }

    public static String quoteIdentifier(String identifier, String fieldIde, String quote) {
        if (identifier.contains(".")) {
            String[] parts = identifier.split("\\.");
            StringBuilder sb = new StringBuilder();
            for (int i = 0; i < parts.length - 1; i++) {
                sb.append(quote).append(parts[i]).append(quote).append(".");
            }
            return sb.append(quote)
                    .append(getFieldIde(parts[parts.length - 1], fieldIde))
                    .append(quote)
                    .toString();
        }

        return quote + getFieldIde(identifier, fieldIde) + quote;
    }

    public static String quoteIdentifier(String identifier, String fieldIde) {
        return getFieldIde(identifier, fieldIde);
    }

    public static String quoteTableIdentifier(String identifier, String fieldIde) {
        if (identifier.contains(".")) {
            String[] parts = identifier.split("\\.");
            StringBuilder sb = new StringBuilder();
            for (int i = 0; i < parts.length - 1; i++) {
                sb.append(parts[i]).append(".");
            }
            return sb.append(getFieldIde(parts[parts.length - 1], fieldIde)).toString();
        }

        return getFieldIde(identifier, fieldIde);
    }

    public static Optional<String> getTableComment(DatabaseMetaData metaData, TablePath tablePath)
            throws SQLException {
        try (ResultSet rs =
                metaData.getTables(
                        tablePath.getDatabaseName(),
                        tablePath.getSchemaName(),
                        tablePath.getTableName(),
                        new String[] {"TABLE"})) {
            if (rs.next()) {
                return Optional.ofNullable(rs.getString("REMARKS"));
            }
        }
        return Optional.empty();
    }

    public static Optional<PrimaryKey> getPrimaryKey(DatabaseMetaData metaData, TablePath tablePath)
            throws SQLException {
        // According to the Javadoc of java.sql.DatabaseMetaData#getPrimaryKeys,
        // the returned primary key columns are ordered by COLUMN_NAME, not by KEY_SEQ.
        // We need to sort them based on the KEY_SEQ value.
        // seq -> column name
        List<Pair<Integer, String>> primaryKeyColumns = new ArrayList<>();
        String pkName = null;
        try (ResultSet rs =
                metaData.getPrimaryKeys(
                        tablePath.getDatabaseName(),
                        tablePath.getSchemaName(),
                        tablePath.getTableName())) {

            while (rs.next()) {
                String columnName = rs.getString("COLUMN_NAME");
                // all the PK_NAME should be the same
                pkName = cleanKeyName(rs.getString("PK_NAME"));
                int keySeq = rs.getInt("KEY_SEQ");
                // KEY_SEQ is 1-based index
                primaryKeyColumns.add(Pair.of(keySeq, columnName));
            }
        }
        // initialize size
        List<String> pkFields =
                primaryKeyColumns.stream()
                        .sorted(Comparator.comparingInt(Pair::getKey))
                        .map(Pair::getValue)
                        .distinct()
                        .collect(Collectors.toList());
        if (CollectionUtils.isEmpty(pkFields)) {
            return Optional.empty();
        }
        return Optional.of(PrimaryKey.of(pkName, pkFields));
    }

    public static List<ConstraintKey> getConstraintKeys(
            DatabaseMetaData metadata, TablePath tablePath) throws SQLException {
        try {
            // We set approximate to true to avoid querying the statistics table, which is slow.
            try (ResultSet resultSet =
                    metadata.getIndexInfo(
                            tablePath.getDatabaseName(),
                            tablePath.getSchemaName(),
                            tablePath.getTableName(),
                            false,
                            true)) {
                // index name -> index
                Map<String, ConstraintKey> constraintKeyMap = new HashMap<>();
                while (resultSet.next()) {
                    String columnName = resultSet.getString("COLUMN_NAME");
                    if (columnName == null) {
                        continue;
                    }
                    String indexName = cleanKeyName(resultSet.getString("INDEX_NAME"));
                    boolean noUnique = resultSet.getBoolean("NON_UNIQUE");

                    ConstraintKey constraintKey =
                            constraintKeyMap.computeIfAbsent(
                                    indexName,
                                    s -> {
                                        ConstraintKey.ConstraintType constraintType =
                                                ConstraintKey.ConstraintType.INDEX_KEY;
                                        if (!noUnique) {
                                            constraintType =
                                                    ConstraintKey.ConstraintType.UNIQUE_KEY;
                                        }
                                        return ConstraintKey.of(
                                                constraintType, indexName, new ArrayList<>());
                                    });

                    ConstraintKey.ColumnSortType sortType =
                            "A".equalsIgnoreCase(resultSet.getString("ASC_OR_DESC"))
                                    ? ConstraintKey.ColumnSortType.ASC
                                    : ConstraintKey.ColumnSortType.DESC;
                    ConstraintKey.ConstraintKeyColumn constraintKeyColumn =
                            new ConstraintKey.ConstraintKeyColumn(columnName, sortType);
                    constraintKey.getColumnNames().add(constraintKeyColumn);
                }
                return new ArrayList<>(constraintKeyMap.values());
            }
        } catch (SQLException e) {
            // Some JDBC drivers (e.g., Hive/Inceptor) do not fully support getIndexInfo()
            // Return empty list as index information is not mandatory for table schema
            log.warn(
                    "Failed to get index info for table {}, returning empty constraint keys. Error: {}",
                    tablePath,
                    e.getMessage());
            return Collections.emptyList();
        }
    }

    private static String cleanKeyName(String keyName) {
        if (keyName != null) {
            // only keep the characters that are valid in an index name
            keyName = keyName.replaceAll("[^a-zA-Z0-9_]", "");
            keyName = keyName.replaceAll("^_+", "");
        }
        return keyName;
    }

    public static TableSchema getTableSchema(
            DatabaseMetaData metadata, TablePath tablePath, JdbcDialectTypeMapper typeMapper)
            throws SQLException {
        return getTableSchema(metadata, tablePath, typeMapper, getPrimaryKey(metadata, tablePath));
    }

    public static TableSchema getTableSchema(
            DatabaseMetaData metadata, TablePath tablePath, JdbcDialect dialect)
            throws SQLException {
        Optional<PrimaryKey> primaryKey =
                dialect.supportsPrimaryKeyMetadata()
                        ? getPrimaryKey(metadata, tablePath)
                        : Optional.empty();
        return getTableSchema(metadata, tablePath, dialect.getJdbcDialectTypeMapper(), primaryKey);
    }

    private static TableSchema getTableSchema(
            DatabaseMetaData metadata,
            TablePath tablePath,
            JdbcDialectTypeMapper typeMapper,
            Optional<PrimaryKey> primaryKey)
            throws SQLException {
        List<ConstraintKey> constraintKeys = getConstraintKeys(metadata, tablePath);
        List<Column> columns;
        try {
            columns =
                    typeMapper.mappingColumn(
                            metadata,
                            tablePath.getDatabaseName(),
                            tablePath.getSchemaName(),
                            tablePath.getTableName(),
                            null);
        } catch (UnsupportedOperationException e) {
            columns = JdbcColumnConverter.convert(metadata, tablePath);
        }
        return TableSchema.builder()
                .primaryKey(primaryKey.orElse(null))
                .constraintKey(constraintKeys)
                .columns(columns)
                .build();
    }

    public static CatalogTable getCatalogTable(
            Connection connection, TablePath tablePath, JdbcDialectTypeMapper typeMapper)
            throws SQLException {
        return getCatalogTable(connection, tablePath, typeMapper, new ArrayList<>());
    }

    public static CatalogTable getCatalogTable(
            Connection connection,
            TablePath tablePath,
            JdbcDialectTypeMapper typeMapper,
            List<String> partitionKeys)
            throws SQLException {
        DatabaseMetaData metadata = connection.getMetaData();
        TableSchema tableSchema = getTableSchema(metadata, tablePath, typeMapper);
        return getCatalogTable(tablePath, tableSchema, partitionKeys);
    }

    public static CatalogTable getCatalogTable(
            Connection connection, TablePath tablePath, JdbcDialect dialect) throws SQLException {
        List<String> partitionKeys = dialect.getPartitionKeys(connection, tablePath);
        DatabaseMetaData metadata = connection.getMetaData();
        TableSchema tableSchema = getTableSchema(metadata, tablePath, dialect);
        return getCatalogTable(tablePath, tableSchema, partitionKeys);
    }

    private static CatalogTable getCatalogTable(
            TablePath tablePath, TableSchema tableSchema, List<String> partitionKeys) {
        String catalogName = "jdbc_catalog";
        return CatalogTable.of(
                TableIdentifier.of(
                        catalogName,
                        tablePath.getDatabaseName(),
                        tablePath.getSchemaName(),
                        tablePath.getTableName()),
                tableSchema,
                new HashMap<>(),
                partitionKeys,
                "",
                catalogName);
    }

    public static CatalogTable getCatalogTable(ResultSetMetaData resultSetMetaData, String sqlQuery)
            throws SQLException {
        return getCatalogTable(
                resultSetMetaData,
                (BiFunction<ResultSetMetaData, Integer, Column>)
                        (metadata, index) -> {
                            try {
                                return JdbcColumnConverter.convert(metadata, index);
                            } catch (SQLException e) {
                                throw new RuntimeException(e);
                            }
                        },
                sqlQuery);
    }

    public static CatalogTable getCatalogTable(
            ResultSetMetaData metadata, JdbcDialectTypeMapper typeMapper, String sqlQuery)
            throws SQLException {
        return getCatalogTable(
                metadata,
                (BiFunction<ResultSetMetaData, Integer, Column>)
                        (resultSetMetaData, index) -> {
                            try {
                                return typeMapper.mappingColumn(resultSetMetaData, index);
                            } catch (SQLException e) {
                                throw new RuntimeException(e);
                            }
                        },
                sqlQuery);
    }

    /**
     * Resolves a single physical table for metadata merging only when every result column has the
     * same table origin and retains its physical name. A renamed column can otherwise inherit
     * another column's comments or keys when the merge matches by label.
     */
    public static Optional<TablePath> getSinglePhysicalTablePath(ResultSetMetaData metadata) {
        if (metadata == null) {
            return Optional.empty();
        }
        try {
            int columnCount = metadata.getColumnCount();
            if (columnCount == 0) {
                return Optional.empty();
            }
            TablePath tablePath = getPhysicalTablePath(metadata, 1);
            if (tablePath == null) {
                return Optional.empty();
            }
            for (int index = 2; index <= columnCount; index++) {
                if (!tablePath.equals(getPhysicalTablePath(metadata, index))) {
                    return Optional.empty();
                }
            }
            return Optional.of(tablePath);
        } catch (SQLException e) {
            log.warn(
                    "Failed to verify the physical table of the query result metadata, skip merging underlying table metadata",
                    e);
            return Optional.empty();
        }
    }

    /**
     * Returns the origin table path for an unrenamed column, or {@code null} when its physical name
     * or table cannot be verified (for example expression columns, or drivers such as Oracle/SQL
     * Server/DuckDB that leave {@link ResultSetMetaData#getTableName(int)} blank). Blank
     * catalog/schema values are normalized to {@code null}; filling them from a dialect default
     * (database or schema) is the caller's responsibility, since only the caller knows how the
     * target catalog maps namespaces.
     */
    private static TablePath getPhysicalTablePath(ResultSetMetaData metadata, int columnIndex)
            throws SQLException {
        String tableName = metadata.getTableName(columnIndex);
        if (StringUtils.isBlank(tableName)) {
            return null;
        }
        String columnName = metadata.getColumnName(columnIndex);
        if (StringUtils.isBlank(columnName)
                || !columnName.equals(metadata.getColumnLabel(columnIndex))) {
            return null;
        }
        return TablePath.of(
                StringUtils.defaultIfBlank(metadata.getCatalogName(columnIndex), null),
                StringUtils.defaultIfBlank(metadata.getSchemaName(columnIndex), null),
                tableName);
    }

    public static CatalogTable getCatalogTable(
            ResultSetMetaData metadata,
            BiFunction<ResultSetMetaData, Integer, Column> columnConverter,
            String sqlQuery)
            throws SQLException {
        TableSchema.Builder schemaBuilder = TableSchema.builder();
        Map<String, String> unsupported = new LinkedHashMap<>();
        String tableName = null;
        String databaseName = null;
        String schemaName = null;
        try {
            tableName = metadata.getTableName(1);
            databaseName = metadata.getCatalogName(1);
            schemaName = metadata.getSchemaName(1);
        } catch (SQLException ignored) {
        }
        for (int index = 1; index <= metadata.getColumnCount(); index++) {
            try {
                Column column = columnConverter.apply(metadata, index);
                schemaBuilder.column(column);
            } catch (SeaTunnelRuntimeException e) {
                if (e.getSeaTunnelErrorCode()
                        .equals(CommonErrorCode.CONVERT_TO_SEATUNNEL_TYPE_ERROR_SIMPLE)) {
                    unsupported.put(e.getParams().get("field"), e.getParams().get("dataType"));
                } else {
                    throw e;
                }
            }
        }
        if (!unsupported.isEmpty()) {
            throw CommonError.getCatalogTableWithUnsupportedType("UNKNOWN", sqlQuery, unsupported);
        }
        String catalogName = "jdbc_catalog";
        databaseName = StringUtils.isBlank(databaseName) ? null : databaseName;
        schemaName = StringUtils.isBlank(schemaName) ? null : schemaName;
        TablePath tablePath =
                StringUtils.isBlank(tableName)
                        ? TablePath.DEFAULT
                        : TablePath.of(databaseName, schemaName, tableName);
        return CatalogTable.of(
                TableIdentifier.of(catalogName, tablePath),
                schemaBuilder.build(),
                new HashMap<>(),
                new ArrayList<>(),
                "",
                catalogName);
    }

    public static CatalogTable getCatalogTable(
            Connection connection, String sqlQuery, JdbcDialectTypeMapper typeMapper)
            throws SQLException {
        try (PreparedStatement ps = connection.prepareStatement(sqlQuery)) {
            ResultSetMetaData resultSetMetaData = ps.getMetaData();
            CatalogTable catalogTable = getCatalogTable(resultSetMetaData, typeMapper, sqlQuery);

            PrimaryKey primaryKey = extractPrimaryKey(connection, resultSetMetaData, sqlQuery);
            if (primaryKey == null) {
                return catalogTable;
            }

            Set<String> queryColumns =
                    catalogTable.getTableSchema().getColumns().stream()
                            .map(Column::getName)
                            .collect(Collectors.toSet());
            if (!queryColumns.containsAll(primaryKey.getColumnNames())) {
                return catalogTable;
            }

            TableSchema newSchema =
                    TableSchema.builder()
                            .columns(catalogTable.getTableSchema().getColumns())
                            .primaryKey(primaryKey)
                            .constraintKey(catalogTable.getTableSchema().getConstraintKeys())
                            .build();

            return CatalogTable.of(
                    catalogTable.getTableId(),
                    newSchema,
                    catalogTable.getOptions(),
                    catalogTable.getPartitionKeys(),
                    catalogTable.getComment(),
                    catalogTable.getCatalogName());
        }
    }

    /**
     * @param connection
     * @param sqlQuery
     * @return
     * @throws SQLException
     * @deprecated instead by {@link #getCatalogTable(Connection, String, JdbcDialectTypeMapper)}
     */
    @Deprecated
    public static CatalogTable getCatalogTable(Connection connection, String sqlQuery)
            throws SQLException {
        ResultSetMetaData resultSetMetaData;
        try (PreparedStatement ps = connection.prepareStatement(sqlQuery)) {
            resultSetMetaData = ps.getMetaData();
            return getCatalogTable(resultSetMetaData, sqlQuery);
        }
    }

    private static PrimaryKey extractPrimaryKey(
            Connection connection, ResultSetMetaData resultSetMetaData, String sqlQuery) {
        try {
            String tableName = resultSetMetaData.getTableName(1);
            if (StringUtils.isBlank(tableName)) {
                return null;
            }

            String databaseName = resultSetMetaData.getCatalogName(1);
            String schemaName = resultSetMetaData.getSchemaName(1);
            DatabaseMetaData dbMetaData = connection.getMetaData();

            TablePath tablePath =
                    TablePath.of(
                            StringUtils.isBlank(databaseName) ? null : databaseName,
                            StringUtils.isBlank(schemaName) ? null : schemaName,
                            tableName);

            return getPrimaryKey(dbMetaData, tablePath).orElse(null);
        } catch (SQLException e) {
            log.debug(
                    "Failed to extract primary key from database metadata for sql: {}",
                    sqlQuery,
                    e);
            return null;
        }
    }
}
