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

package org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.psql;

import org.apache.seatunnel.shade.org.apache.commons.lang3.StringUtils;

import org.apache.seatunnel.api.common.SeaTunnelAPIErrorCode;
import org.apache.seatunnel.api.table.catalog.Column;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.converter.BasicTypeDefine;
import org.apache.seatunnel.api.table.converter.TypeConverter;
import org.apache.seatunnel.api.table.schema.event.AlterTableAddColumnEvent;
import org.apache.seatunnel.api.table.schema.event.AlterTableChangeColumnEvent;
import org.apache.seatunnel.api.table.schema.event.AlterTableModifyColumnEvent;
import org.apache.seatunnel.connectors.seatunnel.jdbc.catalog.psql.PostgresCatalog;
import org.apache.seatunnel.connectors.seatunnel.jdbc.exception.JdbcConnectorException;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.condition.UpdateCondition;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.converter.JdbcRowConverter;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.DatabaseIdentifier;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.JdbcDialect;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.JdbcDialectTypeMapper;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.SQLUtils;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.dialectenum.FieldIdeEnum;
import org.apache.seatunnel.connectors.seatunnel.jdbc.source.JdbcSourceTable;

import lombok.extern.slf4j.Slf4j;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

import static org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.psql.PostgresTypeConverter.PG_CHAR;
import static org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.psql.PostgresTypeConverter.PG_CHARACTER;
import static org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.psql.PostgresTypeConverter.PG_TEXT;
import static org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.psql.PostgresTypeConverter.PG_VARCHAR;
import static org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.psql.PostgresTypeConverter.PG_XML;

@Slf4j
public class PostgresDialect implements JdbcDialect {

    private static final long serialVersionUID = -5834746193472465218L;
    public static final int DEFAULT_POSTGRES_FETCH_SIZE = 128;

    public static final String UPDATE_CONDITION_TARGET_ALIAS = "target";

    /** PostgreSQL FILLFACTOR legal range (inclusive): 10-100. */
    private static final int FILLFACTOR_MIN = 10;

    private static final int FILLFACTOR_MAX = 100;

    private static final Set<String> SUPPORTED_TABLE_OPTIONS =
            Collections.unmodifiableSet(
                    new LinkedHashSet<>(
                            Arrays.asList(
                                    PostgresCatalog.TABLE_OPTION_TABLESPACE,
                                    PostgresCatalog.TABLE_OPTION_FILLFACTOR)));

    public String fieldIde = FieldIdeEnum.ORIGINAL.getValue();

    private final boolean numericSpecialValueAsNull;

    public PostgresDialect() {
        this(FieldIdeEnum.ORIGINAL.getValue());
    }

    public PostgresDialect(String fieldIde) {
        this(fieldIde, false);
    }

    public PostgresDialect(String fieldIde, boolean numericSpecialValueAsNull) {
        this.fieldIde = fieldIde;
        this.numericSpecialValueAsNull = numericSpecialValueAsNull;
    }

    @Override
    public String dialectName() {
        return DatabaseIdentifier.POSTGRESQL;
    }

    @Override
    public JdbcRowConverter getRowConverter() {
        return new PostgresJdbcRowConverter(numericSpecialValueAsNull);
    }

    @Override
    public JdbcDialectTypeMapper getJdbcDialectTypeMapper() {
        return new PostgresTypeMapper();
    }

    @Override
    public String hashModForField(String nativeType, String fieldName, int mod) {
        String quoteFieldName = quoteIdentifier(fieldName);
        if (StringUtils.isNotBlank(nativeType)) {
            quoteFieldName = convertType(quoteFieldName, nativeType);
        }
        return "(ABS(HASHTEXT(" + quoteFieldName + ")) % " + mod + ")";
    }

    @Override
    public String hashModForField(String fieldName, int mod) {
        return hashModForField(null, fieldName, mod);
    }

    @Override
    public Object queryNextChunkMax(
            Connection connection,
            JdbcSourceTable table,
            String columnName,
            int chunkSize,
            Object includedLowerBound)
            throws SQLException {
        Map<String, Column> columns =
                table.getCatalogTable().getTableSchema().getColumns().stream()
                        .collect(Collectors.toMap(c -> c.getName(), c -> c));
        Column column = columns.get(columnName);

        String quotedColumn = quoteIdentifier(columnName);
        quotedColumn = convertType(quotedColumn, column.getSourceType());
        String sqlQuery;
        if (StringUtils.isNotBlank(table.getQuery())) {
            sqlQuery =
                    String.format(
                            "SELECT MAX(%s) FROM ("
                                    + "SELECT %s FROM (%s) AS T1 WHERE %s >= ? ORDER BY %s ASC LIMIT %s"
                                    + ") AS T2",
                            quotedColumn,
                            quotedColumn,
                            table.getQuery(),
                            quotedColumn,
                            quotedColumn,
                            chunkSize);
        } else {
            sqlQuery =
                    String.format(
                            "SELECT MAX(%s) FROM ("
                                    + "SELECT %s FROM %s WHERE %s >= ? ORDER BY %s ASC LIMIT %s"
                                    + ") AS T",
                            quotedColumn,
                            quotedColumn,
                            tableIdentifier(table.getTablePath()),
                            quotedColumn,
                            quotedColumn,
                            chunkSize);
        }
        try (PreparedStatement ps = connection.prepareStatement(sqlQuery)) {
            ps.setObject(1, includedLowerBound);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    return rs.getObject(1);
                } else {
                    // this should never happen
                    throw new SQLException(
                            String.format("No result returned after running query [%s]", sqlQuery));
                }
            }
        }
    }

    @Override
    public Optional<String> getUpsertStatement(
            String database, String tableName, String[] fieldNames, String[] pkNames) {
        String uniqueColumns =
                Arrays.stream(pkNames).map(this::quoteIdentifier).collect(Collectors.joining(", "));
        final Set<String> pkNamesSet = new HashSet<>(Arrays.asList(pkNames));
        String updateClause =
                Arrays.stream(fieldNames)
                        .filter(fieldName -> !pkNamesSet.contains(fieldName))
                        .map(
                                fieldName ->
                                        quoteIdentifier(fieldName)
                                                + "=EXCLUDED."
                                                + quoteIdentifier(fieldName))
                        .collect(Collectors.joining(", "));
        String conflictAction =
                updateClause.isEmpty()
                        ? "DO NOTHING"
                        : String.format("DO UPDATE SET %s", updateClause);
        String upsertSQL =
                String.format(
                        "%s ON CONFLICT (%s) %s",
                        getInsertIntoStatement(database, tableName, fieldNames),
                        uniqueColumns,
                        conflictAction);
        return Optional.of(upsertSQL);
    }

    /**
     * Builds the upsert statement for {@code update_condition_sql}. The condition is added to the
     * update branch only, so a new key is always inserted. {@code EXCLUDED} is the incoming row and
     * {@value #UPDATE_CONDITION_TARGET_ALIAS} the stored one.
     */
    public String getConditionalUpsertStatement(
            String database,
            String tableName,
            String[] fieldNames,
            String[] pkNames,
            UpdateCondition condition) {
        String columns =
                Arrays.stream(fieldNames)
                        .map(this::quoteColumnName)
                        .collect(Collectors.joining(", "));
        String placeholders =
                Arrays.stream(fieldNames)
                        .map(fieldName -> ":" + fieldName)
                        .collect(Collectors.joining(", "));
        String uniqueColumns =
                Arrays.stream(pkNames).map(this::quoteColumnName).collect(Collectors.joining(", "));
        final Set<String> pkNamesSet = new HashSet<>(Arrays.asList(pkNames));
        String updateClause =
                Arrays.stream(fieldNames)
                        .filter(fieldName -> !pkNamesSet.contains(fieldName))
                        .map(
                                fieldName ->
                                        quoteColumnName(fieldName)
                                                + "=EXCLUDED."
                                                + quoteColumnName(fieldName))
                        .collect(Collectors.joining(", "));
        // When every written column is a key column there is nothing to update.
        String conflictAction =
                updateClause.isEmpty()
                        ? "DO NOTHING"
                        : String.format(
                                "DO UPDATE SET %s WHERE (%s)",
                                updateClause,
                                condition.toSql(
                                        this::quoteColumnName,
                                        "EXCLUDED",
                                        UPDATE_CONDITION_TARGET_ALIAS));
        return String.format(
                "INSERT INTO %s AS %s (%s) VALUES (%s) ON CONFLICT (%s) %s",
                quoteRelationName(database, tableName),
                UPDATE_CONDITION_TARGET_ALIAS,
                columns,
                placeholders,
                uniqueColumns,
                conflictAction);
    }

    /** The delete statement used with {@code update_condition_sql}. */
    public String getConditionalDeleteStatement(
            String database, String tableName, String[] pkNames) {
        String conditionClause =
                Arrays.stream(pkNames)
                        .map(pkName -> quoteColumnName(pkName) + " = :" + pkName)
                        .collect(Collectors.joining(" AND "));
        return String.format(
                "DELETE FROM %s WHERE %s", quoteRelationName(database, tableName), conditionClause);
    }

    /**
     * Quotes one column name literally. Unlike {@link #quoteIdentifier(String)}, a dot is part of
     * the name and a double quote is escaped.
     */
    private String quoteColumnName(String columnName) {
        return quoteLiterally(getFieldIde(columnName, fieldIde));
    }

    /**
     * Quotes {@code database} and {@code tableName} like {@link #tableIdentifier(String, String)},
     * which splits the table name at dots into schema and table, but escapes a double quote in each
     * part.
     */
    private String quoteRelationName(String database, String tableName) {
        String[] parts = tableName.split("\\.");
        StringBuilder relation = new StringBuilder(quoteLiterally(database));
        for (int i = 0; i < parts.length - 1; i++) {
            relation.append('.').append(quoteLiterally(parts[i]));
        }
        return relation.append('.')
                .append(quoteLiterally(getFieldIde(parts[parts.length - 1], fieldIde)))
                .toString();
    }

    private static String quoteLiterally(String name) {
        return "\"" + name.replace("\"", "\"\"") + "\"";
    }

    @Override
    public PreparedStatement creatPreparedStatement(
            Connection connection, String queryTemplate, int fetchSize) throws SQLException {
        // use cursor mode, reference:
        // https://jdbc.postgresql.org/documentation/query/#getting-results-based-on-a-cursor
        connection.setAutoCommit(false);
        PreparedStatement statement =
                connection.prepareStatement(
                        queryTemplate, ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY);
        if (fetchSize > 0) {
            statement.setFetchSize(fetchSize);
        } else {
            statement.setFetchSize(DEFAULT_POSTGRES_FETCH_SIZE);
        }
        return statement;
    }

    @Override
    public String tableIdentifier(String database, String tableName) {
        // resolve pg database name upper or lower not recognised
        return quoteDatabaseIdentifier(database) + "." + quoteIdentifier(tableName);
    }

    @Override
    public String quoteIdentifier(String identifier) {
        if (identifier.contains(".")) {
            String[] parts = identifier.split("\\.");
            StringBuilder sb = new StringBuilder();
            for (int i = 0; i < parts.length - 1; i++) {
                sb.append("\"").append(parts[i]).append("\"").append(".");
            }
            return sb.append("\"")
                    .append(getFieldIde(parts[parts.length - 1], fieldIde))
                    .append("\"")
                    .toString();
        }

        return "\"" + getFieldIde(identifier, fieldIde) + "\"";
    }

    @Override
    public String tableIdentifier(TablePath tablePath) {
        return tablePath.getFullNameWithQuoted("\"");
    }

    @Override
    public String quoteDatabaseIdentifier(String identifier) {
        return "\"" + identifier + "\"";
    }

    @Override
    public TablePath parse(String tablePath) {
        return TablePath.of(tablePath, true);
    }

    @Override
    public Long approximateRowCntStatement(Connection connection, JdbcSourceTable table)
            throws SQLException {

        // 1. If no query is configured, use TABLE STATUS.
        // 2. If a query is configured but does not contain a WHERE clause and tablePath is
        // configured, use TABLE STATUS.
        // 3. If a query is configured with a WHERE clause, or a query statement is configured but
        // tablePath is TablePath.DEFAULT, use COUNT(*).

        boolean useTableStats =
                StringUtils.isBlank(table.getQuery())
                        || (!table.getQuery().toLowerCase().contains("where")
                                && table.getTablePath() != null
                                && !TablePath.DEFAULT
                                        .getFullName()
                                        .equals(table.getTablePath().getFullName()));
        if (useTableStats) {
            // Partitioned tables keep their reltuples entry on the parent relation, whose
            // relkind is 'p' rather than 'r'. Include both kinds here, otherwise the lookup
            // returns no row for a partitioned table and split generation fails.
            String rowCountQuery =
                    String.format(
                            "SELECT reltuples FROM pg_class r WHERE relkind IN ('r', 'p') AND relname = '%s';",
                            table.getTablePath().getTableName());
            try (Statement stmt = connection.createStatement()) {
                log.info("Split Chunk, approximateRowCntStatement: {}", rowCountQuery);
                try (ResultSet rs = stmt.executeQuery(rowCountQuery)) {
                    if (!rs.next()) {
                        throw new SQLException(
                                String.format(
                                        "No result returned after running query [%s]",
                                        rowCountQuery));
                    }
                    return rs.getLong(1);
                }
            }
        }
        return SQLUtils.countForSubquery(connection, table.getQuery());
    }

    @Override
    public TypeConverter<BasicTypeDefine> getTypeConverter() {
        return PostgresTypeConverter.INSTANCE;
    }

    @Override
    public void applySchemaChange(
            Connection connection, TablePath tablePath, AlterTableAddColumnEvent event)
            throws SQLException {
        List<String> ddlSQL = new ArrayList<>();
        ddlSQL.add(buildAddColumnSQL(tablePath, event));

        if (event.getColumn().getComment() != null) {
            ddlSQL.add(buildColumnCommentSQL(tablePath, event.getColumn()));
        }
        executeDDL(connection, ddlSQL);
    }

    @Override
    public void applySchemaChange(
            Connection connection, TablePath tablePath, AlterTableChangeColumnEvent event)
            throws SQLException {
        List<String> ddlSQL = new ArrayList<>();
        if (event.getOldColumn() != null
                && !(event.getColumn().getName().equals(event.getOldColumn()))) {
            StringBuilder sqlBuilder =
                    new StringBuilder()
                            .append("ALTER TABLE ")
                            .append(tableIdentifier(tablePath))
                            .append(" RENAME COLUMN ")
                            .append(quoteIdentifier(event.getOldColumn()))
                            .append(" TO ")
                            .append(quoteIdentifier(event.getColumn().getName()));
            ddlSQL.add(sqlBuilder.toString());
        }

        executeDDL(connection, ddlSQL);

        if (event.getColumn().getDataType() != null) {
            applySchemaChange(
                    connection,
                    tablePath,
                    AlterTableModifyColumnEvent.modify(event.tableIdentifier(), event.getColumn()));
        }
    }

    @Override
    public void applySchemaChange(
            Connection connection, TablePath tablePath, AlterTableModifyColumnEvent event)
            throws SQLException {
        List<String> ddlSQL = buildUpdateColumnSQL(connection, tablePath, event);
        if (event.getColumn().getComment() != null) {
            ddlSQL.add(buildColumnCommentSQL(tablePath, event.getColumn()));
        }
        executeDDL(connection, ddlSQL);
    }

    @Override
    public boolean needsQuotesWithDefaultValue(BasicTypeDefine columnDefine) {
        String pgDataType = columnDefine.getDataType().toLowerCase();
        switch (pgDataType) {
            case PG_CHAR:
            case PG_VARCHAR:
            case PG_TEXT:
            case PG_CHARACTER:
            case PG_XML:
                return true;
            default:
                return false;
        }
    }

    private void executeDDL(Connection connection, List<String> ddlSQL) throws SQLException {
        try (Statement statement = connection.createStatement()) {
            for (String sql : ddlSQL) {
                log.info("Executing DDL SQL: {}", sql);
                statement.execute(sql);
            }
        }
    }

    private String buildAddColumnSQL(TablePath tablePath, AlterTableAddColumnEvent event) {
        Column column = event.getColumn();
        String sourceDialectName = event.getSourceDialectName();
        boolean sameCatalog = StringUtils.equals(dialectName(), sourceDialectName);
        BasicTypeDefine typeDefine = getTypeConverter().reconvert(column);
        String columnType = sameCatalog ? column.getSourceType() : typeDefine.getColumnType();
        StringBuilder sqlBuilder =
                new StringBuilder()
                        .append("ALTER TABLE ")
                        .append(tableIdentifier(tablePath))
                        .append(" ADD ")
                        .append(quoteIdentifier(column.getName()))
                        .append(" ")
                        .append(columnType);
        if (column.getDefaultValue() == null) {
            sqlBuilder.append(" NULL");
        } else {
            if (column.isNullable()) {
                sqlBuilder.append(" NULL");
            } else if (sameCatalog
                    || !isSpecialDefaultValue(typeDefine.getDefaultValue(), sourceDialectName)) {
                sqlBuilder
                        .append(" NOT NULL")
                        .append(" ")
                        .append(sqlClauseWithDefaultValue(typeDefine, sourceDialectName));
            } else {
                log.warn(
                        "Skipping unsupported default value for column {} in table {}.",
                        column.getName(),
                        tablePath.getFullName());
                sqlBuilder.append(" NULL");
            }
        }
        return sqlBuilder.toString();
    }

    private List<String> buildUpdateColumnSQL(
            Connection connection, TablePath tablePath, AlterTableModifyColumnEvent event)
            throws SQLException {
        List<String> ddlSQl = new ArrayList<>();
        Column column = event.getColumn();
        String sourceDialectName = event.getSourceDialectName();
        boolean sameCatalog = StringUtils.equals(dialectName(), sourceDialectName);
        BasicTypeDefine typeDefine = getTypeConverter().reconvert(column);
        String columnType = sameCatalog ? column.getSourceType() : typeDefine.getColumnType();
        StringBuilder sqlBuilder =
                new StringBuilder()
                        .append("ALTER TABLE ")
                        .append(tableIdentifier(tablePath))
                        .append(" ALTER COLUMN ")
                        .append(quoteIdentifier(column.getName()))
                        .append(" ")
                        .append("TYPE ")
                        .append(columnType);
        ddlSQl.add(sqlBuilder.toString());
        boolean targetColumnNullable = columnIsNullable(connection, tablePath, column.getName());
        if (column.isNullable() != targetColumnNullable) {
            ddlSQl.add(
                    String.format(
                            "ALTER TABLE %s ALTER COLUMN %s %s NOT NULL",
                            tablePath,
                            quoteIdentifier(column.getName()),
                            column.isNullable() ? "DROP" : "SET"));
        }
        return ddlSQl;
    }

    private String buildColumnCommentSQL(TablePath tablePath, Column column) {
        return String.format(
                "COMMENT ON COLUMN %s.%s IS '%s'",
                tableIdentifier(tablePath), quoteIdentifier(column.getName()), column.getComment());
    }

    private boolean columnIsNullable(Connection connection, TablePath tablePath, String column)
            throws SQLException {
        String selectColumnSQL =
                "SELECT"
                        + "        is_nullable FROM"
                        + "        information_schema.columns c"
                        + "        WHERE c.table_catalog = '"
                        + tablePath.getDatabaseName()
                        + "'"
                        + "        AND c.table_schema = '"
                        + tablePath.getSchemaName()
                        + "'"
                        + "        AND c.table_name = '"
                        + tablePath.getTableName()
                        + "'"
                        + "        AND c.column_name = '"
                        + column
                        + "'";
        try (Statement statement = connection.createStatement()) {
            ResultSet rs = statement.executeQuery(selectColumnSQL);
            if (rs.next()) {
                return rs.getString("is_nullable").equals("YES");
            }
            return false;
        }
    }

    public String convertType(String columnName, String columnType) {
        if (PostgresTypeConverter.PG_UUID.equals(columnType)) {
            return columnName + "::text";
        }
        return columnName;
    }

    @Override
    public void validateTableOptions(Map<String, String> tableOptions) {
        if (tableOptions == null || tableOptions.isEmpty()) {
            return;
        }

        Set<String> unsupportedOptions = new LinkedHashSet<>(tableOptions.keySet());
        unsupportedOptions.removeAll(SUPPORTED_TABLE_OPTIONS);
        if (!unsupportedOptions.isEmpty()) {
            throw new JdbcConnectorException(
                    SeaTunnelAPIErrorCode.CONFIG_VALIDATION_FAILED,
                    String.format(
                            "Unsupported JDBC table_options for dialect '%s': %s. Supported keys: %s",
                            dialectName(),
                            String.join(", ", unsupportedOptions),
                            String.join(", ", SUPPORTED_TABLE_OPTIONS)));
        }

        for (Map.Entry<String, String> entry : tableOptions.entrySet()) {
            String key = entry.getKey();
            String value = entry.getValue();
            if (StringUtils.isBlank(value)) {
                throw new JdbcConnectorException(
                        SeaTunnelAPIErrorCode.CONFIG_VALIDATION_FAILED,
                        String.format(
                                "Invalid JDBC table_options for dialect '%s': key '%s' must not be blank",
                                dialectName(), key));
            }
            String trimmed = value.trim();
            if (PostgresCatalog.TABLE_OPTION_FILLFACTOR.equals(key)) {
                validateFillfactor(trimmed);
            } else if (PostgresCatalog.TABLE_OPTION_TABLESPACE.equals(key)) {
                validateTablespace(trimmed);
            }
        }
    }

    private void validateFillfactor(String value) {
        int fillfactor;
        try {
            fillfactor = Integer.parseInt(value);
        } catch (NumberFormatException e) {
            throw new JdbcConnectorException(
                    SeaTunnelAPIErrorCode.CONFIG_VALIDATION_FAILED,
                    String.format(
                            "Invalid JDBC table_options for dialect '%s': key '%s' must be an integer between %d and %d, but got '%s'",
                            dialectName(),
                            PostgresCatalog.TABLE_OPTION_FILLFACTOR,
                            FILLFACTOR_MIN,
                            FILLFACTOR_MAX,
                            value));
        }
        if (fillfactor < FILLFACTOR_MIN || fillfactor > FILLFACTOR_MAX) {
            throw new JdbcConnectorException(
                    SeaTunnelAPIErrorCode.CONFIG_VALIDATION_FAILED,
                    String.format(
                            "Invalid JDBC table_options for dialect '%s': key '%s' must be an integer between %d and %d, but got '%s'",
                            dialectName(),
                            PostgresCatalog.TABLE_OPTION_FILLFACTOR,
                            FILLFACTOR_MIN,
                            FILLFACTOR_MAX,
                            value));
        }
    }

    private void validateTablespace(String value) {
        // Always emitted as TABLESPACE "...", so reject quote / control chars that break DDL.
        if (value.indexOf('"') >= 0
                || value.indexOf('\n') >= 0
                || value.indexOf('\r') >= 0
                || value.indexOf(';') >= 0) {
            throw new JdbcConnectorException(
                    SeaTunnelAPIErrorCode.CONFIG_VALIDATION_FAILED,
                    String.format(
                            "Invalid JDBC table_options for dialect '%s': key '%s' contains illegal characters: '%s'",
                            dialectName(), PostgresCatalog.TABLE_OPTION_TABLESPACE, value));
        }
    }
}
