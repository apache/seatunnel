/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.seatunnel.connectors.seatunnel.jdbc.catalog.dm;

import org.apache.seatunnel.shade.org.apache.commons.lang3.StringUtils;

import org.apache.seatunnel.api.table.catalog.Catalog;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.Column;
import org.apache.seatunnel.api.table.catalog.PreviewResult;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.catalog.exception.CatalogException;
import org.apache.seatunnel.api.table.catalog.exception.DatabaseNotExistException;
import org.apache.seatunnel.api.table.catalog.exception.TableAlreadyExistException;
import org.apache.seatunnel.api.table.catalog.exception.TableNotExistException;
import org.apache.seatunnel.api.table.converter.BasicTypeDefine;
import org.apache.seatunnel.common.utils.JdbcUrlUtil;
import org.apache.seatunnel.connectors.seatunnel.jdbc.catalog.AbstractJdbcCatalog;
import org.apache.seatunnel.connectors.seatunnel.jdbc.catalog.utils.CatalogUtils;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.dm.DmdbDialect;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.dm.DmdbTypeConverter;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.dm.DmdbTypeMapper;

import lombok.extern.slf4j.Slf4j;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

@Slf4j
public class DamengCatalog extends AbstractJdbcCatalog {

    /** Sink {@code table_options} key for Dameng table tablespace ({@code STORAGE (ON ...)}). */
    public static final String TABLE_OPTION_TABLESPACE = "tablespace";

    /**
     * Sink {@code table_options} key for Dameng page fill factor ({@code STORAGE (FILLFACTOR
     * ...)}).
     */
    public static final String TABLE_OPTION_FILLFACTOR = "fillfactor";

    private static final String INSTANCE_DATABASE_EXISTS_SQL =
            "SELECT name FROM v$database WHERE name = ?";

    private static final String SCHEMA_EXISTS_SQL =
            "SELECT OBJECT_NAME FROM ALL_OBJECTS WHERE OBJECT_TYPE = 'SCH' AND OBJECT_NAME = ?";

    private static final String TABLE_EXISTS_SQL =
            "SELECT OWNER, TABLE_NAME FROM ALL_TABLES WHERE OWNER = ? AND TABLE_NAME = ?"
                    + " UNION ALL SELECT OWNER, VIEW_NAME FROM ALL_VIEWS"
                    + " WHERE OWNER = ? AND VIEW_NAME = ?";

    private static final String SELECT_COLUMNS_SQL =
            "SELECT COLUMNS.COLUMN_NAME, COLUMNS.DATA_TYPE, COLUMNS.DATA_LENGTH, COLUMNS.DATA_PRECISION, COLUMNS.DATA_SCALE "
                    + ", COLUMNS.NULLABLE, COLUMNS.DATA_DEFAULT, COMMENTS.COMMENTS ,"
                    + "COLUMNS.CHAR_LENGTH, SYSCOL.LENGTH$ AS DECLARED_LENGTH, "
                    + "CASE \n"
                    + "        WHEN COLUMNS.DATA_TYPE IN ('CHAR', 'CHARACTER', 'VARCHAR', 'VARCHAR2', 'VARBINARY', 'BINARY') THEN COLUMNS.DATA_TYPE || '(' || COLUMNS.DATA_LENGTH || ')'\n"
                    + "        WHEN COLUMNS.DATA_TYPE IN ('NUMERIC', 'DECIMAL', 'NUMBER') AND COLUMNS.DATA_PRECISION IS NOT NULL AND COLUMNS.DATA_SCALE IS NOT NULL AND COLUMNS.DATA_PRECISION != 0 AND COLUMNS.DATA_SCALE != 0 THEN COLUMNS.DATA_TYPE || '(' || COLUMNS.DATA_PRECISION || ', ' || COLUMNS.DATA_SCALE || ')'\n"
                    + "        ELSE COLUMNS.DATA_TYPE\n"
                    + "    END AS SOURCE_TYPE \n"
                    + "FROM ALL_TAB_COLUMNS COLUMNS "
                    + "LEFT JOIN ALL_COL_COMMENTS COMMENTS "
                    + "ON COLUMNS.OWNER = COMMENTS.SCHEMA_NAME "
                    + "AND COLUMNS.TABLE_NAME = COMMENTS.TABLE_NAME "
                    + "AND COLUMNS.COLUMN_NAME = COMMENTS.COLUMN_NAME "
                    // SYSCOLUMNS.LENGTH$ is the declared length. ALL_TAB_COLUMNS derives
                    // DATA_LENGTH from it as a byte count and leaves CHAR_LENGTH at 0 for
                    // NVARCHAR2, see nationalCharLength.
                    + "LEFT JOIN SYS.SYSOBJECTS SCH "
                    + "ON SCH.NAME = COLUMNS.OWNER AND SCH.TYPE$ = 'SCH' "
                    + "LEFT JOIN SYS.SYSOBJECTS TAB "
                    + "ON TAB.SCHID = SCH.ID AND TAB.NAME = COLUMNS.TABLE_NAME AND TAB.TYPE$ = 'SCHOBJ' "
                    + "LEFT JOIN SYS.SYSCOLUMNS SYSCOL "
                    + "ON SYSCOL.ID = TAB.ID AND SYSCOL.NAME = COLUMNS.COLUMN_NAME "
                    + "WHERE COLUMNS.OWNER = ? "
                    + "AND COLUMNS.TABLE_NAME = ? "
                    + "ORDER BY COLUMNS.COLUMN_ID ASC";

    public DamengCatalog(
            String catalogName,
            String username,
            String pwd,
            JdbcUrlUtil.UrlInfo urlInfo,
            String defaultSchema,
            String driverClass) {
        super(catalogName, username, pwd, urlInfo, defaultSchema, driverClass);
    }

    @Override
    protected void createDatabaseInternal(String databaseName) {
        throw new UnsupportedOperationException();
    }

    @Override
    protected void dropDatabaseInternal(String databaseName) throws CatalogException {
        throw new UnsupportedOperationException();
    }

    @Override
    public String getExistDataSql(TablePath tablePath) {
        return String.format(
                "select * from \"%s\".\"%s\" LIMIT 1",
                tablePath.getSchemaName(), tablePath.getTableName());
    }

    /**
     * Existence check behind the save-mode pre-check, which calls {@link #createDatabase} for a
     * name this method reports as missing.
     *
     * <p>A Dameng instance exposes exactly one database ({@code v$database} always has a single
     * row) and does not support {@code CREATE DATABASE}. Schemas are listed in {@code ALL_OBJECTS}
     * with {@code OBJECT_TYPE = 'SCH'}: creating a user creates a homonymous schema, but {@code
     * CREATE SCHEMA ... AUTHORIZATION ...} can also create a schema owned by a different user, so a
     * user lookup ({@code ALL_USERS}) would miss it. The JDBC sink resolves the configured {@code
     * database} option into {@link TablePath#getDatabaseName()} while {@link
     * DmdbDialect#tableIdentifier(String, String)} quotes it as a schema, so a schema name arrives
     * here and a {@code v$database} lookup alone reports it as missing. The pre-check then reaches
     * {@link #createDatabaseInternal}, which throws {@link UnsupportedOperationException} because a
     * database cannot be created.
     *
     * <p>Accept both the instance database name and an existing schema so a valid schema name is no
     * longer routed into {@link #createDatabaseInternal}. A name matching neither stays
     * non-existent, and the caller keeps failing with the same {@link
     * UnsupportedOperationException} as before.
     *
     * <p>A denied instance probe must not block the schema lookup: an account that may create the
     * target table can still be restricted from the dynamic view, so a failure of {@code
     * v$database} falls through to the schema lookup. If both probes fail, the exception is
     * reported with the instance probe failure attached.
     *
     * <p>Both probes bind the name as a statement parameter, so the configured value is never
     * concatenated into SQL.
     */
    @Override
    public boolean databaseExists(String databaseName) throws CatalogException {
        if (StringUtils.isBlank(databaseName)) {
            return false;
        }
        SQLException instanceProbeFailure = null;
        try {
            if (nameExists(INSTANCE_DATABASE_EXISTS_SQL, databaseName)) {
                return true;
            }
        } catch (SQLException e) {
            instanceProbeFailure = e;
            log.warn(
                    "Catalog {} could not query v$database to check whether {} exists; "
                            + "falling back to the schema lookup",
                    catalogName,
                    databaseName,
                    e);
        }
        try {
            return nameExists(SCHEMA_EXISTS_SQL, databaseName);
        } catch (SQLException e) {
            if (instanceProbeFailure != null) {
                e.addSuppressed(instanceProbeFailure);
            }
            throw new CatalogException(
                    String.format(
                            "Failed to check whether %s exists in catalog %s",
                            databaseName, catalogName),
                    e);
        }
    }

    /** Runs a single-column existence probe with the inspected name bound as a parameter. */
    boolean nameExists(String sql, String name) throws SQLException {
        try (PreparedStatement statement = getConnection(defaultUrl).prepareStatement(sql)) {
            statement.setString(1, name);
            try (ResultSet resultSet = statement.executeQuery()) {
                return resultSet.next();
            }
        }
    }

    /**
     * Fills a blank schema from the database name, mirroring {@link
     * DmdbDialect#tableIdentifier(String, String)} on the write path: the sink's {@code database}
     * option names a Dameng schema, so a non-dotted {@code table} must be resolved in that schema
     * rather than in the connection user's current schema. An explicit schema is always kept.
     */
    private TablePath withSchema(TablePath tablePath) {
        if (StringUtils.isNotBlank(tablePath.getSchemaName())
                || StringUtils.isBlank(tablePath.getDatabaseName())) {
            return tablePath;
        }
        return TablePath.of(
                tablePath.getDatabaseName(), tablePath.getDatabaseName(), tablePath.getTableName());
    }

    /**
     * Existence check behind the save-mode flow and {@link #getTable(TablePath)}: a table or a
     * view. {@code ALL_TABLES} has no views, so a source {@code table_path} naming a view used to
     * fail with {@code TableNotExistException} although the view is readable and {@code
     * ALL_TAB_COLUMNS} lists its columns. {@link #listTables} still lists tables only.
     *
     * <p>The schema and table names are bound as statement parameters, never concatenated into SQL,
     * and a blank schema is filled from the database name by {@link #withSchema(TablePath)}.
     */
    @Override
    public boolean tableExists(TablePath tablePath) throws CatalogException {
        TablePath path = withSchema(tablePath);
        try (PreparedStatement statement =
                getConnection(getUrlFromDatabaseName(path.getDatabaseName()))
                        .prepareStatement(TABLE_EXISTS_SQL)) {
            statement.setString(1, path.getSchemaName());
            statement.setString(2, path.getTableName());
            statement.setString(3, path.getSchemaName());
            statement.setString(4, path.getTableName());
            try (ResultSet resultSet = statement.executeQuery()) {
                return resultSet.next();
            }
        } catch (SQLException e) {
            throw new CatalogException(
                    String.format(
                            "Failed to check whether table %s exists in catalog %s",
                            path.getFullName(), catalogName),
                    e);
        }
    }

    @Override
    public CatalogTable getTable(TablePath tablePath)
            throws CatalogException, TableNotExistException {
        return super.getTable(withSchema(tablePath));
    }

    @Override
    public void createTable(
            TablePath tablePath, CatalogTable table, boolean ignoreIfExists, boolean createIndex)
            throws TableAlreadyExistException, DatabaseNotExistException, CatalogException {
        super.createTable(withSchema(tablePath), table, ignoreIfExists, createIndex);
    }

    @Override
    public void dropTable(TablePath tablePath, boolean ignoreIfNotExists)
            throws TableNotExistException, CatalogException {
        super.dropTable(withSchema(tablePath), ignoreIfNotExists);
    }

    @Override
    public void truncateTable(TablePath tablePath, boolean ignoreIfNotExists)
            throws TableNotExistException, CatalogException {
        super.truncateTable(withSchema(tablePath), ignoreIfNotExists);
    }

    @Override
    public boolean isExistsData(TablePath tablePath) {
        return super.isExistsData(withSchema(tablePath));
    }

    @Override
    public PreviewResult previewAction(
            Catalog.ActionType actionType,
            TablePath tablePath,
            Optional<CatalogTable> catalogTable) {
        return super.previewAction(actionType, withSchema(tablePath), catalogTable);
    }

    @Override
    protected String getListDatabaseSql() {
        return "SELECT name FROM v$database";
    }

    @Override
    protected String getCreateTableSql(
            TablePath tablePath, CatalogTable table, boolean createIndex) {
        return getCreateTableSqls(tablePath, table, createIndex).get(0);
    }

    @Override
    protected List<String> getCreateTableSqls(
            TablePath tablePath, CatalogTable table, boolean createIndex) {
        return new DamengCreateTableSqlBuilder(table, createIndex).build(tablePath);
    }

    @Override
    protected String getDropTableSql(TablePath tablePath) {
        return String.format("DROP TABLE %s", getTableName(tablePath));
    }

    @Override
    protected String getTableName(TablePath tablePath) {
        return tablePath.getSchemaAndTableName("\"");
    }

    @Override
    protected String getListTableSql(String databaseName) {
        return "SELECT OWNER, TABLE_NAME FROM ALL_TABLES";
    }

    @Override
    protected String getTableName(ResultSet rs) throws SQLException {
        return rs.getString(1) + "." + rs.getString(2);
    }

    /** Reads the column metadata with the schema and table names bound as statement parameters. */
    @Override
    protected TableSchema.Builder buildColumnsReturnTablaSchemaBuilder(
            TablePath tablePath, Connection conn) throws SQLException {
        TableSchema.Builder columnsBuilder = TableSchema.builder();
        try (PreparedStatement ps = conn.prepareStatement(SELECT_COLUMNS_SQL)) {
            ps.setString(1, tablePath.getSchemaName());
            ps.setString(2, tablePath.getTableName());
            try (ResultSet resultSet = ps.executeQuery()) {
                buildColumnsWithErrorCheck(tablePath, resultSet, columnsBuilder);
            }
        }
        return columnsBuilder;
    }

    @Override
    protected String getTruncateTableSql(TablePath tablePath) {
        return String.format(
                "TRUNCATE TABLE \"%s\".\"%s\"",
                tablePath.getSchemaName(), tablePath.getTableName());
    }

    @Override
    protected Column buildColumn(ResultSet resultSet) throws SQLException {
        String columnName = resultSet.getString("COLUMN_NAME");
        String typeName = resultSet.getString("DATA_TYPE");
        long columnLength =
                nationalCharLength(
                        typeName,
                        resultSet.getLong("DATA_LENGTH"),
                        resultSet.getLong("CHAR_LENGTH"),
                        resultSet.getLong("DECLARED_LENGTH"));
        long columnPrecision = resultSet.getLong("DATA_PRECISION");
        int columnScale = resultSet.getInt("DATA_SCALE");
        String columnComment = resultSet.getString("COMMENTS");
        Object defaultValue = resultSet.getObject("DATA_DEFAULT");
        boolean isNullable = resultSet.getString("NULLABLE").equals("Y");

        BasicTypeDefine typeDefine =
                BasicTypeDefine.builder()
                        .name(columnName)
                        .columnType(typeName)
                        .dataType(typeName)
                        .length(columnLength)
                        .precision(columnPrecision)
                        .scale(columnScale)
                        .nullable(isNullable)
                        .defaultValue(defaultValue)
                        .comment(columnComment)
                        .build();
        return DmdbTypeConverter.INSTANCE.convert(typeDefine);
    }

    /**
     * Length of a column in the unit the type converter expects: characters for {@code NVARCHAR}
     * and {@code NVARCHAR2}, {@code DATA_LENGTH} for every other type.
     *
     * <p>{@code NVARCHAR(n)} and {@code NVARCHAR2(n)} always hold n characters. {@code
     * ALL_TAB_COLUMNS.DATA_LENGTH} reports them in bytes: n * 2 on a GB18030 database and n * 4 on
     * a UTF-8 database, whatever {@code LENGTH_IN_CHAR} is. {@code CHAR_LENGTH} is n for {@code
     * NVARCHAR} but 0 for {@code NVARCHAR2}, which the view does not list. {@code
     * SYS.SYSCOLUMNS.LENGTH$} is n for both, so it is used first.
     *
     * @param dataLength {@code ALL_TAB_COLUMNS.DATA_LENGTH}
     * @param charLength {@code ALL_TAB_COLUMNS.CHAR_LENGTH}, 0 if unknown
     * @param declaredLength {@code SYS.SYSCOLUMNS.LENGTH$}, 0 if unknown
     */
    static long nationalCharLength(
            String typeName, long dataLength, long charLength, long declaredLength) {
        if (!DmdbTypeConverter.DM_NVARCHAR.equalsIgnoreCase(typeName)
                && !DmdbTypeConverter.DM_NVARCHAR2.equalsIgnoreCase(typeName)) {
            return dataLength;
        }
        if (declaredLength > 0) {
            return declaredLength;
        }
        if (charLength > 0) {
            return charLength;
        }
        // Unknown character length: keep the byte count, which oversizes but never truncates.
        return dataLength;
    }

    @Override
    protected String getUrlFromDatabaseName(String databaseName) {
        return defaultUrl;
    }

    @Override
    protected String getOptionTableName(TablePath tablePath) {
        return tablePath.getSchemaAndTableName();
    }

    @Override
    public List<String> listTables(String databaseName)
            throws CatalogException, DatabaseNotExistException {
        if (!databaseExists(databaseName)) {
            throw new DatabaseNotExistException(this.catalogName, databaseName);
        }

        try (PreparedStatement ps =
                        getConnection(defaultUrl)
                                .prepareStatement("SELECT OWNER, TABLE_NAME FROM ALL_TABLES");
                ResultSet rs = ps.executeQuery()) {

            List<String> tables = new ArrayList<>();
            while (rs.next()) {
                tables.add(rs.getString(1) + "." + rs.getString(2));
            }

            return tables;
        } catch (Exception e) {
            throw new CatalogException(
                    String.format("Failed listing table in catalog %s", catalogName), e);
        }
    }

    @Override
    public CatalogTable getTable(String sqlQuery) throws SQLException {
        Connection defaultConnection = getConnection(defaultUrl);
        return CatalogUtils.getCatalogTable(defaultConnection, sqlQuery, new DmdbTypeMapper());
    }
}
