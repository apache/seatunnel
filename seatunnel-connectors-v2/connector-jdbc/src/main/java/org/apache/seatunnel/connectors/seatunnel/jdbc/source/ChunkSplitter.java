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
import org.apache.seatunnel.api.table.catalog.ConstraintKey;
import org.apache.seatunnel.api.table.catalog.PrimaryKey;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.api.table.type.SqlType;
import org.apache.seatunnel.common.exception.CommonErrorCodeDeprecated;
import org.apache.seatunnel.connectors.seatunnel.jdbc.config.JdbcSourceConfig;
import org.apache.seatunnel.connectors.seatunnel.jdbc.exception.JdbcConnectorException;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.connection.JdbcConnectionProvider;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.JdbcDialect;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.JdbcDialectLoader;

import lombok.extern.slf4j.Slf4j;

import java.io.Serializable;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

@Slf4j
public abstract class ChunkSplitter implements AutoCloseable, Serializable {

    private static final int SPLIT_COUNT_WARN_THRESHOLD = 512;

    protected JdbcSourceConfig config;
    protected final JdbcConnectionProvider connectionProvider;
    protected final JdbcDialect jdbcDialect;

    private final int fetchSize;
    private final boolean autoCommit;

    // This splitter can move across nodes, but a session check is valid only for the local
    // physical connection that performed it. Keep the marker transient and use identity checks.
    private transient Connection validatedStringRangeSessionConnection;

    public ChunkSplitter(JdbcSourceConfig config) {
        this.config = config;
        this.autoCommit = config.getJdbcConnectionConfig().isAutoCommit();
        this.fetchSize = config.getFetchSize();
        this.jdbcDialect =
                JdbcDialectLoader.load(
                        config.getJdbcConnectionConfig().getUrl(),
                        config.getJdbcConnectionConfig().getDialect(),
                        config.getCompatibleMode());
        this.connectionProvider =
                jdbcDialect.getJdbcConnectionProvider(config.getJdbcConnectionConfig());
    }

    public static ChunkSplitter create(JdbcSourceConfig config) {
        log.info(
                "Switch to {} chunk splitter", config.isUseDynamicSplitter() ? "dynamic" : "fixed");
        return config.isUseDynamicSplitter()
                ? new DynamicChunkSplitter(config)
                : new FixedChunkSplitter(config);
    }

    @Override
    public synchronized void close() {
        if (connectionProvider != null) {
            connectionProvider.closeConnection();
        }
    }

    protected static String filterOutUppercase(String str) {
        StringBuilder sb = new StringBuilder();
        for (char c : str.toCharArray()) {
            if (!Character.isUpperCase(c)) {
                sb.append(c);
            }
        }
        return sb.toString();
    }

    public Collection<JdbcSourceSplit> generateSplits(JdbcSourceTable table) throws Exception {
        log.info("Start splitting table {} into chunks...", table.getTablePath());
        long start = System.currentTimeMillis();

        // When concurrent read is disabled, skip all split analysis and return a single
        // full-table split. This avoids expensive MIN/MAX scans on tables without proper indexes.
        if (!config.isEnableConcurrentRead()) {
            log.info(
                    "Concurrent read is disabled for table {}, using single split.",
                    table.getTablePath());
            return Collections.singletonList(createSingleSplit(table));
        }

        Collection<JdbcSourceSplit> splits;
        Optional<SeaTunnelRowType> splitKeyOptional = findSplitKey(table);
        if (!splitKeyOptional.isPresent()) {
            JdbcSourceSplit split = createSingleSplit(table);
            splits = Collections.singletonList(split);
        } else {
            splits = createSplits(table, splitKeyOptional.get());
        }

        long end = System.currentTimeMillis();
        log.info(
                "Split table {} into {} chunks, time cost: {}ms. Where condition configured for split metadata queries: {}",
                table.getTablePath(),
                splits.size(),
                end - start,
                StringUtils.isNotBlank(config.getWhereConditionClause()));
        if (splits.size() > SPLIT_COUNT_WARN_THRESHOLD) {
            log.warn(
                    "Table {} was split into {} chunks, above the warning threshold {}. "
                            + "A large number of mostly-empty chunks slows the job down; "
                            + "check the where condition, split key and chunk size.",
                    table.getTablePath(),
                    splits.size(),
                    SPLIT_COUNT_WARN_THRESHOLD);
        }
        return splits;
    }

    protected abstract Collection<JdbcSourceSplit> createSplits(
            JdbcSourceTable table, SeaTunnelRowType splitKeyType) throws SQLException, Exception;

    public PreparedStatement generateSplitStatement(JdbcSourceSplit split, TableSchema schema)
            throws SQLException {
        if (requiresStringRangeSplitSessionValidation(split)) {
            validateStringRangeSplitReaderSession();
        }
        if (split.getSplitKeyName() == null) {
            return createSingleSplitStatement(split);
        }
        return createSplitStatement(split, schema);
    }

    protected abstract PreparedStatement createSplitStatement(
            JdbcSourceSplit split, TableSchema schema) throws SQLException;

    protected PreparedStatement createPreparedStatement(String sql) throws SQLException {
        Connection connection = getOrEstablishConnection();
        // set autoCommit mode only if it was explicitly configured.
        // keep connection default otherwise.
        if (connection.getAutoCommit() != autoCommit) {
            connection.setAutoCommit(autoCommit);
        }
        log.info("Prepared statement: {}", sql);
        return jdbcDialect.creatPreparedStatement(connection, sql, fetchSize);
    }

    protected String applyUserWhereCondition(String sql) {
        if (StringUtils.isNotBlank(config.getWhereConditionClause())) {
            return SqlWhereConditionHelper.applyWhereConditionWithWrap(
                    sql, config.getWhereConditionClause(), true);
        }
        return sql;
    }

    protected Connection getOrEstablishConnection() throws SQLException {
        try {
            return connectionProvider.getOrEstablishConnection();
        } catch (ClassNotFoundException e) {
            throw new JdbcConnectorException(
                    CommonErrorCodeDeprecated.CLASS_NOT_FOUND,
                    "JDBC-Class not found. - " + e.getMessage(),
                    e);
        }
    }

    /**
     * Returns whether the dialect supports composite-primary-key chunk splitting on the live
     * database connection.
     *
     * <p>Reuses the connection already managed by {@link #connectionProvider} (opened lazily via
     * {@link #getOrEstablishConnection()} and closed once in {@link #close()}), so this check
     * neither opens a second connection nor leaks one. Any failure to acquire the connection or
     * read its metadata is treated as "not supported" so the splitter falls back to the
     * single-column path instead of failing job startup.
     */
    protected boolean supportCompositeKeySplit() {
        try {
            Connection connection = getOrEstablishConnection();
            return jdbcDialect.supportCompositeKeySplit(connection.getMetaData());
        } catch (SQLException | JdbcConnectorException e) {
            log.warn(
                    "Failed to read database metadata to decide composite key split support, "
                            + "falling back to single-column split for table splitting",
                    e);
            return false;
        }
    }

    protected JdbcSourceSplit createSingleSplit(JdbcSourceTable table) {

        return new JdbcSourceSplit(
                table.getTablePath(),
                createSplitId(table.getTablePath(), 0),
                table.getQuery(),
                null,
                null,
                null,
                null);
    }

    protected StringSplitStrategy resolveStringSplitStrategy(
            JdbcSourceTable table, String splitKeyName) throws SQLException {
        StringSplitStrategy requestedStrategy = config.getStringSplitStrategy();
        if (requestedStrategy == null
                || (requestedStrategy != StringSplitStrategy.RANGE
                        && requestedStrategy != StringSplitStrategy.AUTO)) {
            return requestedStrategy;
        }
        if (!jdbcDialect.supportStringRangeSplit()) {
            throw new JdbcConnectorException(
                    CommonErrorCodeDeprecated.ILLEGAL_ARGUMENT,
                    String.format(
                            "String split strategy %s requires validated range split support, but dialect %s does not support range/auto string split strategy.",
                            requestedStrategy, jdbcDialect.dialectName()));
        }

        StringRangeSplitDecision decision;
        try {
            decision =
                    jdbcDialect.validateStringRangeSplit(
                            getOrEstablishConnection(), table, splitKeyName, 256);
        } catch (SQLException e) {
            if (requestedStrategy == StringSplitStrategy.RANGE) {
                throw new JdbcConnectorException(
                        CommonErrorCodeDeprecated.ILLEGAL_ARGUMENT,
                        String.format(
                                "String range split validation failed for table %s, split column %s",
                                table.getTablePath(), splitKeyName),
                        e);
            }
            StringSplitStrategy fallback = getStringSplitFallbackStrategy();
            log.warn(
                    "String range split validation failed for table {}, split column {}, fallback strategy: {}",
                    table.getTablePath(),
                    splitKeyName,
                    fallback,
                    e);
            return fallback;
        }
        if (decision.isSafe()) {
            return StringSplitStrategy.RANGE;
        }
        if (requestedStrategy == StringSplitStrategy.RANGE) {
            throw new JdbcConnectorException(
                    CommonErrorCodeDeprecated.ILLEGAL_ARGUMENT,
                    String.format(
                            "String range split is unsafe for table %s, split column %s: %s",
                            table.getTablePath(), splitKeyName, decision.getReason()));
        }

        StringSplitStrategy fallback = getStringSplitFallbackStrategy();
        log.warn(
                "String range split is unsafe for table {}, split column {}. Requested strategy: {}, fallback strategy: {}, reason: {}",
                table.getTablePath(),
                splitKeyName,
                requestedStrategy,
                fallback,
                decision.getReason());
        return fallback;
    }

    /**
     * Revalidates once for each physical reader connection because planning and reading can use
     * different session-scoped comparison settings.
     */
    private synchronized void validateStringRangeSplitReaderSession() throws SQLException {
        Connection connection = getOrEstablishConnection();
        if (connection == validatedStringRangeSessionConnection) {
            return;
        }
        StringRangeSplitDecision decision = jdbcDialect.validateStringRangeSplitSession(connection);
        if (!decision.isSafe()) {
            throw new JdbcConnectorException(
                    CommonErrorCodeDeprecated.ILLEGAL_ARGUMENT,
                    "String range split reader session is unsafe: " + decision.getReason());
        }
        validatedStringRangeSessionConnection = connection;
    }

    private boolean requiresStringRangeSplitSessionValidation(JdbcSourceSplit split) {
        return (config.getStringSplitStrategy() == StringSplitStrategy.RANGE
                        || config.getStringSplitStrategy() == StringSplitStrategy.AUTO)
                && split.getSplitKeyType() != null
                && SqlType.STRING.equals(split.getSplitKeyType().getSqlType())
                && (split.getSplitStart() instanceof String
                        || split.getSplitEnd() instanceof String);
    }

    private StringSplitStrategy getStringSplitFallbackStrategy() {
        return jdbcDialect.supportHashSplitter()
                ? StringSplitStrategy.HASH
                : StringSplitStrategy.NONE;
    }

    protected PreparedStatement createSingleSplitStatement(JdbcSourceSplit split)
            throws SQLException {
        String splitQuery = split.getSplitQuery();
        if (StringUtils.isEmpty(splitQuery)) {
            splitQuery =
                    String.format(
                            "SELECT * FROM %s", jdbcDialect.tableIdentifier(split.getTablePath()));
        }
        splitQuery = applyUserWhereCondition(splitQuery);
        return createPreparedStatement(splitQuery);
    }

    /**
     * Wraps the table query with the configured where condition so that split metadata queries
     * (min/max, row count, chunk boundary, sampling) run on the same data scope as the split reads,
     * which apply the where condition separately in {@link #createPreparedStatement}. Reuses {@link
     * SqlWhereConditionHelper#applyWhereConditionWithWrap} so where-referenced columns missing from
     * a narrow custom query projection are auto-added, exactly like the read path. Returns the
     * table unchanged when no where condition is configured.
     */
    protected JdbcSourceTable applyWhereCondition(JdbcSourceTable table) {
        if (StringUtils.isBlank(config.getWhereConditionClause())) {
            return table;
        }
        String baseQuery =
                StringUtils.isNotBlank(table.getQuery())
                        ? normalizeQuery(table.getQuery())
                        : String.format(
                                "SELECT * FROM %s",
                                jdbcDialect.tableIdentifier(table.getTablePath()));
        String effectiveQuery =
                SqlWhereConditionHelper.applyWhereConditionWithWrap(
                        baseQuery, config.getWhereConditionClause(), true);
        return table.withQuery(effectiveQuery);
    }

    /**
     * Returns the source relation used by split metadata queries. A filtered table query is wrapped
     * as a derived table so that every dialect, including Oracle, uses the portable alias form
     * without {@code AS}.
     */
    protected String tableFromClause(JdbcSourceTable table) {
        String query = normalizeQuery(table.getQuery());
        if (StringUtils.isBlank(query)) {
            return jdbcDialect.tableIdentifier(table.getTablePath());
        }
        return "(" + query + ") st";
    }

    protected Object queryMin(JdbcSourceTable table, String columnName, Object excludedLowerBound)
            throws SQLException {
        table = applyWhereCondition(table);
        String minQuery;
        Map<String, Column> columns =
                table.getCatalogTable().getTableSchema().getColumns().stream()
                        .collect(Collectors.toMap(c -> c.getName(), c -> c));
        Column column = columns.get(columnName);

        columnName = jdbcDialect.quoteIdentifier(columnName);
        columnName = jdbcDialect.convertType(columnName, column.getSourceType());
        String query = normalizeQuery(table.getQuery());
        if (StringUtils.isNotBlank(query)) {
            minQuery =
                    String.format(
                            "SELECT MIN(%s) FROM (%s) tmp WHERE %s > ?",
                            columnName, query, columnName);
        } else {
            minQuery =
                    String.format(
                            "SELECT MIN(%s) FROM %s WHERE %s > ?",
                            columnName,
                            jdbcDialect.tableIdentifier(table.getTablePath()),
                            columnName);
        }

        try (PreparedStatement ps = getOrEstablishConnection().prepareStatement(minQuery)) {
            ps.setObject(1, excludedLowerBound);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    return rs.getObject(1);
                } else {
                    // this should never happen
                    throw new SQLException(
                            String.format("No result returned after running query [%s]", minQuery));
                }
            }
        }
    }

    protected Pair<Object, Object> queryMinMax(JdbcSourceTable table, String columnName)
            throws SQLException {
        table = applyWhereCondition(table);
        String sqlQuery;
        Map<String, Column> columns =
                table.getCatalogTable().getTableSchema().getColumns().stream()
                        .collect(Collectors.toMap(c -> c.getName(), c -> c));
        Column column = columns.get(columnName);

        columnName = jdbcDialect.quoteIdentifier(columnName);
        columnName = jdbcDialect.convertType(columnName, column.getSourceType());
        String query = normalizeQuery(table.getQuery());
        if (StringUtils.isNotBlank(query)) {
            sqlQuery =
                    String.format(
                            "SELECT MIN(%s), MAX(%s) FROM (%s) tmp", columnName, columnName, query);
        } else {
            sqlQuery =
                    String.format(
                            "SELECT MIN(%s), MAX(%s) FROM %s",
                            columnName,
                            columnName,
                            jdbcDialect.tableIdentifier(table.getTablePath()));
        }
        try (Statement stmt = getOrEstablishConnection().createStatement()) {
            log.info("Split table, query min max: {}", sqlQuery);
            try (ResultSet resultSet = stmt.executeQuery(sqlQuery)) {
                if (resultSet.next()) {
                    Object min = resultSet.getObject(1);
                    Object max = resultSet.getObject(2);
                    return Pair.of(min, max);
                } else {
                    return Pair.of(null, null);
                }
            }
        }
    }

    protected Optional<SeaTunnelRowType> findSplitKey(JdbcSourceTable table) {
        if (StringUtils.isNotBlank(table.getQuery()) && table.getPartitionColumn() == null) {
            // Keep query-based tables on single split unless user explicitly sets partition column
            return Optional.empty();
        }

        TableSchema schema = table.getCatalogTable().getTableSchema();
        List<Column> columns = schema.getColumns();
        Map<String, Column> columnMap =
                columns.stream()
                        .collect(
                                Collectors.toMap(
                                        Column::getName, column -> column, (c1, c2) -> c1));
        if (table.getPartitionColumn() != null) {
            String partitionColumn = table.getPartitionColumn();
            Column column = columnMap.get(partitionColumn);
            if (column == null) {
                throw new JdbcConnectorException(
                        CommonErrorCodeDeprecated.ILLEGAL_ARGUMENT,
                        String.format(
                                "Partitioned column(%s) don't exist in the table columns",
                                partitionColumn));
            }
            if (!isSupportSplitColumn(column)) {
                throw new JdbcConnectorException(
                        CommonErrorCodeDeprecated.ILLEGAL_ARGUMENT,
                        String.format("%s is not numeric/string type", partitionColumn));
            }
            return Optional.of(
                    new SeaTunnelRowType(
                            new String[] {partitionColumn},
                            new SeaTunnelDataType[] {column.getDataType()}));
        }

        PrimaryKey pk = schema.getPrimaryKey();
        if (pk != null) {
            List<String> pkColumnNames = pk.getColumnNames();
            // Composite primary key: use all key columns (tuple-ordered split). Only the dynamic
            // splitter supports multi-column boundaries, and only for dialects whose composite-PK
            // path is validated by an official E2E (see
            // JdbcDialect.supportCompositeKeySplit(DatabaseMetaData), default false); unvalidated
            // dialects - and dialects whose live database version does not support the composite
            // boundary SQL, e.g. Oracle < 12c - fall back to the single-column behavior below.
            // All key columns must also be splittable (Comparable) types - a composite PK
            // containing e.g. BINARY/VARBINARY would otherwise fail compareArrays with a
            // ClassCastException, so such keys also fall back to the single-column path.
            // The isUseDynamicSplitter() gate above guarantees the FixedChunkSplitter never
            // receives a multi-column key; FixedChunkSplitter#createSplits additionally rejects
            // one defensively.
            if (pkColumnNames.size() > 1
                    && config.isUseDynamicSplitter()
                    && supportCompositeKeySplit()) {
                List<Column> pkColumns = new ArrayList<>();
                for (String pkField : pkColumnNames) {
                    Column column = columnMap.get(pkField);
                    if (column != null
                            && isSupportSplitColumn(column)
                            && !SqlType.STRING.equals(column.getDataType().getSqlType())) {
                        pkColumns.add(column);
                    }
                }
                if (pkColumns.size() == pkColumnNames.size()) {
                    String[] fieldNames =
                            pkColumns.stream().map(Column::getName).toArray(String[]::new);
                    SeaTunnelDataType[] fieldTypes =
                            pkColumns.stream()
                                    .map(Column::getDataType)
                                    .toArray(SeaTunnelDataType[]::new);
                    return Optional.of(new SeaTunnelRowType(fieldNames, fieldTypes));
                }
            }
            for (String pkField : pkColumnNames) {
                Column column = columnMap.get(pkField);
                if (isAutomaticSplitColumn(column, table)) {
                    return Optional.of(
                            new SeaTunnelRowType(
                                    new String[] {pkField},
                                    new SeaTunnelDataType[] {column.getDataType()}));
                }
            }
        }

        List<ConstraintKey> constraintKeys = schema.getConstraintKeys();
        if (constraintKeys != null) {
            List<ConstraintKey> uniqueKeys =
                    constraintKeys.stream()
                            .filter(
                                    constraintKey ->
                                            constraintKey.getConstraintType()
                                                    == ConstraintKey.ConstraintType.UNIQUE_KEY)
                            .collect(Collectors.toList());
            if (!uniqueKeys.isEmpty()) {
                for (ConstraintKey uniqueKey : uniqueKeys) {
                    for (ConstraintKey.ConstraintKeyColumn uniqueKeyColumn :
                            uniqueKey.getColumnNames()) {
                        String uniqueKeyColumnName = uniqueKeyColumn.getColumnName();
                        Column column = columnMap.get(uniqueKeyColumnName);
                        if (isAutomaticSplitColumn(column, table)) {
                            return Optional.of(
                                    new SeaTunnelRowType(
                                            new String[] {uniqueKeyColumnName},
                                            new SeaTunnelDataType[] {column.getDataType()}));
                        }
                    }
                }
            }
        }

        log.warn("No split key found for table {}, reading it as one split", table.getTablePath());
        return Optional.empty();
    }

    /**
     * Whether the automatic selection may split by this primary key or unique key column. A
     * nullable column is skipped: the range and hash split queries never match NULL (CockroachDB
     * hash splits aside), so the rows holding NULL in it would not be read. When no column is left,
     * the table is read as one split.
     *
     * <p>Nullability comes from the catalog metadata of the table, so this check is only used for
     * table reads: {@link #findSplitKey} keeps a {@code query} without {@code partition_column} on
     * one split. An explicit {@code partition_column} is a choice of the user and is used as
     * configured, without this check; its documentation says when its NULL rows are not read.
     */
    private boolean isAutomaticSplitColumn(Column column, JdbcSourceTable table) {
        if (!isSupportSplitColumn(column)) {
            return false;
        }
        if (column.isNullable()) {
            log.warn(
                    "Skip column {} of table {} as split key: it is nullable, and rows with NULL in"
                            + " it would not be read. To read the table in parallel, declare a NOT"
                            + " NULL unique column, or set partition_column to a column without"
                            + " NULL values.",
                    column.getName(),
                    table.getTablePath());
            return false;
        }
        return true;
    }

    protected boolean isSupportSplitColumn(Column splitColumn) {
        SeaTunnelDataType<?> dataType = splitColumn.getDataType();
        // currently, we only support these types.
        switch (dataType.getSqlType()) {
            case TINYINT:
            case SMALLINT:
            case INT:
            case BIGINT:
            case DOUBLE:
            case FLOAT:
            case DECIMAL:
            case STRING:
            case DATE:
                return true;
            default:
                return false;
        }
    }

    protected String normalizeQuery(String query) {
        if (StringUtils.isEmpty(query)) {
            return query;
        }
        // Avoid trailing semicolons/whitespace breaking wrapped subqueries
        return StringUtils.stripEnd(query, " \t\r\n;");
    }

    protected String createSplitId(TablePath tablePath, int index) {
        return String.format("%s-%s", tablePath, index);
    }
}
