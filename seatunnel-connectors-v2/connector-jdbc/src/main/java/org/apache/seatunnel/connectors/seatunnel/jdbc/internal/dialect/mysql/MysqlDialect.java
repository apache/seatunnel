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

package org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.mysql;

import org.apache.seatunnel.shade.org.apache.commons.lang3.StringUtils;

import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.converter.BasicTypeDefine;
import org.apache.seatunnel.api.table.converter.TypeConverter;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.converter.JdbcRowConverter;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.DatabaseIdentifier;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.JdbcDialect;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.JdbcDialectTypeMapper;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.SQLUtils;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.dialectenum.FieldIdeEnum;
import org.apache.seatunnel.connectors.seatunnel.jdbc.source.JdbcSourceTable;
import org.apache.seatunnel.connectors.seatunnel.jdbc.source.StringRangeSplitDecision;

import com.mysql.cj.MysqlType;
import lombok.extern.slf4j.Slf4j;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

@Slf4j
public class MysqlDialect implements JdbcDialect {

    private static final List NOT_SUPPORTED_DEFAULT_VALUES =
            Arrays.asList(MysqlType.BLOB, MysqlType.TEXT, MysqlType.JSON, MysqlType.GEOMETRY);
    public String fieldIde = FieldIdeEnum.ORIGINAL.getValue();

    public MysqlDialect() {}

    public MysqlDialect(String fieldIde) {
        this.fieldIde = fieldIde;
    }

    @Override
    public String dialectName() {
        return DatabaseIdentifier.MYSQL;
    }

    @Override
    public JdbcRowConverter getRowConverter() {
        return new MysqlJdbcRowConverter();
    }

    @Override
    public TypeConverter<BasicTypeDefine> getTypeConverter() {
        TypeConverter typeConverter = MySqlTypeConverter.DEFAULT_INSTANCE;
        return typeConverter;
    }

    @Override
    public JdbcDialectTypeMapper getJdbcDialectTypeMapper() {
        return new MySqlTypeMapper();
    }

    @Override
    public String quoteIdentifier(String identifier) {
        return "`" + getFieldIde(identifier, fieldIde) + "`";
    }

    @Override
    public String quoteDatabaseIdentifier(String identifier) {
        return "`" + identifier + "`";
    }

    @Override
    public String tableIdentifier(TablePath tablePath) {
        return tableIdentifier(tablePath.getDatabaseName(), tablePath.getTableName());
    }

    @Override
    public Optional<String> getUpsertStatement(
            String database, String tableName, String[] fieldNames, String[] pkNames) {
        String updateClause =
                Arrays.stream(fieldNames)
                        .map(
                                fieldName ->
                                        quoteIdentifier(fieldName)
                                                + "=VALUES("
                                                + quoteIdentifier(fieldName)
                                                + ")")
                        .collect(Collectors.joining(", "));
        String upsertSQL =
                getInsertIntoStatement(database, tableName, fieldNames)
                        + " ON DUPLICATE KEY UPDATE "
                        + updateClause;
        return Optional.of(upsertSQL);
    }

    @Override
    public PreparedStatement creatPreparedStatement(
            Connection connection, String queryTemplate, int fetchSize) throws SQLException {
        PreparedStatement statement =
                connection.prepareStatement(
                        queryTemplate, ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY);
        statement.setFetchSize(Integer.MIN_VALUE);
        return statement;
    }

    @Override
    public String extractTableName(TablePath tablePath) {
        return tablePath.getTableName();
    }

    @Override
    public Map<String, String> defaultParameter() {
        HashMap<String, String> map = new HashMap<>();
        map.put("rewriteBatchedStatements", "true");
        return map;
    }

    @Override
    public String hashModForField(String fieldName, int mod) {
        return "ABS(CRC32(" + quoteIdentifier(fieldName) + ") % " + mod + ")";
    }

    @Override
    public TablePath parse(String tablePath) {
        return TablePath.of(tablePath, false);
    }

    @Override
    public Object[] sampleDataFromColumn(
            Connection connection,
            JdbcSourceTable table,
            String columnName,
            int samplingRate,
            int fetchSize)
            throws Exception {
        // Order the sample by the database collation; see JdbcDialect#sampleDataFromColumn for
        // why the keys must not be re-sorted on the Java side.
        String sampleQuery;
        if (StringUtils.isNotBlank(table.getQuery())) {
            sampleQuery =
                    String.format(
                            "SELECT %s FROM (%s) AS T ORDER BY %s",
                            quoteIdentifier(columnName),
                            table.getQuery(),
                            quoteIdentifier(columnName));
        } else {
            sampleQuery =
                    String.format(
                            "SELECT %s FROM %s ORDER BY %s",
                            quoteIdentifier(columnName),
                            tableIdentifier(table.getTablePath()),
                            quoteIdentifier(columnName));
        }

        try (Statement stmt =
                connection.createStatement(
                        ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY)) {
            stmt.setFetchSize(Integer.MIN_VALUE);
            try (ResultSet rs = stmt.executeQuery(sampleQuery)) {
                int count = 0;
                List<Object> results = new ArrayList<>();

                while (rs.next()) {
                    count++;
                    if (count % samplingRate == 0) {
                        Object sampleValue = rs.getObject(1);
                        // NULL must not become a chunk boundary; NULL keys never match any
                        // range predicate anyway.
                        if (sampleValue != null) {
                            results.add(sampleValue);
                        }
                    }
                    if (Thread.currentThread().isInterrupted()) {
                        throw new InterruptedException("Thread interrupted");
                    }
                }
                // Already ordered by the database (ORDER BY in sampleQuery); a Java-side
                // Arrays.sort would re-order string keys by UTF-16 code units and misalign the
                // chunk boundaries.
                return results.toArray();
            }
        }
    }

    @Override
    public Long approximateRowCntStatement(Connection connection, JdbcSourceTable table)
            throws SQLException {

        // 1. If no query is configured, use TABLE STATUS.
        // 2. If a query is configured but does not contain a WHERE clause and tablePath is
        // configured , use TABLE STATUS.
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
            // The statement used to get approximate row count which is less
            // accurate than COUNT(*), but is more efficient for large table.
            TablePath tablePath = table.getTablePath();
            String useDatabaseStatement =
                    String.format("USE %s;", quoteDatabaseIdentifier(tablePath.getDatabaseName()));
            String rowCountQuery =
                    String.format("SHOW TABLE STATUS LIKE '%s';", tablePath.getTableName());

            try (Statement stmt = connection.createStatement()) {
                log.info("Split Chunk, approximateRowCntStatement: {}", useDatabaseStatement);
                stmt.execute(useDatabaseStatement);
                log.info("Split Chunk, approximateRowCntStatement: {}", rowCountQuery);
                try (ResultSet rs = stmt.executeQuery(rowCountQuery)) {
                    if (!rs.next() || rs.getMetaData().getColumnCount() < 5) {
                        throw new SQLException(
                                String.format(
                                        "No result returned after running query [%s]",
                                        rowCountQuery));
                    }
                    return arbiterZeroEstimate(connection, tablePath, rs.getLong(5));
                }
            }
        }

        return SQLUtils.countForSubquery(connection, table.getQuery());
    }

    /**
     * Re-checks a zero row estimate from SHOW TABLE STATUS with COUNT(*). The Rows column is an
     * InnoDB statistics estimate and can stay at 0 after a bulk load when statistics were not
     * refreshed; a stale zero collapses concurrent read to a single split. COUNT(*) is the arbiter:
     * it is instant on a genuinely empty table, so the empty-table behavior is unchanged, while a
     * stale zero on a loaded table is corrected before splitting.
     */
    private long arbiterZeroEstimate(Connection connection, TablePath tablePath, long estimated)
            throws SQLException {
        if (estimated != 0) {
            return estimated;
        }
        long actual = SQLUtils.countForTable(connection, tableIdentifier(tablePath));
        if (actual > 0) {
            log.warn(
                    "SHOW TABLE STATUS returned 0 rows for {} but COUNT(*) returned {}; "
                            + "InnoDB statistics are stale and concurrent read would collapse "
                            + "to a single split, so the real count is used. "
                            + "Run ANALYZE TABLE to refresh statistics.",
                    tablePath,
                    actual);
            return actual;
        }
        return actual;
    }

    @Override
    public StringRangeSplitDecision validateStringRangeSplit(
            Connection connection, JdbcSourceTable table, String columnName, int sampleSize)
            throws SQLException {
        if (getClass() != MysqlDialect.class) {
            return StringRangeSplitDecision.unsafe(
                    "ASCII string range splitting is only validated for the MySQL dialect");
        }
        if (table.getTablePath() == null
                || TablePath.DEFAULT.getFullName().equals(table.getTablePath().getFullName())) {
            return StringRangeSplitDecision.unsafe(
                    "missing physical table path for MySQL string range split validation");
        }

        String collation = queryColumnCollation(connection, table, columnName);
        if (StringUtils.isBlank(collation)) {
            return StringRangeSplitDecision.unsafe(
                    String.format(
                            "column collation is unavailable for %s.%s",
                            table.getTablePath(), columnName));
        }
        if (!collation.toLowerCase(Locale.ROOT).endsWith("_bin")) {
            return StringRangeSplitDecision.unsafe(
                    String.format("collation %s is not binary", collation));
        }

        List<String> samples = sampleStringValues(connection, table, columnName, sampleSize);
        if (samples.isEmpty()) {
            return StringRangeSplitDecision.unsafe("no non-null sample values found");
        }
        Integer sampleLength = null;
        for (String sample : samples) {
            int nonPrintableAsciiIndex = findNonPrintableAsciiIndex(sample);
            if (nonPrintableAsciiIndex >= 0) {
                return StringRangeSplitDecision.unsafe(
                        String.format(
                                "sample value of length %s contains a non-printable ASCII character at index %s",
                                sample.length(), nonPrintableAsciiIndex));
            }
            if (sampleLength == null) {
                sampleLength = sample.length();
            } else if (sample.length() != sampleLength) {
                return StringRangeSplitDecision.unsafe(
                        "sample values have variable lengths and cannot preserve string range order");
            }
        }
        return StringRangeSplitDecision.safe(
                String.format(
                        "collation %s is binary and %s sampled values are fixed-length printable ASCII",
                        collation, samples.size()));
    }

    @Override
    public StringRangeSplitDecision validateStringRangeSplitSession(Connection connection) {
        if (getClass() != MysqlDialect.class) {
            return StringRangeSplitDecision.unsafe(
                    "ASCII string range splitting is only validated for the MySQL dialect");
        }
        // MySQL comparison is controlled by the column collation checked during planning, not by
        // a reader-session setting, so no additional database query is required here.
        return StringRangeSplitDecision.safe(
                "reader String comparisons use the binary column collation validated at planning");
    }

    @Override
    public boolean supportStringRangeSplit() {
        return getClass() == MysqlDialect.class;
    }

    private String queryColumnCollation(
            Connection connection, JdbcSourceTable table, String columnName) throws SQLException {
        TablePath tablePath = table.getTablePath();
        String sql =
                "SELECT COLLATION_NAME "
                        + "FROM information_schema.COLUMNS "
                        + "WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND COLUMN_NAME = ?";
        try (PreparedStatement ps = connection.prepareStatement(sql)) {
            ps.setString(1, tablePath.getDatabaseName());
            ps.setString(2, tablePath.getTableName());
            ps.setString(3, columnName);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    return rs.getString(1);
                }
                return null;
            }
        }
    }

    private List<String> sampleStringValues(
            Connection connection, JdbcSourceTable table, String columnName, int sampleSize)
            throws SQLException {
        String quotedColumn = quoteIdentifier(columnName);
        String sql;
        if (StringUtils.isNotBlank(table.getQuery())) {
            sql =
                    String.format(
                            "SELECT %s FROM (%s) tmp WHERE %s IS NOT NULL ORDER BY %s ASC LIMIT %s",
                            quotedColumn, table.getQuery(), quotedColumn, quotedColumn, sampleSize);
        } else {
            sql =
                    String.format(
                            "SELECT %s FROM %s WHERE %s IS NOT NULL ORDER BY %s ASC LIMIT %s",
                            quotedColumn,
                            tableIdentifier(table.getTablePath()),
                            quotedColumn,
                            quotedColumn,
                            sampleSize);
        }
        List<String> samples = new ArrayList<>(sampleSize);
        try (Statement stmt =
                connection.createStatement(
                        ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY)) {
            stmt.setFetchSize(Integer.MIN_VALUE);
            try (ResultSet rs = stmt.executeQuery(sql)) {
                while (rs.next()) {
                    String value = rs.getString(1);
                    if (value != null) {
                        samples.add(value);
                    }
                }
            }
        }
        return samples;
    }

    private int findNonPrintableAsciiIndex(String value) {
        for (int i = 0; i < value.length(); i++) {
            char ch = value.charAt(i);
            if (ch < 32 || ch > 126) {
                return i;
            }
        }
        return -1;
    }

    @Override
    public boolean supportDefaultValue(BasicTypeDefine typeBasicTypeDefine) {
        MysqlType nativeType = (MysqlType) typeBasicTypeDefine.getNativeType();
        return !(NOT_SUPPORTED_DEFAULT_VALUES.contains(nativeType));
    }

    @Override
    public boolean needsQuotesWithDefaultValue(BasicTypeDefine columnDefine) {
        MysqlType mysqlType = MysqlType.getByName(columnDefine.getColumnType());
        switch (mysqlType) {
            case CHAR:
            case VARCHAR:
            case TEXT:
            case TINYTEXT:
            case MEDIUMTEXT:
            case LONGTEXT:
            case ENUM:
            case SET:
            case BLOB:
            case TINYBLOB:
            case MEDIUMBLOB:
            case LONGBLOB:
            case DATE:
            case DATETIME:
            case TIMESTAMP:
            case TIME:
            case YEAR:
                return true;
            default:
                return false;
        }
    }

    @Override
    public void validateTableOptions(Map<String, String> tableOptions) {
        MysqlFamilyTableOptions.validate(dialectName(), tableOptions);
    }
}
