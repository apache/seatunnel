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

package org.apache.seatunnel.connectors.seatunnel.jdbc.catalog.analyticdb;

import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.Column;
import org.apache.seatunnel.api.table.catalog.ConstraintKey;
import org.apache.seatunnel.api.table.catalog.PrimaryKey;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.common.utils.JdbcUrlUtil;
import org.apache.seatunnel.connectors.seatunnel.jdbc.catalog.mysql.MySqlCatalog;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * JDBC catalog for Alibaba Cloud AnalyticDB for MySQL (ADB MySQL).
 *
 * <p>Extends {@link MySqlCatalog} to handle two ADB MySQL metadata and DDL differences:
 *
 * <ul>
 *   <li>ADB MySQL {@code INFORMATION_SCHEMA.COLUMNS} may populate conflicting precision/length
 *       fields on the same row (e.g. non-zero {@code CHARACTER_OCTET_LENGTH} on numeric columns,
 *       non-zero {@code NUMERIC_PRECISION} on character columns, or non-zero {@code NUMERIC_SCALE}
 *       on datetime columns).
 *   <li>ADB MySQL rejects duplicate indexes defined on the same column sequence ({@code [13000]
 *       Duplicate index on same column}), including secondary indexes duplicating the primary key
 *       column sequence.
 * </ul>
 */
public class AnalyticDBMySqlCatalog extends MySqlCatalog {

    public AnalyticDBMySqlCatalog(
            String catalogName,
            String username,
            String pwd,
            JdbcUrlUtil.UrlInfo urlInfo,
            String driverClass) {
        super(catalogName, username, pwd, urlInfo, driverClass);
    }

    public AnalyticDBMySqlCatalog(
            String catalogName,
            String username,
            String pwd,
            JdbcUrlUtil.UrlInfo urlInfo,
            String driverClass,
            boolean intTypeNarrowing) {
        super(catalogName, username, pwd, urlInfo, driverClass, intTypeNarrowing);
    }

    @Override
    protected String getCreateTableSql(
            TablePath tablePath, CatalogTable table, boolean createIndex) {
        return super.getCreateTableSql(tablePath, deduplicateCatalogTable(table), createIndex);
    }

    static CatalogTable deduplicateCatalogTable(CatalogTable table) {
        if (table == null || table.getTableSchema() == null) {
            return table;
        }
        TableSchema schema = table.getTableSchema();
        List<ConstraintKey> keys = schema.getConstraintKeys();
        if (keys == null || keys.isEmpty()) {
            return table;
        }

        List<String> pkCols = normalizeColumns(schema.getPrimaryKey());
        Map<List<String>, ConstraintKey> deduped = new LinkedHashMap<>();
        List<ConstraintKey> passthrough = new ArrayList<>();

        for (ConstraintKey key : keys) {
            if (key == null || key.getColumnNames() == null || key.getColumnNames().isEmpty()) {
                continue;
            }
            ConstraintKey.ConstraintType type = key.getConstraintType();
            if (type != ConstraintKey.ConstraintType.INDEX_KEY
                    && type != ConstraintKey.ConstraintType.UNIQUE_KEY) {
                passthrough.add(key);
                continue;
            }
            List<String> cols = normalizeConstraintColumns(key);
            // A non-unique index on the exact primary-key column sequence is redundant in ADB MySQL
            // and triggers a duplicate-index DDL error.
            if (!pkCols.isEmpty()
                    && pkCols.equals(cols)
                    && type == ConstraintKey.ConstraintType.INDEX_KEY) {
                continue;
            }
            ConstraintKey existing = deduped.get(cols);
            if (existing == null) {
                deduped.put(cols, key);
            } else if (existing.getConstraintType() == ConstraintKey.ConstraintType.INDEX_KEY
                    && type == ConstraintKey.ConstraintType.UNIQUE_KEY) {
                // Prefer UNIQUE_KEY over plain INDEX_KEY when both cover the same column sequence.
                deduped.put(cols, key);
            }
        }

        List<ConstraintKey> merged = new ArrayList<>(deduped.values());
        merged.addAll(passthrough);
        if (merged.size() == keys.size() && merged.equals(keys)) {
            return table;
        }

        TableSchema cleanSchema =
                new TableSchema(schema.getColumns(), schema.getPrimaryKey(), merged);
        return CatalogTable.of(
                table.getTableId(),
                cleanSchema,
                table.getOptions(),
                table.getPartitionKeys(),
                table.getComment(),
                table.getCatalogName(),
                table.getMetadataSchema());
    }

    @Override
    protected Column buildColumn(ResultSet rs) throws SQLException {
        // Normalize conflicting metadata fields reported by ADB MySQL while keeping true numeric
        // precision/scale, character length, and datetime precision intact.
        boolean numeric = isNumeric(rs.getString("DATA_TYPE"));
        ResultSet normalized =
                (ResultSet)
                        Proxy.newProxyInstance(
                                getClass().getClassLoader(),
                                new Class<?>[] {ResultSet.class},
                                (proxy, method, args) -> {
                                    if (args != null && args.length == 1) {
                                        if (numeric
                                                && "getLong".equals(method.getName())
                                                && "CHARACTER_OCTET_LENGTH".equals(args[0])) {
                                            return 0L;
                                        }
                                        if ("getInt".equals(method.getName())) {
                                            if (!numeric
                                                    && "NUMERIC_PRECISION".equals(args[0])
                                                    && rs.getLong("CHARACTER_OCTET_LENGTH") > 0) {
                                                return 0;
                                            }
                                            if ("NUMERIC_SCALE".equals(args[0])
                                                    && rs.getInt("DATETIME_PRECISION") > 0) {
                                                return 0;
                                            }
                                        }
                                    }
                                    try {
                                        return method.invoke(rs, args);
                                    } catch (InvocationTargetException e) {
                                        throw e.getCause();
                                    }
                                });
        return super.buildColumn(normalized);
    }

    private static List<String> normalizeColumns(PrimaryKey pk) {
        List<String> normalized = new ArrayList<>();
        if (pk == null || pk.getColumnNames() == null) {
            return normalized;
        }
        for (String col : pk.getColumnNames()) {
            if (col != null) {
                normalized.add(col.trim().toLowerCase(Locale.ROOT));
            }
        }
        return normalized;
    }

    private static List<String> normalizeConstraintColumns(ConstraintKey key) {
        List<String> normalized = new ArrayList<>(key.getColumnNames().size());
        for (ConstraintKey.ConstraintKeyColumn col : key.getColumnNames()) {
            String name = col == null || col.getColumnName() == null ? "" : col.getColumnName();
            normalized.add(name.trim().toLowerCase(Locale.ROOT));
        }
        return normalized;
    }

    private static boolean isNumeric(String type) {
        if (type == null) {
            return false;
        }
        switch (type.toLowerCase(Locale.ROOT)) {
            case "decimal":
            case "numeric":
            case "float":
            case "double":
            case "real":
            case "tinyint":
            case "smallint":
            case "mediumint":
            case "int":
            case "integer":
            case "bigint":
            case "bit":
                return true;
            default:
                return false;
        }
    }
}
