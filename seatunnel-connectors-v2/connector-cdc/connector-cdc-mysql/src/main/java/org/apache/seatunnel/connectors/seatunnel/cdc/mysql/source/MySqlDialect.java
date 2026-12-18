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

package org.apache.seatunnel.connectors.seatunnel.cdc.mysql.source;

import org.apache.seatunnel.shade.com.google.common.annotations.VisibleForTesting;

import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.ConstraintKey;
import org.apache.seatunnel.api.table.catalog.PrimaryKey;
import org.apache.seatunnel.common.utils.SeaTunnelException;
import org.apache.seatunnel.connectors.cdc.base.config.JdbcSourceConfig;
import org.apache.seatunnel.connectors.cdc.base.dialect.JdbcDataSourceDialect;
import org.apache.seatunnel.connectors.cdc.base.source.enumerator.splitter.ChunkSplitter;
import org.apache.seatunnel.connectors.cdc.base.source.reader.external.FetchTask;
import org.apache.seatunnel.connectors.cdc.base.source.split.SourceSplitBase;
import org.apache.seatunnel.connectors.cdc.base.utils.CatalogTableUtils;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.config.MySqlSourceConfig;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.config.MySqlSourceConfigFactory;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.source.enumerator.MySqlChunkSplitter;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.source.reader.fetch.MySqlSourceFetchTaskContext;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.source.reader.fetch.binlog.MySqlBinlogFetchTask;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.source.reader.fetch.scan.MySqlSnapshotFetchTask;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.utils.MySqlConnectionUtils;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.utils.MySqlSchema;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.utils.TableDiscoveryUtils;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.DatabaseIdentifier;

import io.debezium.config.Configuration;
import io.debezium.connector.mysql.MySqlConnectorConfig;
import io.debezium.jdbc.JdbcConnection;
import io.debezium.relational.TableId;
import io.debezium.relational.history.TableChanges;
import lombok.extern.slf4j.Slf4j;

import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

import static org.apache.seatunnel.connectors.seatunnel.cdc.mysql.utils.MySqlConnectionUtils.isTableIdCaseSensitive;

/** The {@link JdbcDataSourceDialect} implementation for MySQL datasource. */
@Slf4j
public class MySqlDialect implements JdbcDataSourceDialect {
    private static final String QUOTED_CHARACTER = "`";
    private static final long serialVersionUID = 1L;
    private final MySqlSourceConfig sourceConfig;
    private transient MySqlSchema mySqlSchema;
    private final Map<TableId, CatalogTable> tableMap;

    public MySqlDialect(MySqlSourceConfigFactory configFactory, List<CatalogTable> catalogTables) {
        this.sourceConfig = configFactory.create(0);
        this.tableMap = CatalogTableUtils.convertTables(catalogTables);
    }

    @Override
    public String getName() {
        return DatabaseIdentifier.MYSQL;
    }

    @Override
    public boolean isDataCollectionIdCaseSensitive(JdbcSourceConfig sourceConfig) {
        try (JdbcConnection jdbcConnection = openJdbcConnection(sourceConfig)) {
            return isDataCollectionIdCaseSensitive(jdbcConnection);
        } catch (SQLException e) {
            throw new SeaTunnelException("Error reading MySQL variables: " + e.getMessage(), e);
        }
    }

    private boolean isDataCollectionIdCaseSensitive(JdbcConnection jdbcConnection) {
        return isTableIdCaseSensitive(jdbcConnection);
    }

    @Override
    public JdbcConnection openJdbcConnection(JdbcSourceConfig sourceConfig) {
        return MySqlConnectionUtils.createMySqlConnection(sourceConfig.getDbzConfiguration());
    }

    @Override
    public ChunkSplitter createChunkSplitter(JdbcSourceConfig sourceConfig) {
        return new MySqlChunkSplitter(sourceConfig, this);
    }

    /**
     * The catalog tables of a job are resolved once, when the job is planned. A table that matches
     * the table filter but was created later has no catalog table, so its rows cannot be converted.
     * It is not captured until the job is submitted again, and is then read from its snapshot like
     * any other new table. The change stream leaves it out as well, see {@link
     * #createCapturedTablesConnectorConfig(JdbcSourceConfig, boolean)}.
     */
    @Override
    public List<TableId> discoverDataCollections(JdbcSourceConfig sourceConfig) {
        return retainCapturedTables(listTables(sourceConfig));
    }

    @VisibleForTesting
    List<TableId> retainCapturedTables(List<TableId> tables) {
        if (tableMap.isEmpty()) {
            return tables;
        }
        List<TableId> tablesWithoutCatalogTable = retainTables(tables, false);
        if (tablesWithoutCatalogTable.isEmpty()) {
            return tables;
        }
        List<TableId> tablesWithCatalogTable = retainTables(tables, true);
        if (tablesWithCatalogTable.isEmpty()) {
            // Not a table that was added later: the ids of the catalog tables and of the
            // database do not match at all, and skipping would capture nothing.
            throw new SeaTunnelException(
                    String.format(
                            "None of the tables %s that match the table filter is a catalog table of the job %s",
                            tables, tableMap.keySet()));
        }
        log.warn(
                "Tables {} match the table filter but are not catalog tables of the job. "
                        + "They are not captured until the job is submitted again",
                tablesWithoutCatalogTable);
        return tablesWithCatalogTable;
    }

    /**
     * The connector config the change stream is read with. Its table filter names the catalog
     * tables of the job instead of the configured pattern, so the changes of a table that matches
     * the pattern without being a catalog table are dropped where the binlog is read: its schema is
     * never needed and its rows never reach the row converter.
     */
    public MySqlConnectorConfig createCapturedTablesConnectorConfig(
            JdbcSourceConfig sourceConfig, boolean tableIdCaseInsensitive) {
        Configuration dbzConfiguration = sourceConfig.getDbzConfiguration();
        if (tableMap.isEmpty()) {
            return new MySqlConnectorConfig(dbzConfiguration);
        }
        String capturedTables =
                tableMap.keySet().stream()
                        .map(tableId -> capturedTablePattern(tableId, tableIdCaseInsensitive))
                        .collect(Collectors.joining(","));
        return new MySqlConnectorConfig(
                dbzConfiguration
                        .edit()
                        .with(MySqlConnectorConfig.TABLE_INCLUDE_LIST, capturedTables)
                        .build());
    }

    /** Match one catalog table literally in both the change stream and snapshot backfill. */
    public static String capturedTablePattern(TableId tableId, boolean tableIdCaseInsensitive) {
        // Debezium compiles each include-list expression case-insensitively by default.
        String prefix = tableIdCaseInsensitive ? "" : "(?-i)";
        return prefix + literal(tableId.catalog()) + "\\." + literal(tableId.table());
    }

    /** The table filter is a comma separated list of regular expressions. */
    private static String literal(String identifier) {
        return identifier.replaceAll("[^a-zA-Z0-9_]", "\\\\$0");
    }

    private List<TableId> retainTables(List<TableId> tables, boolean withCatalogTable) {
        return tables.stream()
                .filter(tableId -> tableMap.containsKey(tableId) == withCatalogTable)
                .collect(Collectors.toList());
    }

    private List<TableId> listTables(JdbcSourceConfig sourceConfig) {
        MySqlSourceConfig mySqlSourceConfig = (MySqlSourceConfig) sourceConfig;
        try (JdbcConnection jdbcConnection = openJdbcConnection(sourceConfig)) {
            return TableDiscoveryUtils.listTables(
                    jdbcConnection, mySqlSourceConfig.getTableFilters());
        } catch (SQLException e) {
            throw new SeaTunnelException("Error to discover tables: " + e.getMessage(), e);
        }
    }

    @Override
    public TableChanges.TableChange queryTableSchema(JdbcConnection jdbc, TableId tableId) {
        if (mySqlSchema == null) {
            mySqlSchema =
                    new MySqlSchema(sourceConfig, isDataCollectionIdCaseSensitive(jdbc), tableMap);
        }
        return mySqlSchema.getTableSchema(jdbc, tableId);
    }

    @Override
    public MySqlSourceFetchTaskContext createFetchTaskContext(
            SourceSplitBase sourceSplitBase, JdbcSourceConfig taskSourceConfig) {
        return new MySqlSourceFetchTaskContext(taskSourceConfig, this);
    }

    @Override
    public FetchTask<SourceSplitBase> createFetchTask(SourceSplitBase sourceSplitBase) {
        if (sourceSplitBase.isSnapshotSplit()) {
            return new MySqlSnapshotFetchTask(sourceSplitBase.asSnapshotSplit());
        } else {
            return new MySqlBinlogFetchTask(sourceSplitBase.asIncrementalSplit());
        }
    }

    @Override
    public Optional<PrimaryKey> getPrimaryKey(JdbcConnection jdbcConnection, TableId tableId) {
        return Optional.ofNullable(tableMap.get(tableId).getTableSchema().getPrimaryKey());
    }

    @Override
    public List<ConstraintKey> getConstraintKeys(JdbcConnection jdbcConnection, TableId tableId) {
        return tableMap.get(tableId).getTableSchema().getConstraintKeys();
    }
}
