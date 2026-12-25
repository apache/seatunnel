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

package org.apache.seatunnel.connectors.seatunnel.jdbc.sink;

import org.apache.seatunnel.api.common.SeaTunnelAPIErrorCode;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.sink.SupportMultiTableSinkWriter;
import org.apache.seatunnel.api.sink.SupportSchemaEvolutionSinkWriter;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.schema.event.RestoreTableSchemaEvent;
import org.apache.seatunnel.api.table.schema.event.SchemaChangeEvent;
import org.apache.seatunnel.api.table.schema.handler.TableSchemaChangeEventDispatcher;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.jdbc.config.JdbcSinkConfig;
import org.apache.seatunnel.connectors.seatunnel.jdbc.exception.JdbcConnectorErrorCode;
import org.apache.seatunnel.connectors.seatunnel.jdbc.exception.JdbcConnectorException;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.JdbcOutputFormat;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.JdbcOutputFormatBuilder;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.connection.JdbcConnectionProvider;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.JdbcDialect;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.executor.JdbcBatchStatementExecutor;
import org.apache.seatunnel.connectors.seatunnel.jdbc.state.JdbcSinkState;
import org.apache.seatunnel.connectors.seatunnel.jdbc.state.XidInfo;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.sql.Connection;
import java.util.Optional;

@Slf4j
public abstract class AbstractJdbcSinkWriter<ResourceT>
        implements SinkWriter<SeaTunnelRow, XidInfo, JdbcSinkState>,
                SupportMultiTableSinkWriter<ResourceT>,
                SupportSchemaEvolutionSinkWriter {

    protected JdbcDialect dialect;
    protected TablePath sinkTablePath;
    protected TableSchema tableSchema;
    protected TableSchema databaseTableSchema;
    protected transient boolean isOpen;
    protected JdbcConnectionProvider connectionProvider;
    protected JdbcSinkConfig jdbcSinkConfig;
    protected JdbcOutputFormat<SeaTunnelRow, JdbcBatchStatementExecutor<SeaTunnelRow>> outputFormat;

    /**
     * Whether every successful batch flush should commit the connection when it uses manual commit.
     * Only the non-XA writer sets this to true, and only when checkpointing is disabled, so rebuilt
     * output formats keep the same commit boundary after schema changes.
     */
    protected boolean commitOnFlush;

    protected TableSchemaChangeEventDispatcher tableSchemaChanger =
            new TableSchemaChangeEventDispatcher();

    @Override
    public void applySchemaChange(SchemaChangeEvent event) throws IOException {
        if (!(event instanceof RestoreTableSchemaEvent) && !dialect.supportsSchemaChange()) {
            throw new JdbcConnectorException(
                    SeaTunnelAPIErrorCode.CONFIG_VALIDATION_FAILED,
                    dialect.dialectName() + " JDBC dialect does not support schema changes");
        }
        TableSchema changedSchema = tableSchemaChanger.reset(tableSchema).apply(event);
        validateUpdateCondition(changedSchema, event);
        this.tableSchema = changedSchema;
        reOpenOutputFormat(event);
    }

    /**
     * Checks {@code update_condition_sql} against the schema after a change, before pending work is
     * committed and the change is applied to the sink table, so a change that the condition cannot
     * follow, such as dropping a column it uses, fails without altering the table.
     */
    private void validateUpdateCondition(TableSchema changedSchema, SchemaChangeEvent event) {
        if (jdbcSinkConfig.getUpdateConditionSql() == null) {
            return;
        }
        try {
            JdbcOutputFormatBuilder.resolveUpdateCondition(dialect, jdbcSinkConfig, changedSchema);
        } catch (JdbcConnectorException e) {
            throw new JdbcConnectorException(
                    SeaTunnelAPIErrorCode.CONFIG_VALIDATION_FAILED,
                    String.format(
                            "Schema change %s on table %s is not compatible with"
                                    + " update_condition_sql, the sink table was not changed: %s",
                            event.getEventType(), sinkTablePath, e.getMessage()),
                    e);
        }
    }

    /**
     * Exposes the resolved physical JDBC sink table so the multi-table coordinator can fan schema
     * changes out to every sibling writer that shares the same destination table.
     */
    @Override
    public Optional<String> getPhysicalSinkTableIdentifier() {
        return sinkTablePath == null ? Optional.empty() : Optional.of(sinkTablePath.getFullName());
    }

    protected void reOpenOutputFormat(SchemaChangeEvent event) throws IOException {
        this.prepareCommit();
        if (!(event instanceof RestoreTableSchemaEvent)) {
            JdbcConnectionProvider refreshTableSchemaConnectionProvider =
                    dialect.getJdbcConnectionProvider(jdbcSinkConfig.getJdbcConnectionConfig());
            try (Connection connection =
                    refreshTableSchemaConnectionProvider.getOrEstablishConnection()) {
                dialect.applySchemaChange(connection, sinkTablePath, event);
            } catch (Throwable e) {
                throw new JdbcConnectorException(
                        JdbcConnectorErrorCode.REFRESH_PHYSICAL_TABLESCHEMA_BY_SCHEMA_CHANGE_EVENT,
                        e);
            }
        } else {
            log.info(
                    "Restore runtime schema for table {} without applying physical DDL",
                    sinkTablePath);
        }

        this.outputFormat =
                new JdbcOutputFormatBuilder(
                                dialect,
                                connectionProvider,
                                jdbcSinkConfig,
                                tableSchema,
                                databaseTableSchema)
                        .commitOnFlush(commitOnFlush)
                        .build();
        this.outputFormat.open();
    }
}
