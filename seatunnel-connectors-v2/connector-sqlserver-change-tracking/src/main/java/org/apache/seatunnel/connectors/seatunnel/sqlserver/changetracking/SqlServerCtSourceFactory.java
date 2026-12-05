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

package org.apache.seatunnel.connectors.seatunnel.sqlserver.changetracking;

import org.apache.seatunnel.api.configuration.util.OptionRule;
import org.apache.seatunnel.api.source.SeaTunnelSource;
import org.apache.seatunnel.api.source.SourceSplit;
import org.apache.seatunnel.api.table.connector.TableSource;
import org.apache.seatunnel.api.table.factory.Factory;
import org.apache.seatunnel.api.table.factory.TableSourceFactory;
import org.apache.seatunnel.api.table.factory.TableSourceFactoryContext;

import com.google.auto.service.AutoService;

import java.io.Serializable;
import java.sql.SQLException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.apache.seatunnel.connectors.seatunnel.sqlserver.changetracking.SqlServerCtSourceOptions.DATABASE;
import static org.apache.seatunnel.connectors.seatunnel.sqlserver.changetracking.SqlServerCtSourceOptions.DATABASE_GENERATION;
import static org.apache.seatunnel.connectors.seatunnel.sqlserver.changetracking.SqlServerCtSourceOptions.GROUPS;
import static org.apache.seatunnel.connectors.seatunnel.sqlserver.changetracking.SqlServerCtSourceOptions.HOST;
import static org.apache.seatunnel.connectors.seatunnel.sqlserver.changetracking.SqlServerCtSourceOptions.INCLUDE_CURRENT;
import static org.apache.seatunnel.connectors.seatunnel.sqlserver.changetracking.SqlServerCtSourceOptions.LOGIN_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.sqlserver.changetracking.SqlServerCtSourceOptions.MAX_PAGE_BYTES;
import static org.apache.seatunnel.connectors.seatunnel.sqlserver.changetracking.SqlServerCtSourceOptions.MAX_ROW_BYTES;
import static org.apache.seatunnel.connectors.seatunnel.sqlserver.changetracking.SqlServerCtSourceOptions.PAGE_SIZE;
import static org.apache.seatunnel.connectors.seatunnel.sqlserver.changetracking.SqlServerCtSourceOptions.PASSWORD;
import static org.apache.seatunnel.connectors.seatunnel.sqlserver.changetracking.SqlServerCtSourceOptions.POLL_INTERVAL;
import static org.apache.seatunnel.connectors.seatunnel.sqlserver.changetracking.SqlServerCtSourceOptions.PORT;
import static org.apache.seatunnel.connectors.seatunnel.sqlserver.changetracking.SqlServerCtSourceOptions.QUERY_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.sqlserver.changetracking.SqlServerCtSourceOptions.SCAN_ONCE;
import static org.apache.seatunnel.connectors.seatunnel.sqlserver.changetracking.SqlServerCtSourceOptions.SNAPSHOT_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.sqlserver.changetracking.SqlServerCtSourceOptions.SOCKET_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.sqlserver.changetracking.SqlServerCtSourceOptions.TABLE_ORDER;
import static org.apache.seatunnel.connectors.seatunnel.sqlserver.changetracking.SqlServerCtSourceOptions.TRUST_CERTIFICATE;
import static org.apache.seatunnel.connectors.seatunnel.sqlserver.changetracking.SqlServerCtSourceOptions.USERNAME;

/**
 * Registers a separate SQL Server Change Tracking source with an independent SQL lifecycle.
 *
 * <p>The factory discovers table shapes and initial versions before the engine builds its plan.
 */
@AutoService(Factory.class)
public final class SqlServerCtSourceFactory implements TableSourceFactory {
    @Override
    public String factoryIdentifier() {
        return SqlServerCtSourceOptions.NAME;
    }

    @Override
    public OptionRule optionRule() {
        return OptionRule.builder()
                .required(HOST, DATABASE, USERNAME, PASSWORD, GROUPS)
                .optional(
                        PORT,
                        INCLUDE_CURRENT,
                        SCAN_ONCE,
                        TRUST_CERTIFICATE,
                        LOGIN_TIMEOUT,
                        QUERY_TIMEOUT,
                        SOCKET_TIMEOUT,
                        SNAPSHOT_TIMEOUT,
                        POLL_INTERVAL,
                        PAGE_SIZE,
                        MAX_ROW_BYTES,
                        MAX_PAGE_BYTES,
                        DATABASE_GENERATION,
                        TABLE_ORDER)
                .build();
    }

    /**
     * Builds a table source whose initial snapshot and metadata have finite driver deadlines.
     *
     * <p>A failed discovery never returns a partially planned table inventory.
     */
    @Override
    @SuppressWarnings("unchecked")
    public <T, SplitT extends SourceSplit, StateT extends Serializable>
            TableSource<T, SplitT, StateT> createSource(TableSourceFactoryContext context) {
        SqlServerCtConfig config = new SqlServerCtConfig(context.getOptions());
        SqlServerCtCatalog.Metadata metadata = discover(config);
        return () -> (SeaTunnelSource<T, SplitT, StateT>) new SqlServerCtSource(config, metadata);
    }

    private static SqlServerCtCatalog.Metadata discover(SqlServerCtConfig config) {
        ExecutorService reader =
                Executors.newSingleThreadExecutor(
                        task -> {
                            Thread thread = new Thread(task, "seatunnel-sqlserver-ct-catalog");
                            thread.setDaemon(true);
                            return thread;
                        });
        try (SqlServerCtDatabase db = new SqlServerCtDatabase(config)) {
            Future<SqlServerCtCatalog.Metadata> future =
                    reader.submit(() -> SqlServerCtCatalog.discover(config, db));
            try {
                return future.get(config.snapshotTimeout, TimeUnit.MILLISECONDS);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
                throw SqlServerCtConfig.invalid("metadata discovery canceled");
            } catch (TimeoutException ignored) {
                throw SqlServerCtConfig.invalid("metadata discovery exceeded snapshot_timeout_ms");
            } catch (ExecutionException error) {
                Throwable cause = error.getCause();
                if (cause instanceof SQLException) {
                    throw SqlServerCtConfig.invalid(
                            SqlServerCtDatabase.sanitized(
                                            "metadata discovery", (SQLException) cause)
                                    .getMessage());
                }
                if (cause instanceof IllegalArgumentException) {
                    throw SqlServerCtConfig.invalid("invalid table group or source metadata");
                }
                throw SqlServerCtConfig.invalid("metadata worker failed");
            } finally {
                future.cancel(true);
            }
        } finally {
            reader.shutdownNow();
        }
    }

    @Override
    public Class<? extends SeaTunnelSource> getSourceClass() {
        return SqlServerCtSource.class;
    }
}
