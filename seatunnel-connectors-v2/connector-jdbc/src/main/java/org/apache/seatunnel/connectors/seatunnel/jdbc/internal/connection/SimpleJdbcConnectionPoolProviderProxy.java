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

package org.apache.seatunnel.connectors.seatunnel.jdbc.internal.connection;

import org.apache.seatunnel.connectors.seatunnel.jdbc.config.JdbcConnectionConfig;
import org.apache.seatunnel.connectors.seatunnel.jdbc.sink.ConnectionPoolManager;

import lombok.extern.slf4j.Slf4j;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Optional;

@Slf4j
public class SimpleJdbcConnectionPoolProviderProxy implements JdbcConnectionProvider {

    private final transient ConnectionPoolManager poolManager;
    private final JdbcConnectionConfig jdbcConfig;
    private final int queueIndex;

    public SimpleJdbcConnectionPoolProviderProxy(
            ConnectionPoolManager poolManager, JdbcConnectionConfig jdbcConfig, int queueIndex) {
        this.jdbcConfig = jdbcConfig;
        this.poolManager = poolManager;
        this.queueIndex = queueIndex;
    }

    @Override
    public Connection getConnection() {
        return poolManager.getConnection(queueIndex);
    }

    /**
     * Note that this is not a pure predicate. {@code getConnection} validates the cached connection
     * and replaces it when it is no longer usable, so calling this can repair the cached connection
     * as a side effect and then report it valid. That is intended: for a connection held per queue
     * index there is nothing a caller could usefully do with "invalid" other than ask for a new
     * one.
     */
    @Override
    public boolean isConnectionValid() throws SQLException {
        return poolManager.containsConnection(queueIndex)
                && JdbcConnectionValidationUtils.isConnectionValid(
                        poolManager.getConnection(queueIndex), jdbcConfig);
    }

    @Override
    public Connection getOrEstablishConnection() {
        return poolManager.getConnection(queueIndex);
    }

    @Override
    public void closeConnection() {
        closeConnection(false);
    }

    private void closeConnection(boolean evict) {
        try (Connection connection = poolManager.remove(queueIndex)) {
            if (evict && connection != null) {
                // A failed isValid() probe need not throw a SQLException that marks the lease
                // broken. Hikari can otherwise lend the same dead session back on immediate retry.
                poolManager.getConnectionPool().evictConnection(connection);
            }
        } catch (SQLException e) {
            log.warn("JDBC connection close failed.", e);
        }
    }

    @Override
    public Connection reestablishConnection() {
        closeConnection(true);
        return getOrEstablishConnection();
    }

    /** Writers on one queue index share a connection, so they also share its transaction state. */
    @Override
    public Optional<JdbcTransactionStateManager> getTransactionStateManager() {
        return Optional.of(poolManager.getTransactionStateManager(queueIndex));
    }
}
