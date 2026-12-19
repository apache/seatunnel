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

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;

import java.io.Serializable;
import java.util.List;
import java.util.Objects;

/**
 * Validates driver and snapshot bounds before running catalog queries.
 *
 * <p>Connection identities travel as separate driver properties rather than JDBC URL fragments.
 */
final class SqlServerCtConfig implements Serializable {
    private static final long serialVersionUID = 1L;
    static final int MAX_TABLES = 128;
    static final int MAX_CANDIDATES = 4096;
    final String host;
    final String database;
    final String username;
    final String password;
    final String generation;
    final int port;
    final boolean includeCurrent;
    final boolean alphabetical;
    final boolean scanOnce;
    final boolean trustCertificate;
    final int loginTimeout;
    final int queryTimeout;
    final int socketTimeout;
    final int snapshotTimeout;
    final int pollInterval;
    final int pageSize;
    final int maxRowBytes;
    final int maxPageBytes;
    final List<SqlServerCtTableGroup> groups;

    SqlServerCtConfig(ReadonlyConfig options) {
        host = checkText(options.get(SqlServerCtSourceOptions.HOST), "host", 253, false);
        if (!host.matches("[a-zA-Z0-9.:%_-]+") || host.startsWith(".")) {
            throw invalid("host must be a SQL Server DNS name or IP address");
        }
        database =
                checkText(options.get(SqlServerCtSourceOptions.DATABASE), "database", 128, false);
        username =
                checkText(options.get(SqlServerCtSourceOptions.USERNAME), "username", 256, false);
        password =
                checkText(options.get(SqlServerCtSourceOptions.PASSWORD), "password", 1024, false);
        generation =
                checkText(
                        options.getOptional(SqlServerCtSourceOptions.DATABASE_GENERATION)
                                .orElse(""),
                        "database_generation",
                        128,
                        true);
        port = range(options, SqlServerCtSourceOptions.PORT, 1, 65535);
        String order = options.get(SqlServerCtSourceOptions.TABLE_ORDER);
        if (!"catalog".equals(order) && !"alphabetical".equals(order)) {
            throw invalid("table_order must be catalog or alphabetical");
        }
        alphabetical = "alphabetical".equals(order);
        includeCurrent = options.get(SqlServerCtSourceOptions.INCLUDE_CURRENT);
        scanOnce = options.get(SqlServerCtSourceOptions.SCAN_ONCE);
        trustCertificate = options.get(SqlServerCtSourceOptions.TRUST_CERTIFICATE);
        loginTimeout = range(options, SqlServerCtSourceOptions.LOGIN_TIMEOUT, 1, 120);
        queryTimeout = range(options, SqlServerCtSourceOptions.QUERY_TIMEOUT, 1, 120);
        socketTimeout = range(options, SqlServerCtSourceOptions.SOCKET_TIMEOUT, 1000, 180000);
        snapshotTimeout = range(options, SqlServerCtSourceOptions.SNAPSHOT_TIMEOUT, 1000, 900000);
        pollInterval = range(options, SqlServerCtSourceOptions.POLL_INTERVAL, 50, 60000);
        pageSize = range(options, SqlServerCtSourceOptions.PAGE_SIZE, 1, 4096);
        maxRowBytes = range(options, SqlServerCtSourceOptions.MAX_ROW_BYTES, 1024, 8388608);
        maxPageBytes = range(options, SqlServerCtSourceOptions.MAX_PAGE_BYTES, 1024, 33554432);
        if (maxPageBytes < maxRowBytes) {
            throw invalid("max_page_bytes must be at least max_row_bytes");
        }
        List<SqlServerCtTableGroup> selected = options.get(SqlServerCtSourceOptions.GROUPS);
        if (selected == null
                || selected.isEmpty()
                || selected.size() > 32
                || selected.stream().anyMatch(Objects::isNull)) {
            throw invalid("table_groups must contain 1 to 32 configurations");
        }
        selected.forEach(SqlServerCtTableGroup::validate);
        groups = List.copyOf(selected);
    }

    private static int range(ReadonlyConfig config, Option<Integer> opt, int min, int max) {
        int value = config.get(opt);
        if (value < min || value > max) {
            throw invalid(opt.key() + " is outside its supported range");
        }
        return value;
    }

    static String checkText(String text, String label, int limit, boolean allowEmpty) {
        if (text == null
                || (!allowEmpty && text.isBlank())
                || text.length() > limit
                || text.chars().anyMatch(Character::isISOControl)) {
            throw invalid(label + " has an invalid value");
        }
        return text;
    }

    static IllegalArgumentException invalid(String detail) {
        return new IllegalArgumentException("SQL Server Change Tracking " + detail);
    }
}
