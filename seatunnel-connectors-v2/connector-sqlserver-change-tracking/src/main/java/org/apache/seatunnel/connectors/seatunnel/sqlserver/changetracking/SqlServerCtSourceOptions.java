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
import org.apache.seatunnel.api.configuration.Options;

import java.util.List;

/**
 * Defines the SQL Server Change Tracking connection, table selection and scan options.
 *
 * <p>Credentials have the same names as other SeaTunnel JDBC connectors.
 */
final class SqlServerCtSourceOptions {
    static final String NAME = "SqlServerChangeTracking";
    static final Option<String> HOST = text("host", "SQL Server DNS name or IP address.");
    static final Option<String> DATABASE =
            text("database", "Database with Change Tracking enabled.");
    static final Option<String> USERNAME = text("username", "SQL Server login.");
    static final Option<String> PASSWORD = text("password", "SQL Server login password.");
    static final Option<String> DATABASE_GENERATION =
            text(
                    "database_generation",
                    "Optional database lineage value. Change after restoring an older database.");
    static final Option<String> TABLE_ORDER =
            Options.key("table_order")
                    .stringType()
                    .defaultValue("catalog")
                    .withDescription(
                            "Read groups in catalog order or order all tables alphabetically.");
    static final Option<Integer> PORT = size("port", 1433, "SQL Server TCP port.");
    static final Option<List<SqlServerCtTableGroup>> GROUPS =
            Options.key("table_groups")
                    .listType(SqlServerCtTableGroup.class)
                    .noDefaultValue()
                    .withDescription(
                            "Table groups with schema, SQL LIKE pattern, exclude regex and initial version.");
    static final Option<Boolean> INCLUDE_CURRENT =
            Options.key("include_current")
                    .booleanType()
                    .defaultValue(true)
                    .withDescription(
                            "Join net changes with current table columns in the same snapshot.");
    static final Option<Boolean> SCAN_ONCE =
            Options.key("scan_once")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription("Complete after the first fully emitted snapshot.");
    static final Option<Boolean> TRUST_CERTIFICATE =
            Options.key("trust_server_certificate")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Explicitly skip certificate validation for the encrypted connection.");
    static final Option<Integer> LOGIN_TIMEOUT =
            size("login_timeout_s", 15, "Connection time limit in seconds.");
    static final Option<Integer> QUERY_TIMEOUT =
            size("query_timeout_s", 30, "Statement time limit in seconds.");
    static final Option<Integer> SOCKET_TIMEOUT =
            size("socket_timeout_ms", 45000, "Socket I/O time limit in milliseconds.");
    static final Option<Integer> SNAPSHOT_TIMEOUT =
            size(
                    "snapshot_timeout_ms",
                    180000,
                    "Total time allowed for one database snapshot, including row publication.");
    static final Option<Integer> POLL_INTERVAL =
            size("poll_interval_ms", 1000, "Delay before opening the next change snapshot.");
    static final Option<Integer> PAGE_SIZE =
            size("page_size", 256, "Maximum rows selected by one keyset page.");
    static final Option<Integer> MAX_ROW_BYTES =
            size("max_row_bytes", 1048576, "Maximum variable-length data retained for one row.");
    static final Option<Integer> MAX_PAGE_BYTES =
            size("max_page_bytes", 8388608, "Maximum variable-length data retained for one page.");

    private SqlServerCtSourceOptions() {}

    private static Option<String> text(String key, String description) {
        return Options.key(key).stringType().noDefaultValue().withDescription(description);
    }

    private static Option<Integer> size(String key, int standard, String description) {
        return Options.key(key).intType().defaultValue(standard).withDescription(description);
    }
}
