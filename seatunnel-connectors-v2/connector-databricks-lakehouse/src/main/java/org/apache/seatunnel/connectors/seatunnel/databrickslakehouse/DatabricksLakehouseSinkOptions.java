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
package org.apache.seatunnel.connectors.seatunnel.databrickslakehouse;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;
import org.apache.seatunnel.api.configuration.util.OptionRule;

import java.util.List;

/**
 * Defines the workspace, staging, Delta table and checkpoint controls for the sink.
 *
 * <p>The bearer credential uses SeaTunnel's masked token option.
 */
public final class DatabricksLakehouseSinkOptions {
    public static final Option<String> WORKSPACE =
            text("workspace", "Databricks workspace HTTPS origin.");
    public static final Option<String> TOKEN = text("token", "Workspace API bearer token.");
    public static final Option<String> WAREHOUSE =
            text("warehouse_id", "Databricks SQL warehouse ID.");
    public static final Option<String> TABLE =
            text("table", "Fully qualified Unity Catalog destination table: catalog.schema.table.");
    public static final Option<String> STAGE =
            text("staging_directory", "Existing absolute directory in a Unity Catalog volume.");
    public static final Option<String> LOAD_ID =
            text(
                    "load_id",
                    "Unique stable load identifier. Preserve it only when restoring this load.");
    public static final Option<String> MODE =
            Options.key("write_mode")
                    .stringType()
                    .defaultValue("append")
                    .withDescription("Use append for COPY INTO or merge for ordered keyed CDC.");
    public static final Option<List<String>> KEYS =
            list("primary_keys", "Input columns used to match Delta rows in merge mode.");
    public static final Option<String> OPERATION =
            text(
                    "operation_column",
                    "Optional String input column naming INSERT, UPDATE, UPSERT or DELETE.");
    public static final Option<Boolean> CREATE =
            flag(
                    "create_table",
                    false,
                    "Create the configured target using the input schema if absent.");
    public static final Option<List<String>> PARTITIONS =
            list("partition_by", "Input columns used to partition a newly created Delta table.");
    public static final Option<Boolean> EVOLVE =
            flag(
                    "schema_evolution",
                    false,
                    "Enable native additive schema evolution for the write.");
    public static final Option<Boolean> PURGE =
            flag(
                    "purge_staged_files",
                    true,
                    "Delete each owned data file after its durable commit marker exists.");
    public static final Option<Integer> BATCH_ROWS =
            number("batch_rows", 1000, "Maximum number of rows in one staged file.");
    public static final Option<Integer> BATCH_BYTES =
            number("batch_bytes", 2097152, "Maximum UTF-8 staged file size in bytes.");
    public static final Option<Integer> MAX_FILES =
            number(
                    "max_files_per_checkpoint",
                    128,
                    "Maximum staged files in one writer checkpoint.");
    public static final Option<Integer> CONNECT =
            number("connect_timeout_ms", 10000, "TCP connect timeout.");
    public static final Option<Integer> REQUEST =
            number("request_timeout_ms", 30000, "Deadline for a single workspace HTTPS request.");
    public static final Option<Integer> STATEMENT =
            number(
                    "statement_timeout_ms",
                    300000,
                    "Deadline across a staged commit and SQL polling.");
    public static final Option<Integer> POLL =
            number(
                    "poll_interval_ms",
                    500,
                    "Delay between status queries for a known SQL statement.");
    public static final Option<Integer> RETRIES =
            number("max_retries", 3, "Additional attempts for retryable workspace calls.");
    public static final Option<Integer> RETRY_DELAY =
            number(
                    "max_retry_delay_ms",
                    30000,
                    "Maximum accepted Retry-After or backoff in milliseconds.");
    public static final Option<String> CERT =
            text(
                    "tls_trust_certificate",
                    "Optional connector-local PEM or base64 DER X.509 trust anchor.");

    private DatabricksLakehouseSinkOptions() {}

    static OptionRule rule() {
        return OptionRule.builder()
                .required(WORKSPACE, TOKEN, WAREHOUSE, TABLE, STAGE, LOAD_ID)
                .optional(
                        MODE,
                        KEYS,
                        OPERATION,
                        CREATE,
                        PARTITIONS,
                        EVOLVE,
                        PURGE,
                        BATCH_ROWS,
                        BATCH_BYTES,
                        MAX_FILES,
                        CONNECT,
                        REQUEST,
                        STATEMENT,
                        POLL,
                        RETRIES,
                        RETRY_DELAY,
                        CERT)
                .build();
    }

    private static Option<String> text(String name, String description) {
        return Options.key(name).stringType().noDefaultValue().withDescription(description);
    }

    private static Option<List<String>> list(String name, String description) {
        return Options.key(name).listType().defaultValue(List.of()).withDescription(description);
    }

    private static Option<Integer> number(String name, int value, String description) {
        return Options.key(name).intType().defaultValue(value).withDescription(description);
    }

    private static Option<Boolean> flag(String name, boolean value, String description) {
        return Options.key(name).booleanType().defaultValue(value).withDescription(description);
    }
}
