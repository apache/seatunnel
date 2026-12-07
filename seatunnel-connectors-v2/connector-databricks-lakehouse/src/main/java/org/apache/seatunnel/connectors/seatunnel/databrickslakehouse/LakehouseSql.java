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

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

/**
 * Builds staged Delta SQL from validated identifiers and the source's typed layout.
 *
 * <p>Each COPY selects the exact owned file. Each MERGE uses an explicit job-local operation
 * column.
 */
final class LakehouseSql {
    static final String INTERNAL_OPERATION = "_seatunnel_lakehouse_operation";

    private final LakehouseConfig config;
    private final LakehouseSchema schema;
    private final String decoding;
    private final String names;

    LakehouseSql(LakehouseConfig config, LakehouseSchema schema) {
        this.config = config;
        this.schema = schema;
        decoding =
                "from_json(row_payload, "
                        + literal(schema.ddl)
                        + ", "
                        + "map('mode','FAILFAST','timeZone','UTC','timestampFormat',"
                        + literal("yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX")
                        + ",'timestampNTZFormat',"
                        + literal("yyyy-MM-dd'T'HH:mm:ss.SSSSSS")
                        + "))";
        names =
                schema.columns.stream()
                        .map(LakehouseConfig::quote)
                        .collect(Collectors.joining(", "));
    }

    String createTable() {
        String partitions =
                config.partitions.isEmpty()
                        ? ""
                        : " PARTITIONED BY ("
                                + config.partitions.stream()
                                        .map(LakehouseConfig::quote)
                                        .collect(Collectors.joining(", "))
                                + ")";
        return "CREATE TABLE IF NOT EXISTS "
                + config.target
                + " ("
                + schema.ddl
                + ") USING DELTA"
                + partitions;
    }

    /**
     * Selects recognized rows and types from one checkpoint-owned staged file.
     *
     * <p>The stage reference doubles as a stable SQL audit marker for ambiguous submissions.
     */
    String write(String fileName, String reference) {
        String command = config.merge ? merge(fileName) : copy(fileName);
        return "/* seatunnel_load_" + reference + " */ " + command;
    }

    private String copy(String fileName) {
        List<String> typed = new ArrayList<>();
        for (String field : schema.columns) {
            String column = LakehouseConfig.quote(field);
            typed.add(decoding + "." + column + " AS " + column);
        }
        return "COPY INTO "
                + config.target
                + " FROM (SELECT "
                + String.join(", ", typed)
                + " FROM "
                + literal(config.directory + "/")
                + ")"
                + " FILEFORMAT = JSON FILES = ("
                + literal(fileName)
                + ")"
                + " FORMAT_OPTIONS ('mode' = 'FAILFAST')"
                + " COPY_OPTIONS ('force' = 'false', 'mergeSchema' = '"
                + config.evolution
                + "')";
    }

    private String merge(String fileName) {
        String source =
                "(SELECT parsed.*, row_operation AS "
                        + INTERNAL_OPERATION
                        + " FROM (SELECT "
                        + decoding
                        + " AS parsed, row_operation FROM read_files("
                        + literal(config.directory + "/" + fileName)
                        + ", format => 'json', schema => 'row_payload STRING, row_operation STRING',"
                        + " mode => 'FAILFAST')))";
        String join =
                schema.keyNames.stream()
                        .map(LakehouseConfig::quote)
                        .map(column -> "t." + column + " = s." + column)
                        .collect(Collectors.joining(" AND "));
        String update =
                schema.columns.stream()
                        .map(LakehouseConfig::quote)
                        .map(column -> "t." + column + " = s." + column)
                        .collect(Collectors.joining(", "));
        String values =
                schema.columns.stream()
                        .map(LakehouseConfig::quote)
                        .map(column -> "s." + column)
                        .collect(Collectors.joining(", "));
        String op = "s." + INTERNAL_OPERATION;
        String firstKey = schema.keyNames.get(0);
        String keyType = schema.types.get(schema.columns.indexOf(firstKey));
        String prefix = config.evolution ? "MERGE WITH SCHEMA EVOLUTION INTO " : "MERGE INTO ";
        return prefix
                + config.target
                + " t USING "
                + source
                + " s ON "
                + join
                + " WHEN MATCHED AND "
                + op
                + " = 'DELETE' THEN DELETE"
                + " WHEN MATCHED AND "
                + op
                + " = 'INSERT' THEN UPDATE SET t."
                + LakehouseConfig.quote(firstKey)
                + " = CAST(raise_error('Duplicate Databricks Lakehouse INSERT key') AS "
                + keyType
                + ")"
                + " WHEN MATCHED AND "
                + op
                + " IN ('UPDATE', 'UPSERT') THEN UPDATE SET "
                + update
                + " WHEN NOT MATCHED AND "
                + op
                + " IN ('INSERT', 'UPSERT') THEN INSERT ("
                + names
                + ") VALUES ("
                + values
                + ")";
    }

    private static String literal(String text) {
        return "'" + text.replace("\\", "\\\\").replace("'", "\\'") + "'";
    }
}
