/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.seatunnel.connectors.seatunnel.sendgrid;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;

import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SqlType;

import lombok.Getter;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

/**
 * The fixed contract of one suppression list: its endpoint path, its column layout and how each
 * column is extracted from a record node. There is no schema inference: every resource emits this
 * exact layout, in this exact order.
 */
@Getter
enum SendGridResource implements Serializable {
    BLOCKS(
            "blocks",
            "/v3/suppression/blocks",
            columns(
                    Column.epochSeconds("created"),
                    Column.text("email"),
                    Column.text("reason"),
                    Column.text("status"))),
    BOUNCES(
            "bounces",
            "/v3/suppression/bounces",
            columns(
                    Column.epochSeconds("created"),
                    Column.text("email"),
                    Column.text("reason"),
                    Column.text("status"))),
    SPAM_REPORTS(
            "spam_reports",
            "/v3/suppression/spam_reports",
            columns(Column.epochSeconds("created"), Column.text("email"), Column.text("ip")));

    private static List<Column> columns(Column... all) {
        return Collections.unmodifiableList(new ArrayList<>(Arrays.asList(all)));
    }

    /** Resource name accepted by the {@code resource} option. */
    private final String name;
    /** Path of the list endpoint under the configured base_url. */
    private final String listPath;
    /** Fixed column layout, in emission order. */
    private final List<Column> columns;

    SendGridResource(String name, String listPath, List<Column> columns) {
        this.name = name;
        this.listPath = listPath;
        this.columns = columns;
    }

    static SendGridResource of(String name) {
        for (SendGridResource resource : values()) {
            if (resource.name.equals(name)) {
                return resource;
            }
        }
        throw new IllegalArgumentException(
                "SendGrid resource must be one of "
                        + String.join(", ", SendGridSourceOptions.RESOURCE_NAMES));
    }

    /**
     * One page request for the inclusive server-side window [startEpoch, endEpoch] at the given
     * offset. The API has no cursor: pagination is plain offset stepping.
     */
    String pageRequest(long startEpoch, long endEpoch, int limit, long offset) {
        return listPath
                + "?start_time="
                + startEpoch
                + "&end_time="
                + endEpoch
                + "&limit="
                + limit
                + "&offset="
                + offset;
    }

    /** The fixed catalog table emitted for this resource. */
    CatalogTable fixedCatalogTable() {
        List<org.apache.seatunnel.api.table.catalog.Column> catalogColumns = new ArrayList<>();
        for (Column column : columns) {
            catalogColumns.add(
                    PhysicalColumn.of(
                            column.name(),
                            column.type() == SqlType.STRING
                                    ? BasicType.STRING_TYPE
                                    : BasicType.LONG_TYPE,
                            (Long) null,
                            true,
                            null,
                            column.name()));
        }
        return CatalogTable.of(
                TableIdentifier.of("sendgrid", TablePath.of("sendgrid", name)),
                TableSchema.builder().columns(catalogColumns).build(),
                Collections.emptyMap(),
                Collections.emptyList(),
                "");
    }

    Object[] extract(JsonNode record, int size) {
        Object[] fields = new Object[size];
        for (int i = 0; i < size && i < columns.size(); i++) {
            fields[i] = columns.get(i).extract(record);
        }
        return fields;
    }

    /** One fixed column: its name, type and how it is read from a SendGrid record node. */
    interface Column extends Serializable {
        String name();

        SqlType type();

        Object extract(JsonNode record);

        static Column text(String name) {
            return new Column() {
                @Override
                public String name() {
                    return name;
                }

                @Override
                public SqlType type() {
                    return SqlType.STRING;
                }

                @Override
                public Object extract(JsonNode record) {
                    JsonNode node = record.get(name);
                    return node == null || node.isNull() ? null : node.asText();
                }
            };
        }

        /**
         * The API documents {@code created} as a unix-time-second integer; it is carried through as
         * a BIGINT without any timezone reinterpretation, because the window mapping itself already
         * deals exclusively in epoch seconds.
         */
        static Column epochSeconds(String name) {
            return new Column() {
                @Override
                public String name() {
                    return name;
                }

                @Override
                public SqlType type() {
                    return SqlType.BIGINT;
                }

                @Override
                public Object extract(JsonNode record) {
                    JsonNode node = record.get(name);
                    if (node == null || node.isNull()) {
                        return null;
                    }
                    if (node.isNumber()) {
                        return node.asLong();
                    }
                    if (node.isTextual()) {
                        String text = node.asText().trim();
                        return text.isEmpty() ? null : Long.parseLong(text);
                    }
                    throw new IllegalArgumentException(
                            "SendGrid " + name + " must be a unix timestamp number");
                }
            };
        }
    }
}
