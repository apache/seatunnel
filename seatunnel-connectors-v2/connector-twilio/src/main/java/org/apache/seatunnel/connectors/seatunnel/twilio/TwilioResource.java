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

package org.apache.seatunnel.connectors.seatunnel.twilio;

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
import java.util.Collections;
import java.util.List;

/**
 * The fixed contract of one list resource: its list path, its date-window filter parameter, its
 * column layout and how each column is extracted from a record node. There is no schema inference:
 * every resource emits this exact layout, in this exact order.
 */
@Getter
enum TwilioResource implements Serializable {
    MESSAGES(
            "messages",
            "Messages.json",
            "DateSent",
            columns(
                    Column.text("sid"),
                    Column.text("account_sid"),
                    Column.text("messaging_service_sid"),
                    Column.text("date_created"),
                    Column.text("date_sent"),
                    Column.text("date_updated"),
                    Column.text("from"),
                    Column.text("to"),
                    Column.text("body"),
                    Column.textToNullableInt("num_segments"),
                    Column.textToNullableInt("num_media"),
                    Column.text("direction"),
                    Column.text("status"),
                    Column.numberToNullableInt("error_code"),
                    Column.text("error_message"),
                    Column.text("price"),
                    Column.text("price_unit"),
                    Column.text("api_version"),
                    Column.jsonText("subresource_uris"),
                    Column.text("uri"))),
    CALLS(
            "calls",
            "Calls.json",
            "StartTime",
            columns(
                    Column.text("sid"),
                    Column.text("account_sid"),
                    Column.text("parent_call_sid"),
                    Column.text("phone_number_sid"),
                    Column.text("date_created"),
                    Column.text("date_updated"),
                    Column.text("start_time"),
                    Column.text("end_time"),
                    Column.textToNullableInt("duration"),
                    Column.text("from"),
                    Column.text("to"),
                    Column.text("from_formatted"),
                    Column.text("to_formatted"),
                    Column.text("direction"),
                    Column.text("status"),
                    Column.text("answered_by"),
                    Column.text("forwarded_from"),
                    Column.text("caller_name"),
                    Column.text("trunk_sid"),
                    Column.text("stir_verstat"),
                    Column.textToNullableInt("queue_time"),
                    Column.text("price"),
                    Column.text("price_unit"),
                    Column.text("api_version"),
                    Column.jsonText("subresource_uris"),
                    Column.text("uri")));

    private static List<Column> columns(Column... all) {
        return Collections.unmodifiableList(new ArrayList<>(java.util.Arrays.asList(all)));
    }

    /** Resource name accepted by the {@code resource} option. */
    private final String name;
    /** File part of the list URI, e.g. Messages.json. */
    private final String listPath;
    /** Query parameter the inclusive time window is mapped to: DateSent or StartTime. */
    private final String windowParameter;
    /** Fixed column layout, in emission order. */
    private final List<Column> columns;

    TwilioResource(String name, String listPath, String windowParameter, List<Column> columns) {
        this.name = name;
        this.listPath = listPath;
        this.windowParameter = windowParameter;
        this.columns = columns;
    }

    static TwilioResource of(String name) {
        for (TwilioResource resource : values()) {
            if (resource.name.equals(name)) {
                return resource;
            }
        }
        throw new IllegalArgumentException(
                "Twilio resource must be one of "
                        + String.join(", ", TwilioSourceOptions.RESOURCE_NAMES));
    }

    /** First page request path and query for the inclusive window [start, end]. */
    String firstPageRequest(String accountSid, String startIso, String endIso, int pageSize) {
        return "/2010-04-01/Accounts/"
                + accountSid
                + "/"
                + listPath
                + "?"
                + windowParameter
                + "%3E="
                + startIso
                + "&"
                + windowParameter
                + "%3C="
                + endIso
                + "&PageSize="
                + pageSize;
    }

    /** Path shape every accepted next_page_uri must have: same account, same resource. */
    String getExpectedPathPrefix(String accountSid) {
        return "/2010-04-01/Accounts/" + accountSid + "/" + listPath;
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
                                    : BasicType.INT_TYPE,
                            (Long) null,
                            true,
                            null,
                            column.name()));
        }
        return CatalogTable.of(
                TableIdentifier.of("twilio", TablePath.of("twilio", name)),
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

    /** One fixed column: its name, type and how it is read from a Twilio record node. */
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

        static Column textToNullableInt(String name) {
            return new Column() {
                @Override
                public String name() {
                    return name;
                }

                @Override
                public SqlType type() {
                    return SqlType.INT;
                }

                @Override
                public Object extract(JsonNode record) {
                    JsonNode node = record.get(name);
                    if (node == null || node.isNull()) {
                        return null;
                    }
                    if (node.isNumber()) {
                        return node.asInt();
                    }
                    String text = node.asText();
                    return text.isEmpty() ? null : Integer.parseInt(text.trim());
                }
            };
        }

        /**
         * Object-valued fields the API answers as a JSON map (e.g. subresource_uris): the whole
         * node is re-serialized as JSON text so the nested URIs survive verbatim; Jackson's
         * asText() would collapse an object node to an empty string. A null stays null. A textual
         * value keeps its own text.
         */
        static Column jsonText(String name) {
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
                    if (node == null || node.isNull()) {
                        return null;
                    }
                    return node.isContainerNode() ? node.toString() : node.asText();
                }
            };
        }

        static Column numberToNullableInt(String name) {
            return new Column() {
                @Override
                public String name() {
                    return name;
                }

                @Override
                public SqlType type() {
                    return SqlType.INT;
                }

                @Override
                public Object extract(JsonNode record) {
                    JsonNode node = record.get(name);
                    return node == null || node.isNull() || !node.isNumber() ? null : node.asInt();
                }
            };
        }
    }
}
