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

package org.apache.seatunnel.connectors.seatunnel.openai;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;

import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SqlType;

import lombok.Getter;

import java.io.Serializable;
import java.io.UnsupportedEncodingException;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

/**
 * The three V1 resources, each a stable OpenAI list endpoint over one shared envelope: {data,
 * first_id, last_id, has_more} with created_at ordering and an after-cursor. Column extractors are
 * declared here so the row schema is visible in one place; object-valued fields (file_counts,
 * errors, request_counts, usage, metadata) are re-serialized as JSON text - see {@link #jsonText}.
 *
 * <p>All field names and their nullability follow the official OpenAPI specification (v2.3.0):
 * OpenAIFile, VectorStoreObject and Batch schemas. The deprecated file status/status_details fields
 * are kept as nullable columns because they are still returned by the current API.
 */
@Getter
enum OpenAIResource implements Serializable {
    FILES(
            "files",
            Collections.unmodifiableList(
                    Arrays.asList(
                            Column.text("id"),
                            Column.text("object"),
                            Column.textToNullableLong("bytes"),
                            Column.textToNullableLong("created_at"),
                            Column.textToNullableLong("expires_at"),
                            Column.text("filename"),
                            Column.text("purpose"),
                            Column.text("status"),
                            Column.text("status_details")))),
    VECTOR_STORES(
            "vector_stores",
            Collections.unmodifiableList(
                    Arrays.asList(
                            Column.text("id"),
                            Column.text("object"),
                            Column.textToNullableLong("created_at"),
                            Column.text("name"),
                            Column.textToNullableLong("usage_bytes"),
                            Column.jsonText("file_counts"),
                            Column.text("status"),
                            Column.textToNullableLong("last_active_at"),
                            Column.jsonText("metadata")))),
    BATCHES(
            "batches",
            Collections.unmodifiableList(
                    Arrays.asList(
                            Column.text("id"),
                            Column.text("object"),
                            Column.text("endpoint"),
                            Column.text("model"),
                            Column.jsonText("errors"),
                            Column.text("input_file_id"),
                            Column.text("completion_window"),
                            Column.text("status"),
                            Column.textToNullableLong("created_at"),
                            Column.textToNullableLong("in_progress_at"),
                            Column.textToNullableLong("completed_at"),
                            Column.jsonText("request_counts"),
                            Column.jsonText("usage"))));

    /** Resource name accepted by the {@code resource} option. */
    private final String name;
    /** Fixed column layout, in emission order. */
    private final List<Column> columns;

    OpenAIResource(String name, List<Column> columns) {
        this.name = name;
        this.columns = columns;
    }

    static OpenAIResource of(String name) {
        for (OpenAIResource resource : values()) {
            if (resource.name.equals(name)) {
                return resource;
            }
        }
        throw new IllegalArgumentException(
                "OpenAI resource must be one of "
                        + String.join(", ", OpenAISourceOptions.RESOURCE_NAMES));
    }

    /**
     * First page request path and query, built from the documented parameter set of THIS resource:
     * files accepts limit/order/purpose, vector_stores accepts limit/order, and batches only
     * documents limit/after (the Batch list has no order parameter, so ascending batch reads are
     * produced by walking the default created_at order, not by an unsent parameter). Every dynamic
     * value is URL-encoded, so a cursor or filter with reserved characters survives as one value;
     * the cursor joins as &after=... on follow-up pages by the reader.
     */
    String firstPageRequest(String purpose, int pageSize, String order) {
        StringBuilder query = new StringBuilder("/").append(name);
        query.append("?limit=").append(pageSize);
        if (this != BATCHES) {
            query.append("&order=").append(enc(order));
        }
        if (this == FILES && purpose != null) {
            query.append("&purpose=").append(enc(purpose));
        }
        return query.toString();
    }

    /** Follow-up page request that continues the walk at the given cursor. */
    String nextPageRequest(String firstPageRequest, String after) {
        return firstPageRequest + "&after=" + enc(after);
    }

    /** Percent-encodes one query value; ASCII identifiers pass unchanged. */
    static String enc(String raw) {
        try {
            return URLEncoder.encode(raw, StandardCharsets.UTF_8.name());
        } catch (UnsupportedEncodingException e) {
            // UTF-8 is guaranteed by the platform; this branch exists only for the checked API.
            throw new IllegalStateException(e);
        }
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
                TableIdentifier.of("openai", TablePath.of("openai", name)),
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

    /** One fixed column: its name, type and how it is read from an OpenAI record node. */
    interface Column extends Serializable {
        String name();

        SqlType type();

        Object extract(JsonNode record);

        /** String field, nullable: a missing or null node stays null. */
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
         * Numeric field exposed as BIGINT, nullable: OpenAI serializes timestamps and byte counts
         * as JSON numbers; a missing or null node (e.g. an unset expires_at) stays null. Numeric
         * strings are accepted as a gateway tolerance, but any value that is not an in-range
         * integer - a non-numeric string, a fractional JSON number, or one beyond long range -
         * fails the page with the column named instead of truncating silently or escaping as a raw
         * NumberFormatException.
         */
        static Column textToNullableLong(String name) {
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
                        if (node.isIntegralNumber() && node.canConvertToLong()) {
                            return node.asLong();
                        }
                        throw new IllegalArgumentException("a non-numeric " + name + " value");
                    }
                    String text = node.asText();
                    if (text.isEmpty()) {
                        return null;
                    }
                    try {
                        return Long.parseLong(text.trim());
                    } catch (NumberFormatException e) {
                        throw new IllegalArgumentException("a non-numeric " + name + " value", e);
                    }
                }
            };
        }

        /**
         * Object-valued fields the API answers as JSON objects or arrays (file_counts, errors,
         * request_counts, usage, metadata): the whole node is re-serialized as JSON text so nested
         * values survive verbatim (Jackson asText() would collapse a container node). A null stays
         * null; a textual value keeps its own text.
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
    }

    static SeaTunnelRow rowOf(OpenAIResource resource, Object[] fields) {
        SeaTunnelRow row = new SeaTunnelRow(fields);
        row.setTableId("openai." + resource.getName());
        return row;
    }
}
