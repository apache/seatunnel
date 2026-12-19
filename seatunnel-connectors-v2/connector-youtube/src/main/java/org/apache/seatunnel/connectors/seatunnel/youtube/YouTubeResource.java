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

package org.apache.seatunnel.connectors.seatunnel.youtube;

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
import java.io.UnsupportedEncodingException;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

/**
 * The fixed contract of one YouTube list: its endpoint path, its query shape and its column layout.
 * There is no schema inference: every resource emits this exact layout, in this exact order.
 */
@Getter
enum YouTubeResource implements Serializable {
    ACTIVITIES(
            "activities",
            "/youtube/v3/activities",
            "id,snippet,contentDetails",
            columns(
                    Column.text("id"),
                    Column.nestedText("published_at", "snippet", "publishedAt"),
                    Column.nestedText("channel_id", "snippet", "channelId"),
                    Column.nestedText("channel_title", "snippet", "channelTitle"),
                    Column.nestedText("type", "snippet", "type"),
                    Column.nestedText("title", "snippet", "title"),
                    Column.nestedText("description", "snippet", "description"),
                    Column.nestedText("upload_video_id", "contentDetails", "upload", "videoId"),
                    Column.nestedText(
                            "playlist_item_playlist_id",
                            "contentDetails",
                            "playlistItem",
                            "playlistId"),
                    Column.nestedText(
                            "playlist_item_playlist_item_id",
                            "contentDetails",
                            "playlistItem",
                            "playlistItemId"),
                    Column.nestedText(
                            "playlist_item_video_id",
                            "contentDetails",
                            "playlistItem",
                            "resourceId",
                            "videoId"),
                    Column.nestedText(
                            "subscription_resource_channel_id",
                            "contentDetails",
                            "subscription",
                            "resourceId",
                            "channelId"))),
    PLAYLIST_ITEMS(
            "playlist_items",
            "/youtube/v3/playlistItems",
            "id,snippet,contentDetails,status",
            columns(
                    Column.text("id"),
                    Column.nestedText("playlist_id", "snippet", "playlistId"),
                    Column.nestedInt("position", "snippet", "position"),
                    Column.nestedText("published_at", "snippet", "publishedAt"),
                    Column.nestedText("video_id", "contentDetails", "videoId"),
                    Column.nestedText("title", "snippet", "title"),
                    Column.nestedText("description", "snippet", "description"),
                    Column.nestedText("channel_id", "snippet", "channelId"),
                    Column.nestedText("channel_title", "snippet", "channelTitle"),
                    Column.nestedText("video_owner_channel_id", "snippet", "videoOwnerChannelId"),
                    Column.nestedText(
                            "video_owner_channel_title", "snippet", "videoOwnerChannelTitle"),
                    Column.nestedText("video_published_at", "contentDetails", "videoPublishedAt"),
                    Column.nestedText("privacy_status", "status", "privacyStatus")));

    private static List<Column> columns(Column... all) {
        return Collections.unmodifiableList(new ArrayList<>(Arrays.asList(all)));
    }

    /** Resource name accepted by the {@code resource} option. */
    private final String name;
    /** Path of the list endpoint under the configured base_url. */
    private final String listPath;
    /** The fixed part parameter this resource is read with. */
    private final String part;
    /** Fixed column layout, in emission order. */
    private final List<Column> columns;

    YouTubeResource(String name, String listPath, String part, List<Column> columns) {
        this.name = name;
        this.listPath = listPath;
        this.part = part;
        this.columns = columns;
    }

    static YouTubeResource of(String name) {
        for (YouTubeResource resource : values()) {
            if (resource.name.equals(name)) {
                return resource;
            }
        }
        throw new IllegalArgumentException(
                "YouTube resource must be one of "
                        + String.join(", ", YouTubeSourceOptions.RESOURCE_NAMES));
    }

    /** Whether this resource takes the inclusive server-side time window. */
    boolean supportsWindow() {
        return this == ACTIVITIES;
    }

    /**
     * A page request for this resource: the filter parameters stay on every page of the listing,
     * and a non-null pageToken - only ever echoed back from a nextPageToken this run received -
     * steps to the next page. The activities window maps 1:1 to the documented
     * publishedAfter/publishedBefore parameters; playlist_items has no server-side time filter and
     * enumerates the playlist as-is. Every caller-supplied or server-issued value is encoded before
     * it joins the query, so an opaque token carrying delimiters survives the round trip.
     */
    String pageRequest(
            String channelId,
            String playlistId,
            String startIso,
            String endIso,
            int pageSize,
            String pageToken) {
        StringBuilder query = new StringBuilder(listPath);
        query.append("?part=").append(part);
        if (this == ACTIVITIES) {
            query.append("&channelId=").append(enc(channelId));
            if (startIso != null) {
                query.append("&publishedAfter=").append(enc(startIso));
            }
            if (endIso != null) {
                query.append("&publishedBefore=").append(enc(endIso));
            }
        } else {
            query.append("&playlistId=").append(enc(playlistId));
        }
        query.append("&maxResults=").append(pageSize);
        if (pageToken != null) {
            query.append("&pageToken=").append(enc(pageToken));
        }
        return query.toString();
    }

    /** Percent-encodes one query value on the caller's behalf; ASCII identifiers pass unchanged. */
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
                                    : BasicType.INT_TYPE,
                            (Long) null,
                            true,
                            null,
                            column.name()));
        }
        return CatalogTable.of(
                TableIdentifier.of("youtube", TablePath.of("youtube", name)),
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

    /** One fixed column: its name, type and how it is read from a record node. */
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
         * A string column located by a chain of field names from the record root, e.g.
         * snippet.channelId. A missing or null link anywhere on the chain yields null: the
         * contentDetails polymorphism (upload / playlistItem / subscription) only fills the branch
         * matching snippet.type.
         */
        static Column nestedText(String name, String... path) {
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
                    JsonNode node = record;
                    for (String field : path) {
                        if (node == null || node.isNull()) {
                            return null;
                        }
                        node = node.get(field);
                    }
                    return node == null || node.isNull() ? null : node.asText();
                }
            };
        }

        /** An int column located by a field chain; the API documents snippet.position as uint32. */
        static Column nestedInt(String name, String... path) {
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
                    JsonNode node = record;
                    for (String field : path) {
                        if (node == null || node.isNull()) {
                            return null;
                        }
                        node = node.get(field);
                    }
                    if (node == null || node.isNull()) {
                        return null;
                    }
                    if (node.isNumber()) {
                        return node.asInt();
                    }
                    String text = node.asText().trim();
                    return text.isEmpty() ? null : Integer.parseInt(text);
                }
            };
        }
    }
}
