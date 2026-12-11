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

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.table.catalog.CatalogTable;

import lombok.Getter;

import java.io.Serializable;
import java.net.URI;
import java.time.Instant;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeParseException;

import static org.apache.seatunnel.connectors.seatunnel.youtube.YouTubeSourceOptions.ALLOW_INSECURE_URL;
import static org.apache.seatunnel.connectors.seatunnel.youtube.YouTubeSourceOptions.API_KEY;
import static org.apache.seatunnel.connectors.seatunnel.youtube.YouTubeSourceOptions.BASE_URL;
import static org.apache.seatunnel.connectors.seatunnel.youtube.YouTubeSourceOptions.CHANNEL_ID;
import static org.apache.seatunnel.connectors.seatunnel.youtube.YouTubeSourceOptions.END_DATE;
import static org.apache.seatunnel.connectors.seatunnel.youtube.YouTubeSourceOptions.MAX_RECORDS;
import static org.apache.seatunnel.connectors.seatunnel.youtube.YouTubeSourceOptions.PAGE_SIZE;
import static org.apache.seatunnel.connectors.seatunnel.youtube.YouTubeSourceOptions.PLAYLIST_ID;
import static org.apache.seatunnel.connectors.seatunnel.youtube.YouTubeSourceOptions.RESOURCE;
import static org.apache.seatunnel.connectors.seatunnel.youtube.YouTubeSourceOptions.RETRIES;
import static org.apache.seatunnel.connectors.seatunnel.youtube.YouTubeSourceOptions.START_DATE;
import static org.apache.seatunnel.connectors.seatunnel.youtube.YouTubeSourceOptions.TIMEOUT;

/**
 * Validated, immutable view of the YouTube source options. Cross-resource rules live here: the two
 * resources take different filter options, and an option the chosen resource cannot honor is
 * rejected instead of silently ignored.
 */
@Getter
final class YouTubeConfig implements Serializable {
    private static final long serialVersionUID = 1L;

    /** The documented maximum maxResults for both list endpoints. */
    static final int MAX_PAGE_SIZE = 50;

    private final String apiKey;
    private final YouTubeResource resource;
    private final String channelId;
    private final String playlistId;
    private final Instant start;
    /** Null end_date means "the reader's initialization time", computed once per run. */
    private final Instant configuredEnd;

    private final int pageSize;
    private final int maxRecords;
    private final int timeout;
    private final int retries;
    private final String baseUrl;
    private final CatalogTable table;

    YouTubeConfig(ReadonlyConfig config) {
        apiKey = config.get(API_KEY);
        require(apiKey != null && !apiKey.isEmpty(), "api_key must not be empty");
        resource = YouTubeResource.of(config.get(RESOURCE));
        channelId = config.getOptional(CHANNEL_ID).orElse(null);
        playlistId = config.getOptional(PLAYLIST_ID).orElse(null);
        if (resource.supportsWindow()) {
            require(
                    channelId != null && !channelId.isEmpty(),
                    "channel_id is required for resource = activities");
            require(playlistId == null, "playlist_id is rejected for resource = activities");
            start = instant(config.get(START_DATE), "start_date");
            configuredEnd = instant(config.getOptional(END_DATE).orElse(null), "end_date");
            require(
                    configuredEnd == null || !start.isAfter(configuredEnd),
                    "start_date must not follow end_date");
        } else {
            require(
                    playlistId != null && !playlistId.isEmpty(),
                    "playlist_id is required for resource = playlist_items");
            require(channelId == null, "channel_id is rejected for resource = playlist_items");
            require(
                    config.getOptional(START_DATE).orElse(null) == null,
                    "start_date is rejected for resource = playlist_items: the playlistItems endpoint has no server-side time filter");
            require(
                    config.getOptional(END_DATE).orElse(null) == null,
                    "end_date is rejected for resource = playlist_items: the playlistItems endpoint has no server-side time filter");
            start = null;
            configuredEnd = null;
        }
        pageSize = clamp(config.get(PAGE_SIZE), 1, MAX_PAGE_SIZE);
        maxRecords =
                config.getOptional(MAX_RECORDS).isPresent()
                        ? range(config.get(MAX_RECORDS), 1, Integer.MAX_VALUE, "max_records")
                        : Integer.MAX_VALUE;
        timeout = range(config.get(TIMEOUT), 100, 120000, "request_timeout_ms");
        retries = range(config.get(RETRIES), 0, 10, "retry_attempts");
        baseUrl =
                baseOrigin(
                        config.get(BASE_URL), Boolean.TRUE.equals(config.get(ALLOW_INSECURE_URL)));
        table = resource.fixedCatalogTable();
    }

    /**
     * ISO 8601 in UTC: a bare date (read as midnight UTC) or a date-time with an explicit offset. A
     * date-time without an offset is ambiguous and rejected instead of silently guessing the local
     * zone.
     */
    static Instant instant(String value, String option) {
        require(value != null || "end_date".equals(option), option + " is required");
        if (value == null) {
            return null;
        }
        if (value.matches("[0-9]{4}-[0-9]{2}-[0-9]{2}")) {
            try {
                return LocalDate.parse(value).atStartOfDay(ZoneOffset.UTC).toInstant();
            } catch (DateTimeParseException e) {
                throw illegal(option + " must be a real calendar date: " + value);
            }
        }
        try {
            return OffsetDateTime.parse(value).toInstant();
        } catch (DateTimeParseException e) {
            throw illegal(
                    option
                            + " must be ISO 8601 with an explicit offset (yyyy-MM-dd or yyyy-MM-ddTHH:mm:ssZ), got: "
                            + value);
        }
    }

    /**
     * The API key is sent to this URL, so the endpoint must be a strict HTTPS origin: the scheme is
     * forced, and credentials, a path, a query and a fragment are rejected. A plaintext endpoint is
     * only reachable through the explicit test-scoped {@code allow_insecure_url} switch, which
     * defaults to false.
     */
    private static String baseOrigin(String value, boolean insecureAllowed) {
        require(value != null && !value.isEmpty(), "base_url must not be empty");
        URI uri;
        try {
            uri = URI.create(value);
        } catch (IllegalArgumentException e) {
            throw illegal("base_url must be a valid URI");
        }
        require(
                uri.getScheme() != null && uri.getHost() != null,
                "base_url must be an absolute origin");
        if (!"https".equals(uri.getScheme()) && !insecureAllowed) {
            throw illegal(
                    "base_url must be an https endpoint so the api_key is never sent in"
                            + " plaintext; use the allow_insecure_url switch only for tests");
        }
        require(uri.getUserInfo() == null, "base_url must not contain credentials");
        require(
                uri.getPath() == null || uri.getPath().isEmpty() || "/".equals(uri.getPath()),
                "base_url must be an origin without a path");
        require(
                uri.getQuery() == null && uri.getFragment() == null,
                "base_url must not contain a query or fragment");
        return value.endsWith("/") ? value.substring(0, value.length() - 1) : value;
    }

    private static int clamp(int value, int min, int max) {
        return Math.max(min, Math.min(max, value));
    }

    private static int range(int value, int min, int max, String option) {
        require(value >= min && value <= max, option + " is outside its supported bounds");
        return value;
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw illegal(message);
        }
    }

    private static IllegalArgumentException illegal(String message) {
        return new IllegalArgumentException("YouTube " + message);
    }
}
