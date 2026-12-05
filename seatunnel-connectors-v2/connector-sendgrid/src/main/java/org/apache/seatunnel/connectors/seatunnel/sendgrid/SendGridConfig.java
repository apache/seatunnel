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

import static org.apache.seatunnel.connectors.seatunnel.sendgrid.SendGridSourceOptions.ALLOW_INSECURE_URL;
import static org.apache.seatunnel.connectors.seatunnel.sendgrid.SendGridSourceOptions.API_KEY;
import static org.apache.seatunnel.connectors.seatunnel.sendgrid.SendGridSourceOptions.BASE_URL;
import static org.apache.seatunnel.connectors.seatunnel.sendgrid.SendGridSourceOptions.END_DATE;
import static org.apache.seatunnel.connectors.seatunnel.sendgrid.SendGridSourceOptions.MAX_RECORDS;
import static org.apache.seatunnel.connectors.seatunnel.sendgrid.SendGridSourceOptions.PAGE_SIZE;
import static org.apache.seatunnel.connectors.seatunnel.sendgrid.SendGridSourceOptions.RESOURCE;
import static org.apache.seatunnel.connectors.seatunnel.sendgrid.SendGridSourceOptions.RETRIES;
import static org.apache.seatunnel.connectors.seatunnel.sendgrid.SendGridSourceOptions.START_DATE;
import static org.apache.seatunnel.connectors.seatunnel.sendgrid.SendGridSourceOptions.TIMEOUT;

/** Validated, immutable view of the SendGrid source options. */
@Getter
final class SendGridConfig implements Serializable {
    private static final long serialVersionUID = 1L;

    /** The documented maximum limit for the suppression list endpoints. */
    static final int MAX_PAGE_SIZE = 500;

    private final String apiKey;
    private final SendGridResource resource;
    private final Instant start;
    /** Null end_date means "the reader's initialization time", computed once per run. */
    private final Instant configuredEnd;

    private final int pageSize;
    private final int maxRecords;
    private final int timeout;
    private final int retries;
    private final String baseUrl;
    private final CatalogTable table;

    SendGridConfig(ReadonlyConfig config) {
        apiKey = config.get(API_KEY);
        require(apiKey != null && !apiKey.isEmpty(), "api_key must not be empty");
        resource = SendGridResource.of(config.get(RESOURCE));
        start = instant(config.get(START_DATE), "start_date");
        configuredEnd = instant(config.getOptional(END_DATE).orElse(null), "end_date");
        require(
                configuredEnd == null || !start.isAfter(configuredEnd),
                "start_date must not follow end_date");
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
     * The Bearer credential is sent to this URL, so the endpoint must be a strict HTTPS origin: the
     * scheme is forced, and credentials, a path, a query and a fragment are rejected. A plaintext
     * endpoint is only reachable through the explicit test-scoped {@code allow_insecure_url}
     * switch, which defaults to false so production configs cannot ship the key over an unencrypted
     * connection.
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
        return new IllegalArgumentException("SendGrid " + message);
    }
}
