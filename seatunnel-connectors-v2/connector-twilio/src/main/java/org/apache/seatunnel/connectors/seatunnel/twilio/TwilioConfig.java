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

import static org.apache.seatunnel.connectors.seatunnel.twilio.TwilioSourceOptions.ACCOUNT_SID;
import static org.apache.seatunnel.connectors.seatunnel.twilio.TwilioSourceOptions.ALLOW_INSECURE_URL;
import static org.apache.seatunnel.connectors.seatunnel.twilio.TwilioSourceOptions.AUTH_TOKEN;
import static org.apache.seatunnel.connectors.seatunnel.twilio.TwilioSourceOptions.BASE_URL;
import static org.apache.seatunnel.connectors.seatunnel.twilio.TwilioSourceOptions.END_DATE;
import static org.apache.seatunnel.connectors.seatunnel.twilio.TwilioSourceOptions.MAX_RECORDS;
import static org.apache.seatunnel.connectors.seatunnel.twilio.TwilioSourceOptions.PAGE_SIZE;
import static org.apache.seatunnel.connectors.seatunnel.twilio.TwilioSourceOptions.RESOURCE;
import static org.apache.seatunnel.connectors.seatunnel.twilio.TwilioSourceOptions.RETRIES;
import static org.apache.seatunnel.connectors.seatunnel.twilio.TwilioSourceOptions.START_DATE;
import static org.apache.seatunnel.connectors.seatunnel.twilio.TwilioSourceOptions.TIMEOUT;

/** Validated, immutable view of the Twilio source options. */
@Getter
final class TwilioConfig implements Serializable {
    private static final long serialVersionUID = 1L;

    private final String accountSid;
    private final String authToken;
    private final TwilioResource resource;
    private final Instant start;
    /** Null end_date means "the reader's initialization time", computed once per run. */
    private final Instant configuredEnd;

    private final int pageSize;
    private final int maxRecords;
    private final int timeout;
    private final int retries;
    private final String baseUrl;
    private final CatalogTable table;

    TwilioConfig(ReadonlyConfig config) {
        accountSid = config.get(ACCOUNT_SID);
        require(
                accountSid != null && accountSid.matches("^AC[0-9a-fA-F]{32}$"),
                "account_sid must be 34 characters starting with AC followed by 32 hex digits");
        authToken = config.get(AUTH_TOKEN);
        require(authToken != null && !authToken.isEmpty(), "auth_token must not be empty");
        resource = TwilioResource.of(config.get(RESOURCE));
        start = instant(config.get(START_DATE), "start_date");
        configuredEnd = instant(config.getOptional(END_DATE).orElse(null), "end_date");
        require(
                configuredEnd == null || !start.isAfter(configuredEnd),
                "start_date must not follow end_date");
        pageSize = range(config.get(PAGE_SIZE), 1, 1000, "page_size");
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
     * The Basic credentials are sent to this URL, so the endpoint must be a strict HTTPS origin:
     * the scheme is forced, and credentials, a path, a query and a fragment are rejected. A
     * plaintext endpoint is only reachable through the explicit test-scoped {@code
     * allow_insecure_url} switch, which defaults to false.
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
                    "base_url must be an https endpoint so the account credentials are never"
                            + " sent in plaintext; use the allow_insecure_url switch only for"
                            + " tests");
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
        return new IllegalArgumentException("Twilio " + message);
    }
}
