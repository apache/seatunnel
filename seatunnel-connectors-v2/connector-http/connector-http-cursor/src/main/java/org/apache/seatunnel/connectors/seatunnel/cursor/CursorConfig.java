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

package org.apache.seatunnel.connectors.seatunnel.cursor;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;

import java.io.Serializable;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.format.DateTimeParseException;
import java.util.List;
import java.util.regex.Pattern;

import static org.apache.seatunnel.connectors.seatunnel.cursor.CursorSourceOptions.CONNECT_TIMEOUT_MS;
import static org.apache.seatunnel.connectors.seatunnel.cursor.CursorSourceOptions.END_DATE;
import static org.apache.seatunnel.connectors.seatunnel.cursor.CursorSourceOptions.MAX_ATTEMPTS;
import static org.apache.seatunnel.connectors.seatunnel.cursor.CursorSourceOptions.MAX_PAGES;
import static org.apache.seatunnel.connectors.seatunnel.cursor.CursorSourceOptions.MAX_RESPONSE_BYTES;
import static org.apache.seatunnel.connectors.seatunnel.cursor.CursorSourceOptions.PAGE_SIZE;
import static org.apache.seatunnel.connectors.seatunnel.cursor.CursorSourceOptions.PREVIOUS_WATERMARK_MS;
import static org.apache.seatunnel.connectors.seatunnel.cursor.CursorSourceOptions.READ_TIMEOUT_MS;
import static org.apache.seatunnel.connectors.seatunnel.cursor.CursorSourceOptions.REQUEST_DEADLINE_MS;
import static org.apache.seatunnel.connectors.seatunnel.cursor.CursorSourceOptions.RESOURCE;
import static org.apache.seatunnel.connectors.seatunnel.cursor.CursorSourceOptions.START_DATE;
import static org.apache.seatunnel.connectors.seatunnel.cursor.CursorSourceOptions.TLS_TRUST_CERTIFICATE;
import static org.apache.seatunnel.connectors.seatunnel.cursor.CursorSourceOptions.TOKEN;

/**
 * Validates authentication, selected resource and a bounded UTC read window.
 *
 * <p>The original lookback interval applies when the caller supplies a previous watermark.
 */
final class CursorConfig implements Serializable {
    private static final long serialVersionUID = 1L;
    static final long DAY_MS = 86_400_000L;
    static final long WINDOW_MS = 30 * DAY_MS;
    static final long MAX_TIME_MS = 253_402_300_799_999L;
    private static final Pattern UTC_DATE = Pattern.compile("[0-9]{4}-[0-9]{2}-[0-9]{2}");

    final String host = "api.cursor.com";
    final String token;
    final Resource resource;
    final long first;
    final long endLimit;
    final int pageSize;
    final int maxPages;
    final int connectTimeout;
    final int readTimeout;
    final int deadlineMs;
    final int maxAttempts;
    final int maxBytes;
    final String trustCertificate;
    final String scope;

    CursorConfig(ReadonlyConfig options) {
        token = options.get(TOKEN);
        if (token == null
                || token.isEmpty()
                || token.length() > 4096
                || token.indexOf(':') >= 0
                || !token.chars().allMatch(ch -> ch >= 33 && ch <= 126)) {
            throw invalid("token must be a nonblank visible ASCII API key without a colon");
        }
        resource = Resource.of(options.get(RESOURCE));
        if (resource.dated()) {
            long start = utc(options.getOptional(START_DATE).orElse(null), START_DATE.key());
            endLimit =
                    options.getOptional(END_DATE)
                            .map(value -> utc(value, END_DATE.key()) + DAY_MS - 1)
                            .orElse(MAX_TIME_MS);
            if (endLimit < start) {
                throw invalid("end_date cannot precede start_date");
            }
            long previous = options.getOptional(PREVIOUS_WATERMARK_MS).orElse(start);
            if (previous < 0 || previous > MAX_TIME_MS) {
                throw invalid("previous_watermark_ms is outside the supported UTC range");
            }
            if (resource == Resource.DAILY_USAGE) {
                previous -= previous % DAY_MS;
            }
            first = Math.max(start, previous - resource.lookback * DAY_MS);
        } else {
            first = 0;
            endLimit = 0;
        }
        pageSize = number(options, PAGE_SIZE, 1, 1000);
        maxPages = number(options, MAX_PAGES, 1, 100000);
        connectTimeout = number(options, CONNECT_TIMEOUT_MS, 1, 120000);
        readTimeout = number(options, READ_TIMEOUT_MS, 1, 300000);
        deadlineMs = number(options, REQUEST_DEADLINE_MS, 1, 300000);
        maxAttempts = number(options, MAX_ATTEMPTS, 1, 10);
        maxBytes = number(options, MAX_RESPONSE_BYTES, 1024, 32 * 1024 * 1024);
        trustCertificate =
                options.getOptional(TLS_TRUST_CERTIFICATE)
                        .map(CursorConfig::certificate)
                        .orElse(null);
        scope =
                CursorJson.fingerprint(
                        List.of(
                                host,
                                token,
                                resource.id,
                                Long.toString(first),
                                Long.toString(endLimit),
                                Integer.toString(pageSize),
                                Integer.toString(maxPages)));
    }

    long initialEnd(Instant now) {
        return resource.dated() ? Math.min(endLimit, Math.max(0, now.toEpochMilli())) : 0;
    }

    long windowEnd(long start, long end) {
        return resource.dated() ? Math.min(end, start + WINDOW_MS - 1) : 0;
    }

    int maxRows() {
        if (resource == Resource.MEMBERS) {
            return 100000;
        }
        return resource == Resource.DAILY_USAGE ? 30 * pageSize : pageSize;
    }

    private static long utc(String value, String key) {
        if (value != null && UTC_DATE.matcher(value).matches()) {
            try {
                long start =
                        LocalDate.parse(value)
                                .atStartOfDay()
                                .toInstant(ZoneOffset.UTC)
                                .toEpochMilli();
                if (start >= 0) {
                    return start;
                }
            } catch (DateTimeParseException ignored) {
                // Report the option key without its value.
            }
        }
        throw invalid(key + " must be a UTC date in YYYY-MM-DD from 1970 through 9999");
    }

    private static String certificate(String value) {
        try {
            if (Path.of(value).isAbsolute()) {
                return value;
            }
        } catch (InvalidPathException ignored) {
            // Do not expose a worker filesystem path.
        }
        throw invalid("tls_trust_certificate must be an absolute path");
    }

    private static int number(ReadonlyConfig options, Option<Integer> option, int min, int max) {
        Integer value = options.get(option);
        if (value == null || value < min || value > max) {
            throw invalid(option.key() + " is outside the permitted range");
        }
        return value;
    }

    static IllegalArgumentException invalid(String reason) {
        return new IllegalArgumentException("Cursor source: " + reason);
    }

    /**
     * Binds a selectable read to its native path and response collection.
     *
     * <p>The two dated resources have different original incremental lookbacks.
     */
    enum Resource {
        MEMBERS("members", "/teams/members", "teamMembers", 0),
        DAILY_USAGE("daily_usage", "/teams/daily-usage-data", "data", 2),
        SPEND("spend", "/teams/spend", "teamMemberSpend", 0),
        USAGE_EVENTS("usage_events", "/teams/filtered-usage-events", "usageEvents", 1);

        final String id;
        final String path;
        final String collection;
        final int lookback;

        Resource(String id, String path, String collection, int lookback) {
            this.id = id;
            this.path = path;
            this.collection = collection;
            this.lookback = lookback;
        }

        boolean dated() {
            return lookback != 0;
        }

        static Resource of(String value) {
            for (Resource resource : values()) {
                if (resource.id.equals(value)) {
                    return resource;
                }
            }
            throw invalid("resource must be members, daily_usage, spend or usage_events");
        }
    }
}
