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

package org.apache.seatunnel.connectors.seatunnel.closecom;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.connectors.seatunnel.closecom.CloseComResource.Paging;
import org.apache.seatunnel.connectors.seatunnel.closecom.CloseComResource.Window;

import java.io.Serializable;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;

import static org.apache.seatunnel.connectors.seatunnel.closecom.CloseComSourceOptions.API_KEY;
import static org.apache.seatunnel.connectors.seatunnel.closecom.CloseComSourceOptions.CONNECT_TIMEOUT_MS;
import static org.apache.seatunnel.connectors.seatunnel.closecom.CloseComSourceOptions.END_DATE;
import static org.apache.seatunnel.connectors.seatunnel.closecom.CloseComSourceOptions.INCREMENTAL_START;
import static org.apache.seatunnel.connectors.seatunnel.closecom.CloseComSourceOptions.LOOKBACK_SECONDS;
import static org.apache.seatunnel.connectors.seatunnel.closecom.CloseComSourceOptions.MAX_ATTEMPTS;
import static org.apache.seatunnel.connectors.seatunnel.closecom.CloseComSourceOptions.MAX_PAGES;
import static org.apache.seatunnel.connectors.seatunnel.closecom.CloseComSourceOptions.MAX_RESPONSE_BYTES;
import static org.apache.seatunnel.connectors.seatunnel.closecom.CloseComSourceOptions.PAGE_SIZE;
import static org.apache.seatunnel.connectors.seatunnel.closecom.CloseComSourceOptions.READ_TIMEOUT_MS;
import static org.apache.seatunnel.connectors.seatunnel.closecom.CloseComSourceOptions.REQUEST_DEADLINE_MS;
import static org.apache.seatunnel.connectors.seatunnel.closecom.CloseComSourceOptions.RESOURCE;
import static org.apache.seatunnel.connectors.seatunnel.closecom.CloseComSourceOptions.START_DATE;
import static org.apache.seatunnel.connectors.seatunnel.closecom.CloseComSourceOptions.TLS_TRUST_CERTIFICATE;

/**
 * Holds validated credentials and the immutable selection for a Close.com batch.
 *
 * <p>The checkpoint scope changes when credentials or result-affecting read options change.
 */
final class CloseComConfig implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final Instant MIN = Instant.parse("0001-01-01T00:00:00Z");
    private static final Instant MAX = Instant.parse("9999-12-31T23:59:59.999999999Z");
    final String host = "api.close.com";
    final String key;
    final CloseComResource resource;
    final Instant lower;
    final Instant end;
    final String scope;
    final int pageSize;
    final int maxPages;
    final int connectTimeout;
    final int readTimeout;
    final int deadlineMs;
    final int maxAttempts;
    final int maxBytes;
    final String trustCertificate;

    CloseComConfig(ReadonlyConfig options) {
        key = options.get(API_KEY);
        if (key == null
                || key.isEmpty()
                || key.length() > 4096
                || !key.chars().allMatch(ch -> ch >= 33 && ch <= 126 && ch != ':')) {
            throw invalid("api_key must be a visible ASCII HTTP Basic username without a colon");
        }
        resource = CloseComResource.of(options.get(RESOURCE));
        Instant start = time(options, START_DATE);
        Instant prior = time(options, INCREMENTAL_START);
        end = time(options, END_DATE);
        int lookback = number(options, LOOKBACK_SECONDS, 0, 86400);
        if (resource.window == Window.NONE && (start != null || prior != null || end != null)) {
            throw invalid("date bounds are only supported for time-enabled resources");
        }
        if (start == null && (prior != null || end != null)) {
            throw invalid("end_date and incremental_start require start_date");
        }
        Instant candidate = prior == null ? null : prior.minusSeconds(lookback);
        lower = start != null && candidate != null && candidate.isAfter(start) ? candidate : start;
        if (end != null && end.isBefore(lower)) {
            throw invalid("end_date precedes the effective lower bound");
        }
        int maximum = resource.paging == Paging.ONCE ? 5000 : resource.maxLimit;
        int requested = options.getOptional(PAGE_SIZE).orElse(resource.defaultLimit);
        if (options.getOptional(PAGE_SIZE).isPresent() && (requested < 1 || requested > maximum)) {
            throw invalid("page_size exceeds the range for the selected resource");
        }
        pageSize = resource.paging == Paging.ONCE ? 0 : requested;
        maxPages = number(options, MAX_PAGES, 1, 100000);
        connectTimeout = number(options, CONNECT_TIMEOUT_MS, 1, 120000);
        readTimeout = number(options, READ_TIMEOUT_MS, 1, 300000);
        deadlineMs = number(options, REQUEST_DEADLINE_MS, 1, 300000);
        maxAttempts = number(options, MAX_ATTEMPTS, 1, 10);
        maxBytes = number(options, MAX_RESPONSE_BYTES, 1024, 32 * 1024 * 1024);
        trustCertificate =
                options.getOptional(TLS_TRUST_CERTIFICATE)
                        .map(CloseComConfig::certificate)
                        .orElse(null);
        scope =
                CloseComJson.fingerprint(
                        List.of(
                                host,
                                resource.id,
                                key,
                                lower == null ? "" : lower.toString(),
                                end == null ? "" : end.toString(),
                                Integer.toString(pageSize),
                                Integer.toString(maxPages)));
    }

    /**
     * Parses an API timestamp, including legacy timezone-free UTC representations.
     *
     * <p>Only provider responses accept the historical UTC form without an offset.
     */
    static Instant timestamp(String value) {
        String iso =
                value.length() > 10 && value.charAt(10) == ' '
                        ? value.substring(0, 10) + 'T' + value.substring(11)
                        : value;
        try {
            return OffsetDateTime.parse(iso).toInstant();
        } catch (DateTimeException ignored) {
            return LocalDateTime.parse(iso).toInstant(ZoneOffset.UTC);
        }
    }

    private static Instant time(ReadonlyConfig options, Option<String> option) {
        String value = options.getOptional(option).orElse(null);
        if (value == null) {
            return null;
        }
        try {
            Instant result =
                    value.length() == 10
                            ? LocalDate.parse(value).atStartOfDay().toInstant(ZoneOffset.UTC)
                            : OffsetDateTime.parse(value).toInstant();
            if (!result.isBefore(MIN) && !result.isAfter(MAX)) {
                return result;
            }
        } catch (DateTimeException ignored) {
            // Only the option name is safe to surface because values can be templated.
        }
        throw invalid(option.key() + " must be an ISO date or ISO timestamp with a UTC offset");
    }

    private static String certificate(String value) {
        try {
            if (Path.of(value).isAbsolute()) {
                return value;
            }
        } catch (InvalidPathException ignored) {
            // A configured filesystem path can contain sensitive names.
        }
        throw invalid("tls_trust_certificate must be an absolute path");
    }

    private static int number(ReadonlyConfig options, Option<Integer> option, int min, int max) {
        int value = options.get(option);
        if (value < min || value > max) {
            throw invalid(option.key() + " is outside the permitted range");
        }
        return value;
    }

    private static IllegalArgumentException invalid(String reason) {
        return new IllegalArgumentException("Close.com source: " + reason);
    }
}
