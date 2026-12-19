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
package org.apache.seatunnel.connectors.seatunnel.datascope;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;

import okhttp3.HttpUrl;

import java.io.Serializable;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.ResolverStyle;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Objects;

import static org.apache.seatunnel.connectors.seatunnel.datascope.DataScopeSourceOptions.ATTEMPTS;
import static org.apache.seatunnel.connectors.seatunnel.datascope.DataScopeSourceOptions.BYTES;
import static org.apache.seatunnel.connectors.seatunnel.datascope.DataScopeSourceOptions.DEFAULT_ORIGIN;
import static org.apache.seatunnel.connectors.seatunnel.datascope.DataScopeSourceOptions.END;
import static org.apache.seatunnel.connectors.seatunnel.datascope.DataScopeSourceOptions.ENDPOINT;
import static org.apache.seatunnel.connectors.seatunnel.datascope.DataScopeSourceOptions.INTERVAL;
import static org.apache.seatunnel.connectors.seatunnel.datascope.DataScopeSourceOptions.METADATA_TYPE;
import static org.apache.seatunnel.connectors.seatunnel.datascope.DataScopeSourceOptions.PAGE_SIZE;
import static org.apache.seatunnel.connectors.seatunnel.datascope.DataScopeSourceOptions.REQUESTS;
import static org.apache.seatunnel.connectors.seatunnel.datascope.DataScopeSourceOptions.RESOURCES;
import static org.apache.seatunnel.connectors.seatunnel.datascope.DataScopeSourceOptions.START;
import static org.apache.seatunnel.connectors.seatunnel.datascope.DataScopeSourceOptions.TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.datascope.DataScopeSourceOptions.TIMEZONE;
import static org.apache.seatunnel.connectors.seatunnel.datascope.DataScopeSourceOptions.TOKEN;
import static org.apache.seatunnel.connectors.seatunnel.datascope.DataScopeSourceOptions.TRUST;
import static org.apache.seatunnel.connectors.seatunnel.datascope.DataScopeSourceOptions.WINDOW;

/**
 * Binds DataScope account, date traversal and network options to a source configuration.
 *
 * <p>Checkpoint scope hashes the credential and settings that change either traversal or output.
 */
final class DataScopeConfig implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final DateTimeFormatter LEGACY_TIME =
            DateTimeFormatter.ofPattern("dd/MM/uuuu HH:mm", Locale.ROOT)
                    .withResolverStyle(ResolverStyle.STRICT);

    final String token;
    final List<DataScopeResource> resources;
    final LocalDate start;
    final Instant startInstant;
    final LocalDate end;
    final ZoneId zone;
    final int windowDays;
    final String metadataType;
    final int pageSize;
    final int maxRequests;
    final int attempts;
    final int interval;
    final int timeout;
    final int maxBytes;
    final String origin;
    final String trustCertificate;
    final String scope;

    DataScopeConfig(ReadonlyConfig input) {
        token = input.get(TOKEN);
        if (token == null
                || token.isEmpty()
                || token.length() > 4096
                || token.chars().anyMatch(c -> c < 33 || c > 126)) {
            throw invalid(TOKEN.key(), "expected a nonempty credential without whitespace");
        }
        resources = resources(input.get(RESOURCES));
        zone = timezone(input.get(TIMEZONE));
        startInstant = startTime(input.get(START), zone);
        start = startInstant == null ? null : startInstant.atZone(zone).toLocalDate();
        end = date(input.get(END), END);
        if (start == null && resources.stream().anyMatch(resource -> resource.dated)) {
            throw invalid(START.key(), "required for answers or notifications");
        }
        if (startInstant != null && end != null && !midnight(end).isAfter(startInstant)) {
            throw invalid(END.key(), "must be after start_date");
        }
        windowDays = range(input, WINDOW, 1, 30);
        metadataType = input.get(METADATA_TYPE);
        if (metadataType != null
                && (metadataType.isBlank()
                        || metadataType.length() > 256
                        || metadataType.chars().anyMatch(Character::isISOControl))) {
            throw invalid(
                    METADATA_TYPE.key(), "expected a nonempty list code of at most 256 characters");
        }
        pageSize = range(input, PAGE_SIZE, 1, 200);
        maxRequests = range(input, REQUESTS, 1, 100000);
        attempts = range(input, ATTEMPTS, 1, 6);
        interval = range(input, INTERVAL, 0, 240000);
        timeout = range(input, TIMEOUT, 100, 300000);
        if (timeout <= interval) {
            throw invalid(TIMEOUT.key(), "must exceed min_request_interval_ms");
        }
        maxBytes = range(input, BYTES, 1024, 32 * 1024 * 1024);
        origin = origin(input.get(ENDPOINT));
        trustCertificate = input.get(TRUST);
        if (trustCertificate != null
                && (trustCertificate.isBlank() || trustCertificate.length() > 4096)) {
            throw invalid(TRUST.key(), "expected a worker-local PEM file path");
        }
        if (origin.equals(DEFAULT_ORIGIN + "/") != (trustCertificate == null)) {
            throw invalid(
                    TRUST.key(), "required exactly when endpoint is not the default HTTPS origin");
        }
        scope =
                digest(
                        String.join(
                                "\n",
                                "datascope-v1",
                                digest(token),
                                origin,
                                resources.toString(),
                                Objects.toString(startInstant, ""),
                                Objects.toString(end, ""),
                                zone.getId(),
                                Integer.toString(windowDays),
                                Objects.toString(metadataType, ""),
                                Integer.toString(pageSize),
                                Integer.toString(maxRequests),
                                Integer.toString(maxBytes),
                                Objects.toString(trustCertificate, "")));
    }

    Instant scanEnd() {
        Instant boundary = end == null ? Instant.now() : midnight(end);
        if (startInstant != null && !startInstant.isBefore(boundary)) {
            throw invalid(START.key(), "start_date must precede the scan end in account_timezone");
        }
        return boundary;
    }

    Instant midnight(LocalDate day) {
        return day.atStartOfDay(zone).toInstant();
    }

    static String digest(String value) {
        try {
            byte[] sha =
                    MessageDigest.getInstance("SHA-256")
                            .digest(value.getBytes(StandardCharsets.UTF_8));
            StringBuilder hex = new StringBuilder(64);
            for (byte part : sha) {
                hex.append(Character.forDigit((part >>> 4) & 15, 16));
                hex.append(Character.forDigit(part & 15, 16));
            }
            return hex.toString();
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException("SHA-256 unavailable");
        }
    }

    static IllegalArgumentException invalid(String option, String reason) {
        return new IllegalArgumentException("DataScope " + option + ": " + reason);
    }

    private static List<DataScopeResource> resources(List<String> names) {
        List<DataScopeResource> selected = new ArrayList<>();
        if (names == null || names.isEmpty() || names.size() > DataScopeResource.values().length) {
            throw invalid(
                    RESOURCES.key(), "expected a nonempty subset of the four DataScope resources");
        }
        for (String name : names) {
            DataScopeResource resource = DataScopeResource.of(name);
            if (selected.contains(resource)) {
                throw invalid(RESOURCES.key(), "duplicate resource");
            }
            selected.add(resource);
        }
        return List.copyOf(selected);
    }

    private static int range(ReadonlyConfig input, Option<Integer> option, int min, int max) {
        int value = input.get(option);
        if (value < min || value > max) {
            throw invalid(option.key(), "expected a value between " + min + " and " + max);
        }
        return value;
    }

    static Instant wallTime(String text, ZoneId zone) {
        LocalDateTime time = LocalDateTime.parse(text, LEGACY_TIME);
        List<ZoneOffset> offsets = zone.getRules().getValidOffsets(time);
        return offsets.size() == 1 ? time.toInstant(offsets.get(0)) : null;
    }

    private static Instant startTime(String text, ZoneId zone) {
        if (text == null) {
            return null;
        }
        if (text.length() == 10) {
            return date(text, START).atStartOfDay(zone).toInstant();
        }
        if (text.length() > 48) {
            throw invalid(START.key(), "date or timestamp is too long");
        }
        Instant instant;
        try {
            instant =
                    text.contains("T")
                            ? OffsetDateTime.parse(text).toInstant()
                            : wallTime(text, zone);
        } catch (DateTimeException invalid) {
            throw invalid(
                    START.key(),
                    "expected YYYY-MM-DD, an ISO timestamp with offset, or dd/MM/yyyy HH:mm");
        }
        if (instant == null) {
            throw invalid(START.key(), "ambiguous or nonexistent timestamp in account_timezone");
        }
        int localYear = instant.atZone(zone).getYear();
        if (localYear < 2 || localYear > 9998) {
            throw invalid(START.key(), "account-local year must be between 0002 and 9998");
        }
        return instant;
    }

    private static LocalDate date(String text, Option<String> option) {
        if (text == null) {
            return null;
        }
        try {
            LocalDate date = LocalDate.parse(text);
            if (text.length() == 10 && date.getYear() >= 2 && date.getYear() <= 9998) {
                return date;
            }
        } catch (DateTimeException ignored) {
            // Report the configuration key without copying the value.
        }
        throw invalid(
                option.key(), "expected a valid YYYY-MM-DD date with year between 0002 and 9998");
    }

    private static ZoneId timezone(String text) {
        try {
            return ZoneId.of(text);
        } catch (DateTimeException invalid) {
            throw invalid(TIMEZONE.key(), "expected a valid IANA timezone or fixed offset");
        }
    }

    private static String origin(String value) {
        try {
            URI uri = URI.create(value);
            if ("https".equalsIgnoreCase(uri.getScheme())
                    && uri.getHost() != null
                    && uri.getRawUserInfo() == null
                    && uri.getRawQuery() == null
                    && uri.getRawFragment() == null
                    && (uri.getRawPath().isEmpty() || "/".equals(uri.getRawPath()))) {
                return HttpUrl.get(value).toString();
            }
        } catch (IllegalArgumentException ignored) {
            // Avoid including an endpoint URL that might contain credentials.
        }
        throw invalid(
                ENDPOINT.key(),
                "expected an HTTPS origin without path, query, fragment or credentials");
    }
}
