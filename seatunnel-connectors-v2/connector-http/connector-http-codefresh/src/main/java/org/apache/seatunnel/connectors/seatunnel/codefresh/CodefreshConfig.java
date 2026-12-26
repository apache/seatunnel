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
package org.apache.seatunnel.connectors.seatunnel.codefresh;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;

import okhttp3.HttpUrl;

import java.io.Serializable;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.time.temporal.ChronoUnit;
import java.util.Base64;
import java.util.EnumSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Pattern;

import static org.apache.seatunnel.connectors.seatunnel.codefresh.CodefreshSourceOptions.ACCOUNT;
import static org.apache.seatunnel.connectors.seatunnel.codefresh.CodefreshSourceOptions.END;
import static org.apache.seatunnel.connectors.seatunnel.codefresh.CodefreshSourceOptions.ENDPOINT;
import static org.apache.seatunnel.connectors.seatunnel.codefresh.CodefreshSourceOptions.INTERVAL;
import static org.apache.seatunnel.connectors.seatunnel.codefresh.CodefreshSourceOptions.MAX_ATTEMPTS;
import static org.apache.seatunnel.connectors.seatunnel.codefresh.CodefreshSourceOptions.MAX_BYTES;
import static org.apache.seatunnel.connectors.seatunnel.codefresh.CodefreshSourceOptions.MAX_REQUESTS;
import static org.apache.seatunnel.connectors.seatunnel.codefresh.CodefreshSourceOptions.PAGE_SIZE;
import static org.apache.seatunnel.connectors.seatunnel.codefresh.CodefreshSourceOptions.REPORT_DATES;
import static org.apache.seatunnel.connectors.seatunnel.codefresh.CodefreshSourceOptions.REPORT_GRANULARITY;
import static org.apache.seatunnel.connectors.seatunnel.codefresh.CodefreshSourceOptions.REPORT_NAMES;
import static org.apache.seatunnel.connectors.seatunnel.codefresh.CodefreshSourceOptions.RESOURCES;
import static org.apache.seatunnel.connectors.seatunnel.codefresh.CodefreshSourceOptions.START;
import static org.apache.seatunnel.connectors.seatunnel.codefresh.CodefreshSourceOptions.TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.codefresh.CodefreshSourceOptions.TOKEN;
import static org.apache.seatunnel.connectors.seatunnel.codefresh.CodefreshSourceOptions.TRUST_CERTIFICATE;

/**
 * Validates Codefresh read scope, request budgets and resource-specific windows.
 *
 * <p>A digest binds restored positions to the endpoint, key and data selection without persisting
 * the credential in the split.
 */
final class CodefreshConfig implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final Pattern SEGMENT = Pattern.compile("[A-Za-z0-9][A-Za-z0-9._-]{0,127}");
    private static final Pattern DATE = Pattern.compile("[0-9]{4}-[0-9]{2}-[0-9]{2}");
    private static final Instant LAST_MILLISECOND = Instant.parse("9999-12-31T23:59:59.999Z");

    final String accessKey;
    final List<CodefreshResource> resources;
    final String account;
    final Instant start;
    final Instant end;
    final List<String> reportNames;
    final List<String> reportDates;
    final String granularity;
    final String endpoint;
    final String trustCertificate;
    final int pageSize;
    final int maxRequests;
    final int attempts;
    final int interval;
    final int timeout;
    final int maxBytes;
    final String scope;

    CodefreshConfig(ReadonlyConfig input) {
        resources = selection(input.get(RESOURCES));
        accessKey = input.get(TOKEN);
        if (accessKey == null
                || accessKey.isEmpty()
                || accessKey.length() > 4096
                || accessKey.chars().anyMatch(c -> c < 33 || c > 126)) {
            throw invalid(TOKEN.key(), "expected a nonempty API key without whitespace");
        }
        account = input.get(ACCOUNT);
        if ((resources.contains(CodefreshResource.ACCOUNTS) || account != null)
                && !segment(account)) {
            throw invalid(ACCOUNT.key(), "accounts requires a valid account path identifier");
        }
        start = timestamp(input.get(START), START.key());
        end = timestamp(input.get(END), END.key());
        if ((resources.contains(CodefreshResource.BUILDS)
                        || resources.contains(CodefreshResource.AUDIT))
                && start == null) {
            throw invalid(START.key(), "required for builds and audit");
        }
        if (end != null && (start == null || !end.isAfter(start))) {
            throw invalid(END.key(), "expected an upper bound later than start_date");
        }
        reportNames = reports(input.get(REPORT_NAMES));
        reportDates = dates(input.get(REPORT_DATES));
        granularity = input.get(REPORT_GRANULARITY);
        if (granularity != null && !"day".equals(granularity) && !"month".equals(granularity)) {
            throw invalid(REPORT_GRANULARITY.key(), "expected day or month");
        }
        if (resources.contains(CodefreshResource.ANALYTICS_REPORTS) && reportDates.isEmpty()) {
            throw invalid(REPORT_DATES.key(), "required for analytics_reports");
        }
        endpoint = origin(input.get(ENDPOINT));
        trustCertificate = input.get(TRUST_CERTIFICATE);
        if (trustCertificate != null && trustCertificate.isBlank()) {
            throw invalid(TRUST_CERTIFICATE.key(), "expected a worker-local PEM file path");
        }
        pageSize = range(input, PAGE_SIZE, 1, 1000);
        maxRequests = range(input, MAX_REQUESTS, 1, 20000);
        attempts = range(input, MAX_ATTEMPTS, 1, 6);
        interval = range(input, INTERVAL, 0, 240000);
        timeout = range(input, TIMEOUT, 100, 300000);
        if (timeout <= interval) {
            throw invalid(TIMEOUT.key(), "must exceed min_request_interval_ms");
        }
        maxBytes = range(input, MAX_BYTES, 1024, 32 * 1024 * 1024);
        scope =
                digest(
                        String.join(
                                "\n",
                                "codefresh-v1",
                                digest(accessKey),
                                resources.toString(),
                                Objects.toString(account, ""),
                                Objects.toString(start, ""),
                                Objects.toString(end, ""),
                                reportNames.toString(),
                                reportDates.toString(),
                                Objects.toString(granularity, ""),
                                endpoint,
                                Objects.toString(trustCertificate, ""),
                                Integer.toString(pageSize),
                                Integer.toString(maxRequests),
                                Integer.toString(maxBytes)));
    }

    private static List<CodefreshResource> selection(List<String> names) {
        if (names == null || names.isEmpty() || names.size() > CodefreshResource.values().length) {
            throw invalid(RESOURCES.key(), "choose at least one supported resource");
        }
        EnumSet<CodefreshResource> ordered = EnumSet.noneOf(CodefreshResource.class);
        for (String name : names) {
            if (!ordered.add(CodefreshResource.from(name))) {
                throw invalid(RESOURCES.key(), "choose each resource once");
            }
        }
        return List.copyOf(ordered);
    }

    private static List<String> reports(List<String> names) {
        if (names == null) {
            return List.of();
        }
        if (names.size() > CodefreshPage.MAX_REPORTS) {
            throw invalid(REPORT_NAMES.key(), "too many report names");
        }
        Set<String> unique = new LinkedHashSet<>();
        for (String name : names) {
            if (!segment(name) || !unique.add(name)) {
                throw invalid(REPORT_NAMES.key(), "expected unique report path identifiers");
            }
        }
        return List.copyOf(unique);
    }

    private static List<String> dates(List<String> values) {
        if (values == null || values.isEmpty()) {
            return List.of();
        }
        if (values.size() == 2
                && calendarDate(values.get(0))
                && calendarDate(values.get(1))
                && values.get(0).compareTo(values.get(1)) <= 0) {
            return List.copyOf(values);
        }
        throw invalid(REPORT_DATES.key(), "expected two ordered yyyy-MM-dd dates");
    }

    private static boolean calendarDate(String text) {
        if (text == null || !DATE.matcher(text).matches()) {
            return false;
        }
        try {
            return LocalDate.parse(text).getYear() >= 1;
        } catch (DateTimeParseException invalid) {
            return false;
        }
    }

    private static Instant timestamp(String text, String option) {
        if (text == null) {
            return null;
        }
        try {
            if (text.length() <= 48) {
                Instant instant = OffsetDateTime.parse(text).toInstant();
                if (!instant.isBefore(Instant.EPOCH)
                        && !instant.isAfter(LAST_MILLISECOND)
                        && instant.getNano() % 1000000 == 0) {
                    return instant;
                }
            }
        } catch (DateTimeParseException failure) {
            // Keep the supplied value out of the diagnostic.
        }
        throw invalid(
                option,
                "expected an RFC 3339 timestamp between 1970 and 9999 at millisecond precision");
    }

    Instant scanEnd() {
        if (start == null) {
            return null;
        }
        Instant upper = end == null ? Instant.now().truncatedTo(ChronoUnit.MILLIS) : end;
        if (!upper.isAfter(start)) {
            throw invalid(START.key(), "expected a timestamp before the scan upper bound");
        }
        return upper;
    }

    private static String origin(String value) {
        if (value == null) {
            throw invalid(ENDPOINT.key(), "expected an HTTPS origin");
        }
        try {
            URI input = URI.create(value);
            if ("https".equalsIgnoreCase(input.getScheme())
                    && input.getHost() != null
                    && input.getRawUserInfo() == null
                    && input.getRawQuery() == null
                    && input.getRawFragment() == null
                    && ("".equals(input.getRawPath()) || "/".equals(input.getRawPath()))) {
                return HttpUrl.get(value).toString();
            }
        } catch (IllegalArgumentException failure) {
            // Do not echo an origin which might have contained credentials.
        }
        throw invalid(
                ENDPOINT.key(),
                "expected an HTTPS origin with no path, credentials, query or fragment");
    }

    static boolean segment(String value) {
        return value != null && SEGMENT.matcher(value).matches();
    }

    private static int range(ReadonlyConfig input, Option<Integer> key, int min, int max) {
        int value = input.get(key);
        if (value < min || value > max) {
            throw invalid(key.key(), "expected a value from " + min + " to " + max);
        }
        return value;
    }

    static String digest(String value) {
        return digest(value.getBytes(StandardCharsets.UTF_8));
    }

    static String digest(byte[] value) {
        try {
            return Base64.getUrlEncoder()
                    .withoutPadding()
                    .encodeToString(MessageDigest.getInstance("SHA-256").digest(value));
        } catch (NoSuchAlgorithmException unavailable) {
            throw new IllegalStateException("SHA-256 is unavailable");
        }
    }

    static IllegalArgumentException invalid(String key, String reason) {
        return new IllegalArgumentException("Codefresh option " + key + ": " + reason);
    }
}
