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
package org.apache.seatunnel.connectors.seatunnel.commcare;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.configuration.util.OptionRule;

import okhttp3.HttpUrl;

import java.io.Serializable;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.format.DateTimeParseException;
import java.time.temporal.ChronoField;
import java.time.temporal.ChronoUnit;
import java.util.Base64;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.regex.Pattern;

import static org.apache.seatunnel.connectors.seatunnel.commcare.CommCareSourceOptions.APPLICATION;
import static org.apache.seatunnel.connectors.seatunnel.commcare.CommCareSourceOptions.ATTEMPTS;
import static org.apache.seatunnel.connectors.seatunnel.commcare.CommCareSourceOptions.CASE_LIMIT;
import static org.apache.seatunnel.connectors.seatunnel.commcare.CommCareSourceOptions.END;
import static org.apache.seatunnel.connectors.seatunnel.commcare.CommCareSourceOptions.ENDPOINT;
import static org.apache.seatunnel.connectors.seatunnel.commcare.CommCareSourceOptions.FORM_LIMIT;
import static org.apache.seatunnel.connectors.seatunnel.commcare.CommCareSourceOptions.IDS;
import static org.apache.seatunnel.connectors.seatunnel.commcare.CommCareSourceOptions.INTERVAL;
import static org.apache.seatunnel.connectors.seatunnel.commcare.CommCareSourceOptions.MAX_BYTES;
import static org.apache.seatunnel.connectors.seatunnel.commcare.CommCareSourceOptions.PROJECT;
import static org.apache.seatunnel.connectors.seatunnel.commcare.CommCareSourceOptions.REQUESTS;
import static org.apache.seatunnel.connectors.seatunnel.commcare.CommCareSourceOptions.RESOURCES;
import static org.apache.seatunnel.connectors.seatunnel.commcare.CommCareSourceOptions.START;
import static org.apache.seatunnel.connectors.seatunnel.commcare.CommCareSourceOptions.TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.commcare.CommCareSourceOptions.TOKEN;
import static org.apache.seatunnel.connectors.seatunnel.commcare.CommCareSourceOptions.TRUST;
import static org.apache.seatunnel.connectors.seatunnel.commcare.CommCareSourceOptions.USERNAME;
import static org.apache.seatunnel.connectors.seatunnel.commcare.CommCareSourceOptions.WINDOW;

/**
 * Validates a CommCare project, application, credential, time window and read budgets.
 *
 * <p>The persisted scope binding carries a credential digest and the settings affecting selection.
 */
final class CommCareConfig implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final Pattern DOMAIN = Pattern.compile("[a-z0-9][a-z0-9-]{0,127}");
    private static final Pattern SEGMENT = Pattern.compile("[A-Za-z0-9][A-Za-z0-9._-]{0,127}");
    private static final Instant MIN_TIME = Instant.parse("1900-01-01T00:00:00Z");
    private static final Instant MAX_TIME = Instant.parse("9999-12-31T23:59:59.999999Z");
    private static final DateTimeFormatter QUERY_TIME =
            new DateTimeFormatterBuilder()
                    .appendPattern("uuuu-MM-dd'T'HH:mm:ss")
                    .appendFraction(ChronoField.NANO_OF_SECOND, 0, 6, true)
                    .toFormatter(Locale.ROOT)
                    .withZone(ZoneOffset.UTC);

    final String username;
    final String token;
    final String project;
    final String application;
    final Instant start;
    final Instant end;
    final boolean forms;
    final boolean cases;
    final String endpoint;
    final String trustCertificate;
    final int formLimit;
    final int caseLimit;
    final int windowRows;
    final int maxFormIds;
    final int maxRequests;
    final int attempts;
    final int interval;
    final int timeout;
    final int maxBytes;
    final String scope;

    CommCareConfig(ReadonlyConfig input) {
        username = secret(input.get(USERNAME), USERNAME.key());
        token = secret(input.get(TOKEN), TOKEN.key());
        project = identifier(input.get(PROJECT), PROJECT.key(), DOMAIN);
        application = identifier(input.get(APPLICATION), APPLICATION.key(), SEGMENT);
        start = configuredTime(input.get(START), START.key());
        end = configuredTime(input.get(END), END.key());
        if (start == null) {
            throw invalid(START.key(), "required for the indexed_on window");
        }
        if (end != null && !end.isAfter(start)) {
            throw invalid(END.key(), "must be later than start_date");
        }
        List<String> selected = input.get(RESOURCES);
        if (selected == null
                || selected.isEmpty()
                || selected.size() > 2
                || selected.stream()
                        .anyMatch(value -> !"forms".equals(value) && !"cases".equals(value))
                || new HashSet<>(selected).size() != selected.size()) {
            throw invalid(RESOURCES.key(), "choose unique forms or cases");
        }
        forms = selected.contains("forms");
        cases = selected.contains("cases");
        endpoint = origin(input.get(ENDPOINT));
        trustCertificate = input.get(TRUST);
        if (trustCertificate != null && trustCertificate.isBlank()) {
            throw invalid(TRUST.key(), "expected a worker-local PEM file path");
        }
        formLimit = range(input, FORM_LIMIT, 1, 1000);
        caseLimit = range(input, CASE_LIMIT, 1, 5000);
        windowRows = range(input, WINDOW, 1, 10000);
        if (windowRows < formLimit || (cases && windowRows < caseLimit)) {
            throw invalid(WINDOW.key(), "must cover a full page of each requested API");
        }
        maxFormIds = range(input, IDS, 1, 250000);
        maxRequests = range(input, REQUESTS, 1, 20000);
        attempts = range(input, ATTEMPTS, 1, 6);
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
                                "commcare-v1",
                                digest(username + ':' + token),
                                project,
                                application,
                                start.toString(),
                                Objects.toString(end, ""),
                                Boolean.toString(forms),
                                Boolean.toString(cases),
                                endpoint,
                                Objects.toString(trustCertificate, ""),
                                Integer.toString(formLimit),
                                Integer.toString(caseLimit),
                                Integer.toString(windowRows),
                                Integer.toString(maxFormIds),
                                Integer.toString(maxRequests),
                                Integer.toString(maxBytes)));
    }

    static OptionRule rules() {
        return OptionRule.builder()
                .required(USERNAME, TOKEN, PROJECT, APPLICATION, START)
                .optional(
                        END,
                        RESOURCES,
                        ENDPOINT,
                        TRUST,
                        FORM_LIMIT,
                        CASE_LIMIT,
                        WINDOW,
                        IDS,
                        REQUESTS,
                        ATTEMPTS,
                        INTERVAL,
                        TIMEOUT,
                        MAX_BYTES)
                .build();
    }

    private static String secret(String value, String option) {
        if (value == null
                || value.isEmpty()
                || value.length() > 4096
                || value.chars().anyMatch(c -> c < 33 || c > 126 || c == ':')) {
            throw invalid(
                    option, "expected a nonempty credential component without spaces or colons");
        }
        return value;
    }

    private static String identifier(String value, String option, Pattern pattern) {
        if (value == null || !pattern.matcher(value).matches()) {
            throw invalid(option, "expected a safe CommCare path identifier");
        }
        return value;
    }

    private static Instant configuredTime(String value, String option) {
        if (value == null) {
            return null;
        }
        if (value.length() <= 48) {
            try {
                Instant time = OffsetDateTime.parse(value).toInstant();
                if (validTime(time)) {
                    return time;
                }
            } catch (DateTimeParseException invalid) {
                // The invalid value is not needed in the diagnostic.
            }
        }
        throw invalid(
                option, "expected an RFC 3339 time from 1900 to 9999 at microsecond precision");
    }

    static Instant providerTime(String value) {
        if (value == null || value.length() > 48) {
            return null;
        }
        try {
            Instant time =
                    value.endsWith("Z")
                                    || value.indexOf('+', 19) >= 0
                                    || value.indexOf('-', 19) >= 0
                            ? OffsetDateTime.parse(value).toInstant()
                            : LocalDateTime.parse(value).toInstant(ZoneOffset.UTC);
            return validTime(time) ? time : null;
        } catch (DateTimeParseException invalid) {
            return null;
        }
    }

    static boolean validTime(Instant time) {
        return time != null
                && !time.isBefore(MIN_TIME)
                && !time.isAfter(MAX_TIME)
                && time.getNano() % 1000 == 0;
    }

    static String requestTime(Instant time) {
        return QUERY_TIME.format(time);
    }

    Instant scanEnd() {
        Instant frozen = end == null ? Instant.now().truncatedTo(ChronoUnit.MICROS) : end;
        if (!frozen.isAfter(start)) {
            throw invalid(START.key(), "must precede the scan end");
        }
        return frozen;
    }

    private static String origin(String value) {
        if (value != null) {
            try {
                URI parsed = URI.create(value);
                if ("https".equalsIgnoreCase(parsed.getScheme())
                        && parsed.getHost() != null
                        && parsed.getRawUserInfo() == null
                        && parsed.getRawQuery() == null
                        && parsed.getRawFragment() == null
                        && ("".equals(parsed.getRawPath()) || "/".equals(parsed.getRawPath()))) {
                    return HttpUrl.get(value).toString();
                }
            } catch (IllegalArgumentException invalid) {
                // Keep any credentials embedded in a malformed URL out of the diagnostic.
            }
        }
        throw invalid(
                ENDPOINT.key(),
                "expected an HTTPS origin without path, credentials, query or fragment");
    }

    private static int range(ReadonlyConfig input, Option<Integer> option, int min, int max) {
        int value = input.get(option);
        if (value < min || value > max) {
            throw invalid(option.key(), "expected a value from " + min + " to " + max);
        }
        return value;
    }

    static String digest(String value) {
        try {
            return Base64.getUrlEncoder()
                    .withoutPadding()
                    .encodeToString(
                            MessageDigest.getInstance("SHA-256")
                                    .digest(value.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException unavailable) {
            throw new IllegalStateException("SHA-256 is unavailable");
        }
    }

    static IllegalArgumentException invalid(String option, String reason) {
        return new IllegalArgumentException("CommCare option " + option + ": " + reason);
    }
}
