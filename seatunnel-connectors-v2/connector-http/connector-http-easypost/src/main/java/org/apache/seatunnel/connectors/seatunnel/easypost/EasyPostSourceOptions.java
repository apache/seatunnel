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
package org.apache.seatunnel.connectors.seatunnel.easypost;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.configuration.util.OptionRule;

import okhttp3.Credentials;
import okhttp3.HttpUrl;

import java.io.Serializable;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.regex.Pattern;

/**
 * Validates the EasyPost API origin, scan scope and transport budgets.
 *
 * <p>Only a digest of the configured credential is incorporated into checkpoint scope.
 */
final class EasyPostSourceOptions implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final String PROVIDER = "https://api.easypost.com";

    static final Option<String> TOKEN =
            Options.key("token")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Personal EasyPost API token, used as the Basic username with an empty password.");
    private static final Pattern RFC3339 =
            Pattern.compile(
                    "[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}"
                            + "(?:\\.[0-9]{1,9})?(?:Z|[+-][0-9]{2}:[0-9]{2})");

    static final Option<List<String>> RESOURCES =
            Options.key("resources")
                    .listType()
                    .noDefaultValue()
                    .withDescription("Ordered nonempty selection of EasyPost read resources.");
    static final Option<Boolean> INCLUDE_SENSITIVE =
            Options.key("include_sensitive_fields")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Export complete administrative records, including live credentials where returned.");
    static final Option<String> START =
            Options.key("start_date")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Inclusive RFC 3339 lower bound for timestamped resources.");
    static final Option<String> END =
            Options.key("end_date")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Inclusive upper bound. Defaults to the scan start time.");
    static final Option<String> ENDPOINT =
            Options.key("endpoint")
                    .stringType()
                    .defaultValue(PROVIDER)
                    .withDescription("EasyPost HTTPS origin without a path.");
    static final Option<String> TRUST =
            Options.key("trust_certificate")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Inline X.509 PEM chain for a custom HTTPS origin.");
    static final Option<Integer> PAGE_SIZE =
            Options.key("page_size")
                    .intType()
                    .defaultValue(10)
                    .withDescription("Requested size for paginated lists, 1 to 100.");
    static final Option<Integer> REQUESTS =
            Options.key("max_requests")
                    .intType()
                    .defaultValue(10000)
                    .withDescription(
                            "Maximum logical list requests across the selected resources.");
    static final Option<Integer> ATTEMPTS =
            Options.key("max_attempts")
                    .intType()
                    .defaultValue(4)
                    .withDescription("Maximum attempts for one read, including the first.");
    static final Option<Integer> SPACING =
            Options.key("min_request_interval_ms")
                    .intType()
                    .defaultValue(200)
                    .withDescription("Minimum spacing between worker-local HTTP attempts.");
    static final Option<Integer> TIMEOUT =
            Options.key("request_timeout_ms")
                    .intType()
                    .defaultValue(30000)
                    .withDescription("Request deadline including pacing, retries and decode.");
    static final Option<Integer> BYTES =
            Options.key("max_response_bytes")
                    .intType()
                    .defaultValue(16 * 1024 * 1024)
                    .withDescription("Maximum decoded response size in bytes.");

    final String token;
    final String origin;
    final String trustCertificate;
    final List<EasyPostResource> views;
    final boolean includeSensitive;
    final Instant start;
    final Instant end;
    final int pageSize;
    final int maxRequests;
    final int attempts;
    final int spacing;
    final int timeout;
    final int maxBytes;
    final String scope;

    EasyPostSourceOptions(ReadonlyConfig config) {
        token = config.get(TOKEN);
        if (token == null
                || token.isEmpty()
                || token.length() > 4096
                || token.chars().anyMatch(ch -> ch < 33 || ch > 126 || ch == ':')) {
            throw invalid(TOKEN.key(), "expected a raw API token without whitespace or a colon");
        }
        HttpUrl authority = parseOrigin(config.get(ENDPOINT));
        origin = authority.toString();
        trustCertificate = config.get(TRUST);
        boolean official = authority.equals(HttpUrl.get(PROVIDER));
        if (official && trustCertificate != null) {
            throw invalid(TRUST.key(), "the standard endpoint uses system trust");
        }
        if (!official
                && (trustCertificate == null
                        || trustCertificate.length() > 65536
                        || !trustCertificate.strip().startsWith("-----BEGIN CERTIFICATE-----"))) {
            throw invalid(TRUST.key(), "a custom endpoint requires inline X.509 PEM trust");
        }

        views = List.copyOf(selected(config.get(RESOURCES)));
        includeSensitive = config.get(INCLUDE_SENSITIVE);
        if (includeSensitive && views.stream().noneMatch(EasyPostAdmin::projected)) {
            throw invalid(
                    INCLUDE_SENSITIVE.key(),
                    "requires an explicitly selected administrative resource");
        }
        boolean timed = views.stream().anyMatch(resource -> resource.timestamp != null);
        start = bound(config.get(START), START);
        end = bound(config.get(END), END);
        if (timed && start == null) {
            throw invalid(START.key(), "required for timestamped resources");
        }
        if (!timed && (start != null || end != null)) {
            throw invalid(START.key(), "date bounds require a timestamped resource");
        }
        if (start != null && end != null && end.isBefore(start)) {
            throw invalid(END.key(), "must be at or after start_date");
        }
        pageSize = range(config, PAGE_SIZE, 1, 100);
        maxRequests = range(config, REQUESTS, 1, 100000);
        attempts = range(config, ATTEMPTS, 1, 6);
        spacing = range(config, SPACING, 0, 240000);
        timeout = range(config, TIMEOUT, 100, 600000);
        if (timeout <= spacing) {
            throw invalid(TIMEOUT.key(), "must exceed min_request_interval_ms");
        }
        maxBytes = range(config, BYTES, 1024, 32 * 1024 * 1024);
        scope =
                digest(
                        String.join(
                                "\n",
                                "easypost-v2-read-v1",
                                origin,
                                digest(token),
                                views.toString(),
                                Boolean.toString(includeSensitive),
                                Objects.toString(start, ""),
                                Objects.toString(end, ""),
                                Integer.toString(pageSize),
                                Integer.toString(maxRequests),
                                Integer.toString(maxBytes),
                                digest(Objects.toString(trustCertificate, ""))));
    }

    static OptionRule rules() {
        return OptionRule.builder()
                .required(TOKEN, RESOURCES)
                .optional(
                        INCLUDE_SENSITIVE,
                        START,
                        END,
                        ENDPOINT,
                        TRUST,
                        PAGE_SIZE,
                        REQUESTS,
                        ATTEMPTS,
                        SPACING,
                        TIMEOUT,
                        BYTES)
                .build();
    }

    String authorization() {
        return Credentials.basic(token, "", StandardCharsets.US_ASCII);
    }

    HttpUrl target(EasyPostResource resource, String cursor) {
        HttpUrl.Builder path = HttpUrl.get(origin).newBuilder().addPathSegment("v2");
        for (String segment : resource.route.split("/")) {
            path.addPathSegment(segment);
        }
        if (resource.cursorParameter != null) {
            path.addQueryParameter("page_size", Integer.toString(pageSize));
            if (cursor != null) {
                path.addQueryParameter(resource.cursorParameter, cursor);
            }
        }
        return path.build();
    }

    static Instant instant(String value) {
        if (!RFC3339.matcher(value).matches()) {
            throw new DateTimeException("expected an RFC 3339 timestamp");
        }
        return OffsetDateTime.parse(value).toInstant();
    }

    private static Instant bound(String value, Option<String> option) {
        if (value == null) {
            return null;
        }
        try {
            return instant(value);
        } catch (DateTimeException invalid) {
            throw invalid(option.key(), "expected RFC 3339 with an explicit offset");
        }
    }

    private static List<EasyPostResource> selected(List<String> names) {
        List<EasyPostResource> resources = new ArrayList<>();
        if (names == null || names.isEmpty() || names.size() > EasyPostResource.values().length) {
            throw invalid(RESOURCES.key(), "expected a nonempty subset of EasyPost resources");
        }
        for (String name : names) {
            EasyPostResource next = EasyPostResource.of(name);
            if (resources.contains(next)) {
                throw invalid(RESOURCES.key(), "duplicate resource");
            }
            resources.add(next);
        }
        return resources;
    }

    private static int range(ReadonlyConfig config, Option<Integer> option, int low, int high) {
        int value = config.get(option);
        if (value < low || value > high) {
            throw invalid(option.key(), "expected a value between " + low + " and " + high);
        }
        return value;
    }

    private static HttpUrl parseOrigin(String text) {
        if (text != null) {
            try {
                URI uri = URI.create(text);
                if ("https".equalsIgnoreCase(uri.getScheme())
                        && uri.getHost() != null
                        && uri.getRawUserInfo() == null
                        && uri.getRawQuery() == null
                        && uri.getRawFragment() == null
                        && (uri.getRawPath().isEmpty() || "/".equals(uri.getRawPath()))) {
                    return HttpUrl.get(text);
                }
            } catch (IllegalArgumentException invalid) {
                // The submitted endpoint can contain accidental credentials.
            }
        }
        throw invalid(
                ENDPOINT.key(),
                "expected an HTTPS origin without path, query, fragment or credentials");
    }

    static IllegalArgumentException invalid(String option, String reason) {
        return new IllegalArgumentException("EasyPost " + option + ": " + reason);
    }

    static String digest(String value) {
        try {
            return hex(
                    MessageDigest.getInstance("SHA-256")
                            .digest(value.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException("SHA-256 unavailable");
        }
    }

    static String hex(byte[] bytes) {
        StringBuilder result = new StringBuilder(bytes.length * 2);
        for (byte part : bytes) {
            result.append(Character.forDigit((part >>> 4) & 15, 16));
            result.append(Character.forDigit(part & 15, 16));
        }
        return result.toString();
    }
}
