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
package org.apache.seatunnel.connectors.seatunnel.dingconnect;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.configuration.util.OptionRule;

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
 * Binds an ordered Ding Connect catalog scan to a secure origin, credential and expiration window.
 *
 * <p>Checkpoint scope is represented as a digest so neither the key nor the certificate has to be
 * copied into split or coordinator state.
 */
final class DingConnectConfig implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final String PROVIDER = "https://api.dingconnect.com";
    private static final Pattern TIMESTAMP =
            Pattern.compile(
                    "[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\\.[0-9]{1,9})?(Z|[+-][0-9]{2}:[0-9]{2})");

    static final Option<String> TOKEN =
            Options.key("token")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Ding Connect API key sent in the native api_key header.");
    static final Option<String> ENDPOINT =
            Options.key("endpoint")
                    .stringType()
                    .defaultValue(PROVIDER)
                    .withDescription("Ding Connect HTTPS origin without an API path.");
    static final Option<List<String>> RESOURCES =
            Options.key("resources")
                    .listType()
                    .defaultValue(
                            List.of(
                                    "countries",
                                    "currencies",
                                    "regions",
                                    "products",
                                    "providers",
                                    "error_code_descriptions",
                                    "promotions",
                                    "product_descriptions"))
                    .withDescription("Ordered subset of Ding Connect catalog resources.");
    static final Option<String> CORRELATION =
            Options.key("correlation_id")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Optional X-Correlation-Id header sent without modification.");
    static final Option<String> START =
            Options.key("start_date")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Inclusive RFC3339 expiration lower bound for promotions.");
    static final Option<String> END =
            Options.key("end_date")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Inclusive RFC3339 expiration upper bound for promotions. Defaults to the first split's creation time.");
    static final Option<Integer> ATTEMPTS =
            Options.key("max_attempts")
                    .intType()
                    .defaultValue(4)
                    .withDescription("Maximum HTTP attempts for a resource, including the first.");
    static final Option<Integer> INTERVAL =
            Options.key("min_request_interval_ms")
                    .intType()
                    .defaultValue(100)
                    .withDescription("Worker-local minimum spacing after each HTTP attempt.");
    static final Option<Integer> TIMEOUT =
            Options.key("request_timeout_ms")
                    .intType()
                    .defaultValue(30000)
                    .withDescription(
                            "One resource deadline including pacing, retries and decoding.");
    static final Option<Integer> BYTES =
            Options.key("max_response_bytes")
                    .intType()
                    .defaultValue(16 * 1024 * 1024)
                    .withDescription("Maximum decoded bytes in a catalog result.");
    static final Option<String> TRUST =
            Options.key("trust_certificate")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Inline X.509 PEM trust material for a custom HTTPS origin.");

    final String token;
    final List<DingConnectResource> resources;
    final String correlationId;
    final int attempts;
    final int interval;
    final int timeout;
    final int maxBytes;
    final String origin;
    final String trustCertificate;

    // The upper bound may be omitted here but is always pinned before a split is assigned.
    final Instant windowStart;
    final Instant configuredEnd;
    final String scope;

    DingConnectConfig(ReadonlyConfig input) {
        token = input.get(TOKEN);
        if (token == null
                || token.isEmpty()
                || token.length() > 4096
                || token.chars().anyMatch(c -> c < 33 || c > 126)) {
            throw invalid(TOKEN.key(), "expected a nonempty API key without whitespace");
        }
        correlationId = input.get(CORRELATION);
        if (correlationId != null
                && (correlationId.isBlank()
                        || !correlationId.equals(correlationId.strip())
                        || correlationId.length() > 256
                        || correlationId.chars().anyMatch(c -> c < 32 || c > 126))) {
            throw invalid(
                    CORRELATION.key(), "expected an ASCII HTTP header value up to 256 characters");
        }

        HttpUrl authority = origin(input.get(ENDPOINT));
        origin = authority.toString();
        trustCertificate = input.get(TRUST);
        boolean provider = authority.equals(HttpUrl.get(PROVIDER));
        if (provider && trustCertificate != null) {
            throw invalid(TRUST.key(), "the default endpoint uses system certificate trust");
        }
        if (!provider
                && (trustCertificate == null
                        || trustCertificate.length() > 65536
                        || !trustCertificate.strip().startsWith("-----BEGIN CERTIFICATE-----"))) {
            throw invalid(TRUST.key(), "a custom endpoint requires inline X.509 PEM trust");
        }

        resources = resources(input.get(RESOURCES));
        windowStart = configuredInstant(input, START);
        configuredEnd = configuredInstant(input, END);
        if (resources.contains(DingConnectResource.PROMOTIONS) && windowStart == null) {
            throw invalid(START.key(), "required when reading promotions");
        }
        if (windowStart != null && configuredEnd != null && windowStart.isAfter(configuredEnd)) {
            throw invalid(END.key(), "must be greater than or equal to start_date");
        }
        attempts = range(input, ATTEMPTS, 1, 6);
        interval = range(input, INTERVAL, 0, 240000);
        timeout = range(input, TIMEOUT, 100, 600000);
        if (timeout <= interval) {
            throw invalid(TIMEOUT.key(), "must exceed min_request_interval_ms");
        }
        maxBytes = range(input, BYTES, 1024, 32 * 1024 * 1024);
        scope =
                digest(
                        String.join(
                                "\n",
                                "ding-connect-catalog-v1",
                                origin,
                                digest(token),
                                resources.toString(),
                                Objects.toString(windowStart, ""),
                                Objects.toString(configuredEnd, ""),
                                Integer.toString(maxBytes),
                                digest(Objects.toString(trustCertificate, ""))));
    }

    static OptionRule rules() {
        return OptionRule.builder()
                .required(TOKEN)
                .optional(
                        ENDPOINT,
                        RESOURCES,
                        CORRELATION,
                        START,
                        END,
                        ATTEMPTS,
                        INTERVAL,
                        TIMEOUT,
                        BYTES,
                        TRUST)
                .build();
    }

    static Instant parseInstant(String value) {
        if (value == null || value.length() > 35 || !TIMESTAMP.matcher(value).matches()) {
            throw new DateTimeException("expected an RFC3339 instant");
        }
        return OffsetDateTime.parse(value).toInstant();
    }

    static String digest(String value) {
        try {
            byte[] bytes =
                    MessageDigest.getInstance("SHA-256")
                            .digest(value.getBytes(StandardCharsets.UTF_8));
            return hex(bytes);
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

    static IllegalArgumentException invalid(String option, String reason) {
        return new IllegalArgumentException("DingConnect " + option + ": " + reason);
    }

    private static Instant configuredInstant(ReadonlyConfig input, Option<String> option) {
        String value = input.get(option);
        if (value == null) {
            return null;
        }
        try {
            return parseInstant(value);
        } catch (DateTimeException failure) {
            throw invalid(option.key(), "expected a valid RFC3339 instant with an offset");
        }
    }

    private static List<DingConnectResource> resources(List<String> names) {
        if (names == null
                || names.isEmpty()
                || names.size() > DingConnectResource.values().length) {
            throw invalid(
                    RESOURCES.key(), "expected a nonempty subset of the eight catalog resources");
        }
        List<DingConnectResource> selected = new ArrayList<>();
        for (String name : names) {
            DingConnectResource resource = DingConnectResource.of(name);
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

    private static HttpUrl origin(String value) {
        if (value != null) {
            try {
                URI uri = URI.create(value);
                if ("https".equalsIgnoreCase(uri.getScheme())
                        && uri.getHost() != null
                        && uri.getRawUserInfo() == null
                        && uri.getRawQuery() == null
                        && uri.getRawFragment() == null
                        && (uri.getRawPath().isEmpty() || "/".equals(uri.getRawPath()))) {
                    return HttpUrl.get(value);
                }
            } catch (IllegalArgumentException ignored) {
                // A malformed origin can contain accidental credentials.
            }
        }
        throw invalid(
                ENDPOINT.key(),
                "expected an HTTPS origin without path, query, fragment or credentials");
    }
}
