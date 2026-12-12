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
package org.apache.seatunnel.connectors.seatunnel.customerly;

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
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.time.format.ResolverStyle;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.regex.Pattern;

/**
 * Validates Customerly connection settings and binds them to checkpoint scope.
 *
 * <p>The hashed scope lets restored splits confirm their original origin, identity and filters.
 */
final class CustomerlySourceOptions implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final String DEFAULT_ORIGIN = "https://api.customerly.io";
    private static final Pattern DATE_SHAPE =
            Pattern.compile("[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}");
    private static final DateTimeFormatter DATE =
            DateTimeFormatter.ofPattern("uuuu-MM-dd HH:mm:ss", Locale.ROOT)
                    .withResolverStyle(ResolverStyle.STRICT);

    static final Option<String> TOKEN =
            Options.key("token")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Customerly API access token with permission to list and read contacts.");
    static final Option<List<String>> RESOURCES =
            Options.key("resources")
                    .listType()
                    .defaultValue(List.of("leads", "users"))
                    .withDescription("Ordered subset of Customerly resources: leads and users.");
    static final Option<String> START =
            Options.key("start_datetime")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Inclusive native last_update threshold in yyyy-MM-dd HH:mm:ss. Includes null timestamps.");
    static final Option<Integer> PAGE_SIZE =
            Options.key("page_size")
                    .intType()
                    .defaultValue(50)
                    .withDescription(
                            "Number of contact summaries requested per list page, from 1 to 100.");
    static final Option<Integer> REQUESTS =
            Options.key("max_requests")
                    .intType()
                    .defaultValue(100000)
                    .withDescription("Maximum logical list and detail requests per scan.");
    static final Option<Integer> ATTEMPTS =
            Options.key("max_attempts")
                    .intType()
                    .defaultValue(4)
                    .withDescription(
                            "Maximum attempts for one HTTP read, including the initial request.");
    static final Option<Integer> INTERVAL =
            Options.key("min_request_interval_ms")
                    .intType()
                    .defaultValue(100)
                    .withDescription(
                            "Worker-local minimum spacing after each HTTP attempt completes.");
    static final Option<Integer> TIMEOUT =
            Options.key("request_timeout_ms")
                    .intType()
                    .defaultValue(30000)
                    .withDescription(
                            "Deadline for a single response, including spacing, retries and decoding.");
    static final Option<Integer> BYTES =
            Options.key("max_response_bytes")
                    .intType()
                    .defaultValue(8388608)
                    .withDescription(
                            "Maximum decoded bytes for either a list page or a contact profile.");
    static final Option<String> ENDPOINT =
            Options.key("endpoint")
                    .stringType()
                    .defaultValue(DEFAULT_ORIGIN)
                    .withDescription(
                            "HTTPS origin, with no path. A non-default origin requires trust_certificate.");
    static final Option<String> TRUST =
            Options.key("trust_certificate")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Worker-local X.509 PEM path required for a non-default HTTPS origin.");

    final String token;
    final List<CustomerlyResource> resources;
    final String start;
    final int pageSize;
    final int maxRequests;
    final int attempts;
    final int interval;
    final int timeout;
    final int maxBytes;
    final String origin;
    final String trustCertificate;
    final String scope;

    CustomerlySourceOptions(ReadonlyConfig input) {
        token = input.get(TOKEN);
        if (token == null
                || token.isEmpty()
                || token.length() > 4096
                || token.chars().anyMatch(c -> c < 33 || c > 126)) {
            throw invalid(TOKEN.key(), "expected a nonempty credential without whitespace");
        }
        List<String> selection = input.get(RESOURCES);
        List<CustomerlyResource> ordered = new ArrayList<>();
        if (selection == null || selection.isEmpty() || selection.size() > 2) {
            throw invalid(RESOURCES.key(), "expected a nonempty subset of leads and users");
        }
        for (String name : selection) {
            CustomerlyResource resource = CustomerlyResource.of(name);
            if (ordered.contains(resource)) {
                throw invalid(RESOURCES.key(), "duplicate resource");
            }
            ordered.add(resource);
        }
        resources = List.copyOf(ordered);
        start = input.get(START);
        if (start != null && !isDate(start)) {
            throw invalid(START.key(), "expected a valid yyyy-MM-dd HH:mm:ss");
        }
        pageSize = range(input, PAGE_SIZE, 1, 100);
        maxRequests = range(input, REQUESTS, 1, 1000000);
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
                                "customerly-v2",
                                digest(token),
                                origin,
                                resources.toString(),
                                Objects.toString(start, ""),
                                Integer.toString(pageSize),
                                Integer.toString(maxRequests),
                                Integer.toString(maxBytes),
                                Objects.toString(trustCertificate, "")));
    }

    static OptionRule rules() {
        return OptionRule.builder()
                .required(TOKEN)
                .optional(
                        RESOURCES, START, PAGE_SIZE, REQUESTS, ATTEMPTS, INTERVAL, TIMEOUT, BYTES,
                        ENDPOINT, TRUST)
                .build();
    }

    static boolean isDate(String value) {
        if (!DATE_SHAPE.matcher(value).matches() || value.startsWith("0000")) {
            return false;
        }
        try {
            LocalDateTime.parse(value, DATE);
            return true;
        } catch (DateTimeParseException invalid) {
            return false;
        }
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
        return new IllegalArgumentException("Customerly " + option + ": " + reason);
    }

    private static int range(ReadonlyConfig input, Option<Integer> option, int min, int max) {
        int value = input.get(option);
        if (value < min || value > max) {
            throw invalid(option.key(), "expected a value between " + min + " and " + max);
        }
        return value;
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
            // The option value can contain accidental embedded credentials.
        }
        throw invalid(
                ENDPOINT.key(),
                "expected an HTTPS origin without path, query, fragment or credentials");
    }
}
