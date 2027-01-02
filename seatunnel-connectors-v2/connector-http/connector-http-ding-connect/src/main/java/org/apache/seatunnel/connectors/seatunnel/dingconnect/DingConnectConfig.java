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
import org.apache.seatunnel.api.configuration.ReadonlyConfig;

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

import static org.apache.seatunnel.connectors.seatunnel.dingconnect.DingConnectSourceOptions.ATTEMPTS;
import static org.apache.seatunnel.connectors.seatunnel.dingconnect.DingConnectSourceOptions.BYTES;
import static org.apache.seatunnel.connectors.seatunnel.dingconnect.DingConnectSourceOptions.CORRELATION;
import static org.apache.seatunnel.connectors.seatunnel.dingconnect.DingConnectSourceOptions.END;
import static org.apache.seatunnel.connectors.seatunnel.dingconnect.DingConnectSourceOptions.ENDPOINT;
import static org.apache.seatunnel.connectors.seatunnel.dingconnect.DingConnectSourceOptions.INTERVAL;
import static org.apache.seatunnel.connectors.seatunnel.dingconnect.DingConnectSourceOptions.PROVIDER;
import static org.apache.seatunnel.connectors.seatunnel.dingconnect.DingConnectSourceOptions.RESOURCES;
import static org.apache.seatunnel.connectors.seatunnel.dingconnect.DingConnectSourceOptions.START;
import static org.apache.seatunnel.connectors.seatunnel.dingconnect.DingConnectSourceOptions.TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.dingconnect.DingConnectSourceOptions.TOKEN;
import static org.apache.seatunnel.connectors.seatunnel.dingconnect.DingConnectSourceOptions.TRUST;

/**
 * Binds an ordered Ding Connect catalog scan to a secure origin, credential and expiration window.
 *
 * <p>Checkpoint scope is represented as a digest so neither the key nor the certificate has to be
 * copied into split or coordinator state.
 */
final class DingConnectConfig implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final Pattern TIMESTAMP =
            Pattern.compile(
                    "[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\\.[0-9]{1,9})?(Z|[+-][0-9]{2}:[0-9]{2})");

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
