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
package org.apache.seatunnel.connectors.seatunnel.drip;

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
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Validates the Drip API origin, scan scope and transport budgets.
 *
 * <p>Only a digest of the configured credential is incorporated into checkpoint scope.
 */
final class DripConfig implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final String PROVIDER = "https://api.getdrip.com";

    static final Option<String> TOKEN =
            Options.key("token")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Personal Drip API token, used as the Basic username with an empty password.");
    static final Option<List<String>> RESOURCES =
            Options.key("resources")
                    .listType()
                    .defaultValue(
                            List.of(
                                    "accounts",
                                    "broadcasts",
                                    "campaigns",
                                    "users",
                                    "workflows",
                                    "subscribers",
                                    "custom_fields",
                                    "conversions",
                                    "events",
                                    "tags",
                                    "webhooks"))
                    .withDescription("Ordered nonempty subset of Drip read resources.");
    static final Option<String> ENDPOINT =
            Options.key("endpoint")
                    .stringType()
                    .defaultValue(PROVIDER)
                    .withDescription("Drip HTTPS origin without a path.");
    static final Option<String> TRUST =
            Options.key("trust_certificate")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Inline X.509 PEM chain for a custom HTTPS origin.");
    static final Option<Integer> PAGE_SIZE =
            Options.key("page_size")
                    .intType()
                    .defaultValue(100)
                    .withDescription(
                            "Requested page size where supported. Broadcasts are capped at 100.");
    static final Option<Integer> REQUESTS =
            Options.key("max_requests")
                    .intType()
                    .defaultValue(10000)
                    .withDescription(
                            "Maximum completed logical list requests across discovery and accounts.");
    static final Option<Integer> ATTEMPTS =
            Options.key("max_attempts")
                    .intType()
                    .defaultValue(4)
                    .withDescription("Maximum attempts for one read, including the first.");
    static final Option<Integer> SPACING =
            Options.key("min_request_interval_ms")
                    .intType()
                    .defaultValue(1000)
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
    final List<DripResource> views;
    final boolean emitAccounts;
    final boolean discoverAccounts;
    final int pageSize;
    final int maxRequests;
    final int attempts;
    final int spacing;
    final int timeout;
    final int maxBytes;
    final String scope;

    DripConfig(ReadonlyConfig config) {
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

        List<DripResource> selected = selected(config.get(RESOURCES));
        emitAccounts = selected.contains(DripResource.ACCOUNTS);
        selected.remove(DripResource.ACCOUNTS);
        views = List.copyOf(selected);
        discoverAccounts = emitAccounts || views.stream().anyMatch(view -> view.accountScoped);
        pageSize = range(config, PAGE_SIZE, 1, 1000);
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
                                "drip-v2-read-v1",
                                origin,
                                digest(token),
                                views.toString(),
                                Boolean.toString(emitAccounts),
                                Integer.toString(pageSize),
                                Integer.toString(maxRequests),
                                Integer.toString(maxBytes),
                                digest(Objects.toString(trustCertificate, ""))));
    }

    static OptionRule rules() {
        return OptionRule.builder()
                .required(TOKEN)
                .optional(
                        RESOURCES, ENDPOINT, TRUST, PAGE_SIZE, REQUESTS, ATTEMPTS, SPACING, TIMEOUT,
                        BYTES)
                .build();
    }

    String authorization() {
        return Credentials.basic(token, "", StandardCharsets.US_ASCII);
    }

    HttpUrl target(DripResource resource, String account, int page) {
        HttpUrl.Builder path = HttpUrl.get(origin).newBuilder().addPathSegment("v2");
        if (resource.accountScoped) {
            path.addPathSegment(account);
        }
        path.addPathSegment(resource.route);
        if (resource.paged) {
            path.addQueryParameter("page", Integer.toString(page));
        }
        if (resource.maximumRequestedSize > 0) {
            path.addQueryParameter("per_page", Integer.toString(resource.effectiveSize(pageSize)));
        }
        return path.build();
    }

    private static List<DripResource> selected(List<String> names) {
        List<DripResource> resources = new ArrayList<>();
        if (names == null || names.isEmpty() || names.size() > DripResource.values().length) {
            throw invalid(RESOURCES.key(), "expected a nonempty subset of Drip resources");
        }
        for (String name : names) {
            DripResource next = DripResource.of(name);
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
        return new IllegalArgumentException("Drip " + option + ": " + reason);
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
