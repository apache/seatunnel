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
package org.apache.seatunnel.connectors.seatunnel.callrail;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.configuration.util.OptionRule;

import java.io.Serializable;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Base64;
import java.util.EnumSet;
import java.util.List;
import java.util.Objects;

import static org.apache.seatunnel.connectors.seatunnel.callrail.CallRailSourceOptions.ACCOUNT;
import static org.apache.seatunnel.connectors.seatunnel.callrail.CallRailSourceOptions.CALLS_PAGINATION;
import static org.apache.seatunnel.connectors.seatunnel.callrail.CallRailSourceOptions.ENDPOINT;
import static org.apache.seatunnel.connectors.seatunnel.callrail.CallRailSourceOptions.END_DATE;
import static org.apache.seatunnel.connectors.seatunnel.callrail.CallRailSourceOptions.MAX_ATTEMPTS;
import static org.apache.seatunnel.connectors.seatunnel.callrail.CallRailSourceOptions.MAX_BYTES;
import static org.apache.seatunnel.connectors.seatunnel.callrail.CallRailSourceOptions.MAX_PAGES;
import static org.apache.seatunnel.connectors.seatunnel.callrail.CallRailSourceOptions.MAX_REQUESTS;
import static org.apache.seatunnel.connectors.seatunnel.callrail.CallRailSourceOptions.PAGE_SIZE;
import static org.apache.seatunnel.connectors.seatunnel.callrail.CallRailSourceOptions.RESOURCES;
import static org.apache.seatunnel.connectors.seatunnel.callrail.CallRailSourceOptions.START_DATE;
import static org.apache.seatunnel.connectors.seatunnel.callrail.CallRailSourceOptions.TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.callrail.CallRailSourceOptions.TOKEN;
import static org.apache.seatunnel.connectors.seatunnel.callrail.CallRailSourceOptions.TRUST_CERTIFICATE;

/**
 * Validates the CallRail resource selection, read window and transport settings.
 *
 * <p>Only a scope fingerprint is needed in checkpoint state.
 */
final class CallRailConfig implements Serializable {
    private static final long serialVersionUID = 1L;

    final String token;
    final String accountId;
    final boolean relativeCalls;
    final Instant start;
    final Instant end;
    final List<CallRailResource> resources;
    final int pageSize;
    final int maxPages;
    final int maxRequests;
    final int attempts;
    final int timeout;
    final int maxBytes;
    final String origin;
    final String trustCertificate;
    final String scope;

    CallRailConfig(ReadonlyConfig options) {
        token = options.get(TOKEN);
        if (token == null
                || token.isEmpty()
                || token.length() > 4096
                || token.chars()
                        .anyMatch(
                                value ->
                                        value < 33
                                                || value > 126
                                                || value == '"'
                                                || value == '\\')) {
            throw invalid(
                    "token", "expected a token without a prefix, spaces or control characters");
        }
        accountId = options.get(ACCOUNT);
        if (accountId == null || !accountId.matches("[A-Za-z0-9]{1,128}")) {
            throw invalid("account_id", "expected a numeric or masked account identifier");
        }
        String paging = options.get(CALLS_PAGINATION);
        if (paging != null && !"relative".equals(paging) && !"offset".equals(paging)) {
            throw invalid("calls_pagination", "choose relative or offset");
        }
        relativeCalls = paging == null ? accountId.matches("[0-9]+") : "relative".equals(paging);
        List<String> selected = options.get(RESOURCES);
        if (selected == null
                || selected.isEmpty()
                || selected.size() > CallRailResource.values().length) {
            throw invalid("resources", "choose at least one supported resource");
        }
        EnumSet<CallRailResource> unique = EnumSet.noneOf(CallRailResource.class);
        List<CallRailResource> parsed = new ArrayList<>(selected.size());
        for (String name : selected) {
            CallRailResource resource = CallRailResource.from(name);
            if (!unique.add(resource)) {
                throw invalid("resources", "choose each resource only once");
            }
            parsed.add(resource);
        }
        resources = List.copyOf(parsed);
        start = date(options.get(START_DATE), START_DATE);
        String until = options.get(END_DATE);
        end = until == null ? null : date(until, END_DATE);
        if (!start.isBefore(end == null ? Instant.now() : end)) {
            throw invalid("start_date", "must be earlier than the scan end");
        }
        pageSize = range(options, PAGE_SIZE, 1, 250);
        maxPages = range(options, MAX_PAGES, 1, 10000);
        maxRequests = range(options, MAX_REQUESTS, 1, 1000000);
        attempts = range(options, MAX_ATTEMPTS, 1, 10);
        timeout = range(options, TIMEOUT, 100, 300000);
        maxBytes = range(options, MAX_BYTES, 1024, 64 * 1024 * 1024);
        String endpoint = options.get(ENDPOINT);
        trustCertificate = options.get(TRUST_CERTIFICATE);
        if ((endpoint == null) != (trustCertificate == null)
                || (trustCertificate != null && trustCertificate.isBlank())) {
            throw invalid("endpoint", "custom HTTPS requires trust_certificate");
        }
        origin = endpoint == null ? "https://api.callrail.com" : httpsOrigin(endpoint);
        scope =
                digest(
                        String.join(
                                "\n",
                                digest(token),
                                accountId,
                                resources.toString(),
                                start.toString(),
                                Objects.toString(end, ""),
                                String.valueOf(relativeCalls),
                                String.valueOf(pageSize),
                                origin,
                                Objects.toString(trustCertificate, "")));
    }

    /**
     * Freezes the upper bound once when creating the unassigned split.
     *
     * <p>All paged work and recovery use the same instant.
     */
    Instant scanEnd() {
        Instant upper = end == null ? Instant.now() : end;
        if (!start.isBefore(upper)) {
            throw invalid("start_date", "must be earlier than the scan end");
        }
        return upper;
    }

    private static Instant date(String text, Option<String> option) {
        try {
            if (text != null && text.length() == 10) {
                return LocalDate.parse(text).atStartOfDay(ZoneOffset.UTC).toInstant();
            }
            if (text != null && text.length() <= 48) {
                return OffsetDateTime.parse(text).toInstant();
            }
        } catch (DateTimeException invalid) {
            // Do not include the untrusted value in a configuration diagnostic.
        }
        throw invalid(option.key(), "expected an ISO date or RFC 3339 timestamp with a time zone");
    }

    static OptionRule rules() {
        return OptionRule.builder()
                .required(TOKEN, ACCOUNT, RESOURCES, START_DATE)
                .optional(
                        END_DATE,
                        CALLS_PAGINATION,
                        PAGE_SIZE,
                        MAX_PAGES,
                        MAX_REQUESTS,
                        MAX_ATTEMPTS,
                        TIMEOUT,
                        MAX_BYTES,
                        ENDPOINT,
                        TRUST_CERTIFICATE)
                .build();
    }

    private static String httpsOrigin(String value) {
        try {
            URI uri = URI.create(value);
            if ("https".equalsIgnoreCase(uri.getScheme())
                    && uri.getHost() != null
                    && uri.getRawUserInfo() == null
                    && uri.getRawQuery() == null
                    && uri.getRawFragment() == null
                    && (uri.getPort() == -1 || (uri.getPort() > 0 && uri.getPort() <= 65535))
                    && ("".equals(uri.getRawPath()) || "/".equals(uri.getRawPath()))) {
                return "https://" + uri.getRawAuthority();
            }
        } catch (IllegalArgumentException ignored) {
            // The invalid option value may contain secrets and must not enter diagnostics.
        }
        throw invalid("endpoint", "expected a bare HTTPS origin");
    }

    private static int range(ReadonlyConfig settings, Option<Integer> option, int min, int max) {
        int value = settings.get(option);
        if (value < min || value > max) {
            throw invalid(option.key(), "expected a value from " + min + " to " + max);
        }
        return value;
    }

    static String digest(String text) {
        return Base64.getUrlEncoder()
                .withoutPadding()
                .encodeToString(sha256().digest(text.getBytes(StandardCharsets.UTF_8)));
    }

    static MessageDigest sha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException unavailable) {
            throw new IllegalStateException("SHA-256 is unavailable");
        }
    }

    static IllegalArgumentException invalid(String key, String message) {
        return new IllegalArgumentException("CallRail option " + key + ": " + message);
    }
}
