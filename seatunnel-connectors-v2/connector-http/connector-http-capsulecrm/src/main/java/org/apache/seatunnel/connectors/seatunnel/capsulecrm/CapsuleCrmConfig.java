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
package org.apache.seatunnel.connectors.seatunnel.capsulecrm;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;

import java.io.Serializable;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.time.temporal.ChronoUnit;
import java.util.Base64;
import java.util.EnumSet;
import java.util.List;
import java.util.Objects;

import static org.apache.seatunnel.connectors.seatunnel.capsulecrm.CapsuleCrmSourceOptions.ENDPOINT;
import static org.apache.seatunnel.connectors.seatunnel.capsulecrm.CapsuleCrmSourceOptions.END_DATE;
import static org.apache.seatunnel.connectors.seatunnel.capsulecrm.CapsuleCrmSourceOptions.ENTITY;
import static org.apache.seatunnel.connectors.seatunnel.capsulecrm.CapsuleCrmSourceOptions.MAX_ATTEMPTS;
import static org.apache.seatunnel.connectors.seatunnel.capsulecrm.CapsuleCrmSourceOptions.MAX_BYTES;
import static org.apache.seatunnel.connectors.seatunnel.capsulecrm.CapsuleCrmSourceOptions.MAX_PARENTS;
import static org.apache.seatunnel.connectors.seatunnel.capsulecrm.CapsuleCrmSourceOptions.MAX_REQUESTS;
import static org.apache.seatunnel.connectors.seatunnel.capsulecrm.CapsuleCrmSourceOptions.PAGE_SIZE;
import static org.apache.seatunnel.connectors.seatunnel.capsulecrm.CapsuleCrmSourceOptions.RESOURCES;
import static org.apache.seatunnel.connectors.seatunnel.capsulecrm.CapsuleCrmSourceOptions.START_DATE;
import static org.apache.seatunnel.connectors.seatunnel.capsulecrm.CapsuleCrmSourceOptions.TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.capsulecrm.CapsuleCrmSourceOptions.TOKEN;
import static org.apache.seatunnel.connectors.seatunnel.capsulecrm.CapsuleCrmSourceOptions.TRUST_CERTIFICATE;

/**
 * Validates Capsule CRM resource selection and transport bounds.
 *
 * <p>Only a scope fingerprint is needed in checkpoint state.
 */
final class CapsuleCrmConfig implements Serializable {
    private static final long serialVersionUID = 1L;

    final String token;
    final String entity;
    final Instant start;
    final Instant end;
    final int pageSize;
    final List<CapsuleCrmResource> resources;
    /**
     * Ordered reads with implicit organisation discovery.
     *
     * <p>Output selection remains independent of the party query required to address employee
     * routes.
     */
    final List<CapsuleCrmResource> plan;

    final int maxParents;
    final int maxRequests;
    final int attempts;
    final int timeout;
    final int maxBytes;
    final String origin;
    final String trustCertificate;
    final String scope;
    final boolean discoverParents;

    CapsuleCrmConfig(ReadonlyConfig options) {
        token = options.get(TOKEN);
        if (token == null
                || token.isEmpty()
                || token.length() > 4096
                || token.chars().anyMatch(value -> value < 33 || value > 126)) {
            throw invalid(
                    "token", "expected a token without a prefix, spaces or control characters");
        }
        List<String> selected = options.get(RESOURCES);
        if (selected == null
                || selected.isEmpty()
                || selected.size() > CapsuleCrmResource.values().length) {
            throw invalid("resources", "choose at least one supported resource");
        }
        entity = options.get(ENTITY);
        if (entity == null || !List.of("parties", "opportunities", "kases").contains(entity)) {
            throw invalid("entity", "expected parties, opportunities or kases");
        }
        start = date(options.get(START_DATE), "start_date");
        end = date(options.get(END_DATE), "end_date");
        if (start != null && end != null && !end.isAfter(start)) {
            throw invalid("end_date", "must be later than start_date");
        }
        EnumSet<CapsuleCrmResource> unique = EnumSet.noneOf(CapsuleCrmResource.class);
        for (String name : selected) {
            if (!unique.add(CapsuleCrmResource.from(name))) {
                throw invalid("resources", "choose each resource only once");
            }
        }
        resources = List.copyOf(unique);
        discoverParents = resources.contains(CapsuleCrmResource.EMPLOYEES);
        if (discoverParents) {
            unique.add(CapsuleCrmResource.PARTIES);
        }
        if ((start != null || end != null)
                && !resources.contains(CapsuleCrmResource.OPPORTUNITIES)) {
            throw invalid("start_date / end_date", "date filters apply only to opportunities");
        }
        plan = List.copyOf(unique);
        pageSize = range(options, PAGE_SIZE, 1, 100);
        maxParents = range(options, MAX_PARENTS, 1, 50000);
        maxRequests = range(options, MAX_REQUESTS, 1, 1000000);
        attempts = range(options, MAX_ATTEMPTS, 1, 10);
        timeout = range(options, TIMEOUT, 100, 3700000);
        maxBytes = range(options, MAX_BYTES, 1024, 64 * 1024 * 1024);
        String endpoint = options.get(ENDPOINT);
        trustCertificate = options.get(TRUST_CERTIFICATE);
        if ((endpoint == null) != (trustCertificate == null)
                || (trustCertificate != null && trustCertificate.isBlank())) {
            throw invalid("endpoint", "custom HTTPS requires trust_certificate");
        }
        origin = endpoint == null ? "https://api.capsulecrm.com" : httpsOrigin(endpoint);
        scope =
                digest(
                        String.join(
                                "\n",
                                digest(token),
                                entity,
                                Objects.toString(start, ""),
                                Objects.toString(end, ""),
                                Integer.toString(pageSize),
                                Integer.toString(maxParents),
                                Integer.toString(maxRequests),
                                Integer.toString(maxBytes),
                                resources.toString(),
                                origin,
                                Objects.toString(trustCertificate, "")));
    }

    Instant cutoff() {
        return end == null && start != null ? Instant.now() : end;
    }

    String since() {
        // The API filters strictly after since. Overlap one whole second, then filter precisely.
        return start == null
                ? null
                : start.truncatedTo(ChronoUnit.SECONDS).minusSeconds(1).toString();
    }

    private static Instant date(String value, String key) {
        if (value == null) {
            return null;
        }
        try {
            OffsetDateTime parsed = OffsetDateTime.parse(value);
            Instant instant = parsed.toInstant();
            if (instant.isAfter(Instant.parse("0001-01-01T00:00:00Z"))
                    && instant.isBefore(Instant.parse("9999-12-31T00:00:00Z"))) {
                return instant;
            }
        } catch (DateTimeParseException ignored) {
            // Do not copy a submitted configuration value into errors.
        }
        throw invalid(key, "expected an ISO-8601 timestamp with a UTC offset");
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
        return new IllegalArgumentException("Capsule CRM option " + key + ": " + message);
    }
}
