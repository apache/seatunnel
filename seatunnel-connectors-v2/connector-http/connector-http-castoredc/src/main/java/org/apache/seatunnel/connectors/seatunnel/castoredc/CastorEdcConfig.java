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
package org.apache.seatunnel.connectors.seatunnel.castoredc;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;

import java.io.Serializable;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeParseException;
import java.util.Base64;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import static org.apache.seatunnel.connectors.seatunnel.castoredc.CastorEdcSourceOptions.AUDIT_PAGE_SIZE;
import static org.apache.seatunnel.connectors.seatunnel.castoredc.CastorEdcSourceOptions.CLIENT_ID;
import static org.apache.seatunnel.connectors.seatunnel.castoredc.CastorEdcSourceOptions.CLIENT_SECRET;
import static org.apache.seatunnel.connectors.seatunnel.castoredc.CastorEdcSourceOptions.ENDPOINT;
import static org.apache.seatunnel.connectors.seatunnel.castoredc.CastorEdcSourceOptions.END_DATE;
import static org.apache.seatunnel.connectors.seatunnel.castoredc.CastorEdcSourceOptions.INTERVAL;
import static org.apache.seatunnel.connectors.seatunnel.castoredc.CastorEdcSourceOptions.MAX_ATTEMPTS;
import static org.apache.seatunnel.connectors.seatunnel.castoredc.CastorEdcSourceOptions.MAX_BYTES;
import static org.apache.seatunnel.connectors.seatunnel.castoredc.CastorEdcSourceOptions.MAX_REQUESTS;
import static org.apache.seatunnel.connectors.seatunnel.castoredc.CastorEdcSourceOptions.MAX_STUDIES;
import static org.apache.seatunnel.connectors.seatunnel.castoredc.CastorEdcSourceOptions.REGION;
import static org.apache.seatunnel.connectors.seatunnel.castoredc.CastorEdcSourceOptions.RESOURCES;
import static org.apache.seatunnel.connectors.seatunnel.castoredc.CastorEdcSourceOptions.START_DATE;
import static org.apache.seatunnel.connectors.seatunnel.castoredc.CastorEdcSourceOptions.TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.castoredc.CastorEdcSourceOptions.TIME_ZONE;
import static org.apache.seatunnel.connectors.seatunnel.castoredc.CastorEdcSourceOptions.TRUST_CERTIFICATE;

/**
 * Validates Castor EDC resource selection and transport bounds.
 *
 * <p>Only a scope fingerprint is needed in checkpoint state.
 */
final class CastorEdcConfig implements Serializable {
    private static final long serialVersionUID = 1L;

    private static final Map<String, String> REGION_HOSTS =
            Map.of("uk", "uk", "eu", "data", "nl", "data", "us", "us", "au", "au");

    final String clientId;
    final String clientSecret;
    final Instant start;
    final Instant end;
    final ZoneId timezone;
    final List<CastorEdcResource> resources;
    /**
     * Ordered reads with mandatory study discovery before study-scoped requests.
     *
     * <p>Selected study output can be filtered by creation time without hiding parent studies.
     */
    final List<CastorEdcResource> plan;

    final Integer auditPageSize;
    final int interval;
    final int maxStudies;
    final int maxRequests;
    final int attempts;
    final int timeout;
    final int maxBytes;
    final String origin;
    final String trustCertificate;
    final String scope;
    final boolean discoverStudies;

    CastorEdcConfig(ReadonlyConfig options) {
        clientId = credential(options, CLIENT_ID);
        clientSecret = credential(options, CLIENT_SECRET);
        List<String> selected = options.get(RESOURCES);
        if (selected == null
                || selected.isEmpty()
                || selected.size() > CastorEdcResource.values().length) {
            throw invalid("resources", "choose at least one supported resource");
        }
        EnumSet<CastorEdcResource> unique = EnumSet.noneOf(CastorEdcResource.class);
        for (String name : selected) {
            if (!unique.add(CastorEdcResource.from(name))) {
                throw invalid("resources", "choose each resource only once");
            }
        }
        resources = List.copyOf(unique);
        discoverStudies = resources.stream().anyMatch(resource -> resource.child);
        if (discoverStudies) {
            unique.add(CastorEdcResource.STUDY);
        }
        plan = List.copyOf(unique);
        String region = options.get(REGION);
        if (region == null || !REGION_HOSTS.containsKey(region)) {
            throw invalid("url_region", "expected uk, eu, nl, us or au");
        }
        start = date(options.get(START_DATE), "start_date");
        end = date(options.get(END_DATE), "end_date");
        if (start == null && resources.contains(CastorEdcResource.AUDIT_TRIAL)) {
            throw invalid("start_date", "is required for audit_trial");
        }
        if (start != null && end != null && !end.isAfter(start)) {
            throw invalid("end_date", "must be later than start_date");
        }
        try {
            timezone = ZoneId.of(options.get(TIME_ZONE));
        } catch (DateTimeException | NullPointerException invalid) {
            throw invalid("legacy_timezone", "expected an IANA zone or UTC offset");
        }
        auditPageSize = options.get(AUDIT_PAGE_SIZE);
        if (auditPageSize != null && (auditPageSize < 1 || auditPageSize > 1000)) {
            throw invalid("audit_page_size", "expected 1 to 1000");
        }
        interval = range(options, INTERVAL, 1000, 60000);
        maxStudies = range(options, MAX_STUDIES, 1, 50000);
        maxRequests = range(options, MAX_REQUESTS, 1, 1000000);
        attempts = range(options, MAX_ATTEMPTS, 1, 10);
        timeout = range(options, TIMEOUT, 100, 650000);
        maxBytes = range(options, MAX_BYTES, 1024, 64 * 1024 * 1024);
        String endpoint = options.get(ENDPOINT);
        trustCertificate = options.get(TRUST_CERTIFICATE);
        if ((endpoint == null) != (trustCertificate == null)
                || (trustCertificate != null && trustCertificate.isBlank())) {
            throw invalid("endpoint", "custom HTTPS requires trust_certificate");
        }
        origin =
                endpoint == null
                        ? "https://" + REGION_HOSTS.get(region) + ".castoredc.com"
                        : httpsOrigin(endpoint);
        scope =
                digest(
                        String.join(
                                "\n",
                                digest(clientId),
                                digest(clientSecret),
                                region,
                                resources.toString(),
                                origin,
                                timezone.getId(),
                                Objects.toString(start, ""),
                                Objects.toString(end, ""),
                                Objects.toString(auditPageSize, ""),
                                Integer.toString(maxStudies),
                                Integer.toString(maxBytes),
                                Integer.toString(maxRequests),
                                Objects.toString(trustCertificate, "")));
    }

    Instant cutoff() {
        if (end == null && start != null) {
            Instant now = Instant.now();
            if (!now.isAfter(start)) {
                throw invalid("start_date", "must precede the captured cutoff");
            }
            return now;
        }
        return end;
    }

    private static String credential(ReadonlyConfig options, Option<String> setting) {
        String value = options.get(setting);
        if (value == null
                || value.isEmpty()
                || value.length() > 4096
                || value.chars().anyMatch(character -> character < 33 || character > 126)) {
            throw invalid(setting.key(), "expected a nonempty credential without whitespace");
        }
        return value;
    }

    private static Instant date(String value, String key) {
        if (value == null) {
            return null;
        }
        try {
            Instant parsed = OffsetDateTime.parse(value).toInstant();
            if (parsed.isAfter(Instant.parse("0001-01-03T00:00:00Z"))
                    && parsed.isBefore(Instant.parse("9999-12-29T00:00:00Z"))) {
                return parsed;
            }
        } catch (DateTimeParseException ignored) {
            // Invalid option values must not enter diagnostic text.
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
        return new IllegalArgumentException("Castor EDC option " + key + ": " + message);
    }
}
