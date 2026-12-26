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

package org.apache.seatunnel.connectors.seatunnel.commercetools;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;

import java.io.Serializable;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.regex.Pattern;

import static org.apache.seatunnel.connectors.seatunnel.commercetools.CommercetoolsSourceOptions.CLIENT_ID;
import static org.apache.seatunnel.connectors.seatunnel.commercetools.CommercetoolsSourceOptions.CLIENT_SECRET;
import static org.apache.seatunnel.connectors.seatunnel.commercetools.CommercetoolsSourceOptions.CONNECT_TIMEOUT_MS;
import static org.apache.seatunnel.connectors.seatunnel.commercetools.CommercetoolsSourceOptions.END_DATE;
import static org.apache.seatunnel.connectors.seatunnel.commercetools.CommercetoolsSourceOptions.HOST;
import static org.apache.seatunnel.connectors.seatunnel.commercetools.CommercetoolsSourceOptions.MAX_ATTEMPTS;
import static org.apache.seatunnel.connectors.seatunnel.commercetools.CommercetoolsSourceOptions.MAX_PAGES;
import static org.apache.seatunnel.connectors.seatunnel.commercetools.CommercetoolsSourceOptions.MAX_RESPONSE_BYTES;
import static org.apache.seatunnel.connectors.seatunnel.commercetools.CommercetoolsSourceOptions.PAGE_SIZE;
import static org.apache.seatunnel.connectors.seatunnel.commercetools.CommercetoolsSourceOptions.PROJECT_KEY;
import static org.apache.seatunnel.connectors.seatunnel.commercetools.CommercetoolsSourceOptions.READ_TIMEOUT_MS;
import static org.apache.seatunnel.connectors.seatunnel.commercetools.CommercetoolsSourceOptions.REGION;
import static org.apache.seatunnel.connectors.seatunnel.commercetools.CommercetoolsSourceOptions.REQUEST_DEADLINE_MS;
import static org.apache.seatunnel.connectors.seatunnel.commercetools.CommercetoolsSourceOptions.RESOURCE;
import static org.apache.seatunnel.connectors.seatunnel.commercetools.CommercetoolsSourceOptions.SCOPE;
import static org.apache.seatunnel.connectors.seatunnel.commercetools.CommercetoolsSourceOptions.START_DATE;
import static org.apache.seatunnel.connectors.seatunnel.commercetools.CommercetoolsSourceOptions.TLS_TRUST_CERTIFICATE;

/**
 * Validates deployment, OAuth scope, selected collection and the configured read window.
 *
 * <p>Only provider-published region pairs can receive this source's credentials or data requests.
 */
final class CommercetoolsConfig implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final Pattern PROJECT = Pattern.compile("[A-Za-z0-9_-]{2,256}");
    private static final Pattern ID = Pattern.compile("[A-Za-z0-9_-]{1,512}");
    private static final Pattern DATE = Pattern.compile("[0-9]{4}-[0-9]{2}-[0-9]{2}");
    private static final Instant MIN = Instant.parse("0001-01-01T00:00:00Z");
    private static final Instant MAX = Instant.parse("9999-12-31T23:59:59.999Z");
    private static final String TIME_PREDICATE =
            "lastModifiedAt >= :start and lastModifiedAt <= :end";

    final Resource resource;
    final String apiHost;
    final String authHost;
    final String projectKey;
    final String clientId;
    final String clientSecret;
    final String effectiveScope;
    final Instant lower;
    final Instant end;
    final int pageSize;
    final int maxPages;
    final int connectTimeout;
    final int readTimeout;
    final int deadlineMs;
    final int maxAttempts;
    final int maxBytes;
    final String trustCertificate;
    final String scope;

    CommercetoolsConfig(ReadonlyConfig options) {
        resource = Resource.of(options.get(RESOURCE));
        Region region = Region.of(options.get(REGION), options.getOptional(HOST).orElse(null));
        apiHost = region.apiHost;
        authHost = region.authHost;
        projectKey = options.get(PROJECT_KEY);
        if (projectKey == null || !PROJECT.matcher(projectKey).matches()) {
            throw invalid("project_key must be a single commercetools project key");
        }
        clientId = credential(options, CLIENT_ID);
        clientSecret = credential(options, CLIENT_SECRET);
        if (clientId.indexOf(':') >= 0) {
            throw invalid("client_id may not contain a colon");
        }
        effectiveScope = options.getOptional(SCOPE).orElse(resource.readScope + ":" + projectKey);
        if (!resource.scopeAllowed(projectKey, effectiveScope)) {
            throw invalid("scope must be an allowed scope for the selected resource and project");
        }
        lower = date(options, START_DATE);
        end = date(options, END_DATE);
        if (lower == null) {
            throw invalid("start_date is required");
        }
        if (end != null && end.isBefore(lower)) {
            throw invalid("end_date precedes start_date");
        }
        pageSize = number(options, PAGE_SIZE, 1, 500);
        maxPages = number(options, MAX_PAGES, 1, 100000);
        connectTimeout = number(options, CONNECT_TIMEOUT_MS, 1, 120000);
        readTimeout = number(options, READ_TIMEOUT_MS, 1, 300000);
        deadlineMs = number(options, REQUEST_DEADLINE_MS, 1, 300000);
        maxAttempts = number(options, MAX_ATTEMPTS, 1, 10);
        maxBytes = number(options, MAX_RESPONSE_BYTES, 1024, 32 * 1024 * 1024);
        trustCertificate =
                options.getOptional(TLS_TRUST_CERTIFICATE)
                        .map(CommercetoolsConfig::certificate)
                        .orElse(null);
        scope =
                CommercetoolsJson.fingerprint(
                        List.of(
                                apiHost,
                                authHost,
                                projectKey,
                                resource.id,
                                clientId,
                                clientSecret,
                                effectiveScope,
                                lower.toString(),
                                end == null ? "" : end.toString(),
                                Integer.toString(pageSize),
                                Integer.toString(maxPages)));
    }

    /**
     * Constructs a first or subsequent resource target using typed predicate input variables.
     *
     * <p>The provider sorts immutable IDs, so the last ID is sufficient to continue even when many
     * records have identical modification timestamps.
     */
    String target(Instant upper, String afterId) {
        String predicate = afterId == null ? TIME_PREDICATE : TIME_PREDICATE + " and id > :lastId";
        String base =
                "/"
                        + encode(projectKey)
                        + "/"
                        + resource.path
                        + "?sort="
                        + encode("id asc")
                        + "&limit="
                        + pageSize
                        + "&withTotal=false&where="
                        + encode(predicate)
                        + "&var.start="
                        + encode(lower.toString())
                        + "&var.end="
                        + encode(upper.toString());
        return afterId == null ? base : base + "&var.lastId=" + encode(afterId);
    }

    static boolean validId(String id) {
        return id != null && ID.matcher(id).matches();
    }

    static String encode(String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8)
                .replace("+", "%20")
                .replace("*", "%2A")
                .replace("%7E", "~");
    }

    private static String credential(ReadonlyConfig options, Option<String> option) {
        String value = options.get(option);
        if (value == null
                || value.isEmpty()
                || value.length() > 4096
                || !value.chars().allMatch(ch -> ch >= 33 && ch <= 126)) {
            throw invalid(option.key() + " must be a nonblank visible ASCII OAuth credential");
        }
        return value;
    }

    private static Instant date(ReadonlyConfig options, Option<String> option) {
        String value = options.getOptional(option).orElse(null);
        if (value == null) {
            return null;
        }
        try {
            Instant instant =
                    DATE.matcher(value).matches()
                            ? LocalDate.parse(value).atStartOfDay().toInstant(ZoneOffset.UTC)
                            : OffsetDateTime.parse(value).toInstant();
            if (instant.getNano() % 1_000_000 == 0
                    && !instant.isBefore(MIN)
                    && !instant.isAfter(MAX)) {
                return instant;
            }
        } catch (DateTimeException ignored) {
            // Settings may be templated, so only the key is safe to include.
        }
        throw invalid(
                option.key() + " must be an ISO date or offset timestamp at millisecond precision");
    }

    private static String certificate(String value) {
        try {
            if (Path.of(value).isAbsolute()) {
                return value;
            }
        } catch (InvalidPathException ignored) {
            // Paths supplied by the job may contain private filesystem names.
        }
        throw invalid("tls_trust_certificate must be an absolute path");
    }

    private static int number(ReadonlyConfig options, Option<Integer> option, int min, int max) {
        int value = options.get(option);
        if (value < min || value > max) {
            throw invalid(option.key() + " is outside the permitted range");
        }
        return value;
    }

    private static IllegalArgumentException invalid(String reason) {
        return new IllegalArgumentException("Commercetools source: " + reason);
    }

    /**
     * Pairs each original list with its exact route and default read permission.
     *
     * <p>Alternate scopes are accepted only for the configured project and matching resource.
     */
    enum Resource {
        CUSTOMERS("customers", "customers", "view_customers", null),
        DISCOUNT_CODES("discount_codes", "discount-codes", "view_discount_codes", "view_orders"),
        ORDERS("orders", "orders", "view_orders", null),
        PAYMENTS("payments", "payments", "view_payments", null),
        PRODUCTS("products", "products", "view_products", "view_published_products");

        final String id;
        final String path;
        final String readScope;
        private final String alternate;

        Resource(String id, String path, String readScope, String alternate) {
            this.id = id;
            this.path = path;
            this.readScope = readScope;
            this.alternate = alternate;
        }

        boolean scopeAllowed(String project, String scope) {
            return scope.equals(readScope + ":" + project)
                    || scope.equals("manage_project:" + project)
                    || alternate != null && scope.equals(alternate + ":" + project);
        }

        static Resource of(String value) {
            for (Resource resource : values()) {
                if (resource.id.equals(value)) {
                    return resource;
                }
            }
            throw invalid("resource must name a supported collection");
        }
    }

    /**
     * Holds the fixed API and authorization pair for a documented deployment region.
     *
     * <p>The optional legacy host option selects only the matching cloud for that region.
     */
    enum Region {
        IOWA("us-central1", "gcp"),
        OHIO("us-east-2", "aws"),
        BELGIUM("europe-west1", "gcp"),
        FRANKFURT("eu-central-1", "aws"),
        SYDNEY("australia-southeast1", "gcp");

        private final String shortName;
        private final String cloud;
        private final String name;
        final String apiHost;
        final String authHost;

        Region(String shortName, String cloud) {
            this.shortName = shortName;
            this.cloud = cloud;
            name = shortName + "." + cloud;
            apiHost = "api." + name + ".commercetools.com";
            authHost = "auth." + name + ".commercetools.com";
        }

        static Region of(String region, String host) {
            for (Region value : values()) {
                if (value.name.equals(region) && (host == null || value.cloud.equals(host))
                        || value.shortName.equals(region) && value.cloud.equals(host)) {
                    return value;
                }
            }
            throw invalid(
                    "region and host must select a supported regional API and authorization pair");
        }
    }
}
