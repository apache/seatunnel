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

package org.apache.seatunnel.connectors.seatunnel.gong.config;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.connectors.seatunnel.http.config.HttpParameter;
import org.apache.seatunnel.connectors.seatunnel.http.config.HttpRequestMethod;

import java.net.URI;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.Base64;
import java.util.HashMap;

/**
 * Builds the HTTP request parameters for the Gong calls endpoint: the calls URL, the Basic
 * Authorization header, query params (time window, optional workspace) and retry defaults.
 * Validates that credentials are not blank and that the time window is a valid ISO-8601 range.
 */
public class GongSourceParameter extends HttpParameter {

    private static String requireNonBlank(String value, String optionKey) {
        if (value == null || value.trim().isEmpty()) {
            throw new IllegalArgumentException(
                    String.format("Gong option '%s' must not be blank.", optionKey));
        }
        return value.trim();
    }

    private static Instant parseInstant(String value, String optionKey) {
        try {
            return Instant.parse(value);
        } catch (DateTimeParseException e) {
            try {
                return OffsetDateTime.parse(value).toInstant();
            } catch (DateTimeParseException e2) {
                throw new IllegalArgumentException(
                        String.format(
                                "Gong option '%s' must be an ISO-8601 date time.", optionKey));
            }
        }
    }

    /**
     * Builds the Gong request: calls URL, Basic Authorization header, query params and retry
     * defaults. The secret is only used to build the header and is never logged.
     */
    /**
     * Gong assigns a distinct HTTPS API base URL per company, so base_url is required and has
     * no default. Plain HTTP is accepted only for loopback hosts so tests can use a local mock
     * server; credentials must never be sent over HTTP to a remote host.
     */
    private static String validateBaseUrl(String baseUrl) {
        URI uri;
        try {
            uri = new URI(baseUrl.trim());
        } catch (URISyntaxException e) {
            throw new IllegalArgumentException(
                    "Gong option 'base_url' must be a valid company-specific HTTPS URL.", e);
        }
        String scheme = uri.getScheme();
        String host = uri.getHost();
        boolean loopback =
                "localhost".equals(host) || "127.0.0.1".equals(host) || "::1".equals(host);
        if (host == null
                || uri.getUserInfo() != null
                || uri.getQuery() != null
                || uri.getFragment() != null
                || !("https".equalsIgnoreCase(scheme)
                        || (loopback && "http".equalsIgnoreCase(scheme)))) {
            throw new IllegalArgumentException(
                    "Gong option 'base_url' must be the company-specific HTTPS Gong API base URL"
                            + " (for example https://<company>.api.gong.io).");
        }
        return baseUrl.trim();
    }

    /**
     * Builds the Gong request: calls URL, Basic Authorization header, query params and retry
     * defaults. The secret is only used to build the header and is never logged.
     */
    public void buildWithConfig(ReadonlyConfig config) {
        super.buildWithConfig(config);
        String accessKey = requireNonBlank(config.get(GongSourceOptions.ACCESS_KEY), "access_key");
        String accessKeySecret =
                requireNonBlank(
                        config.get(GongSourceOptions.ACCESS_KEY_SECRET), "access_key_secret");
        String fromDateTime =
                requireNonBlank(config.get(GongSourceOptions.FROM_DATE_TIME), "from_date_time");
        String toDateTime =
                requireNonBlank(config.get(GongSourceOptions.TO_DATE_TIME), "to_date_time");
        if (!parseInstant(fromDateTime, "from_date_time")
                .isBefore(parseInstant(toDateTime, "to_date_time"))) {
            throw new IllegalArgumentException(
                    "Gong option 'from_date_time' must be before 'to_date_time'.");
        }

        String base =
                validateBaseUrl(
                        requireNonBlank(config.get(GongSourceOptions.BASE_URL), "base_url"));
        if (base.endsWith("/")) {
            base = base.substring(0, base.length() - 1);
        }
        setUrl(base + "/v2/calls");
        setMethod(HttpRequestMethod.GET);

        if (headers == null) {
            headers = new HashMap<>();
        }
        String basic =
                Base64.getEncoder()
                        .encodeToString(
                                (accessKey + ":" + accessKeySecret)
                                        .getBytes(StandardCharsets.UTF_8));
        headers.put("Authorization", "Basic " + basic);

        params = new HashMap<>();
        params.put("fromDateTime", fromDateTime);
        params.put("toDateTime", toDateTime);
        config.getOptional(GongSourceOptions.WORKSPACE_ID)
                .ifPresent(v -> params.put("workspaceId", requireNonBlank(v, "workspace_id")));
        setKeepPageParamAsHttpParam(true);
        setJsonFiledMissedReturnNull(true);

        if (!config.getOptional(GongSourceOptions.RETRY).isPresent()) {
            setRetry(3);
        }
        setRetryBackoffMultiplierMillis(config.get(GongSourceOptions.RETRY_BACKOFF_MULTIPLIER_MS));
        setRetryBackoffMaxMillis(config.get(GongSourceOptions.RETRY_BACKOFF_MAX_MS));

        if (getRetryBackoffMultiplierMillis() < 0 || getRetryBackoffMaxMillis() < 0) {
            throw new IllegalArgumentException("Gong retry backoff values must not be negative.");
        }
    }
}
