/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.seatunnel.connectors.seatunnel.pipedrive;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.configuration.util.ConfigValidator;

import java.io.Serializable;
import java.net.URI;
import java.net.URISyntaxException;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;

import static org.apache.seatunnel.connectors.seatunnel.pipedrive.PipedriveSourceOptions.ALLOW_INSECURE_HTTP;
import static org.apache.seatunnel.connectors.seatunnel.pipedrive.PipedriveSourceOptions.BASE_URL;
import static org.apache.seatunnel.connectors.seatunnel.pipedrive.PipedriveSourceOptions.PAGE_SIZE;
import static org.apache.seatunnel.connectors.seatunnel.pipedrive.PipedriveSourceOptions.REQUEST_TIMEOUT_MS;
import static org.apache.seatunnel.connectors.seatunnel.pipedrive.PipedriveSourceOptions.RETRY;
import static org.apache.seatunnel.connectors.seatunnel.pipedrive.PipedriveSourceOptions.RETRY_BACKOFF_MS;
import static org.apache.seatunnel.connectors.seatunnel.pipedrive.PipedriveSourceOptions.TOKEN;
import static org.apache.seatunnel.connectors.seatunnel.pipedrive.PipedriveSourceOptions.UPDATED_SINCE;
import static org.apache.seatunnel.connectors.seatunnel.pipedrive.PipedriveSourceOptions.UPDATED_UNTIL;

/**
 * Validated bounded Deals v2 request configuration. Validation precedes client creation;
 * credentials are retained only for request headers and must never be included in diagnostics or
 * URI parameters.
 */
final class PipedriveConfig implements Serializable {
    final String token;
    final URI dealsUri;
    final int pageSize;
    final int retry;
    final int backoffMs;
    final int timeoutMs;
    final String updatedSince;
    final String updatedUntil;

    PipedriveConfig(ReadonlyConfig config) {
        ConfigValidator.of(config).validate(new PipedriveSourceFactory().optionRule());
        token = config.get(TOKEN);
        // Reject whitespace/control characters before the token can reach an HTTP header.
        if (token.isEmpty() || !token.chars().allMatch(c -> c >= 33 && c <= 126)) {
            throw new IllegalArgumentException(
                    "Pipedrive token must be nonempty printable ASCII without whitespace");
        }
        try {
            URI uri = new URI(config.get(BASE_URL));
            if ("http".equals(uri.getScheme()) && !config.get(ALLOW_INSECURE_HTTP)) {
                throw new IllegalArgumentException(
                        "Pipedrive base_url requires HTTPS; allow_insecure_http is for isolated fixtures only");
            }
            if ((!"https".equals(uri.getScheme()) && !"http".equals(uri.getScheme()))
                    || uri.getHost() == null
                    || uri.getRawUserInfo() != null
                    || uri.getRawQuery() != null
                    || uri.getRawFragment() != null
                    || (uri.getPort() != -1 && (uri.getPort() < 1 || uri.getPort() > 65535))
                    || (!"/api/v2".equals(uri.getRawPath())
                            && !"/api/v2/".equals(uri.getRawPath()))) {
                throw new IllegalArgumentException(
                        "Pipedrive base_url must be a trusted HTTP(S) root ending in /api/v2 without credentials, query or fragment");
            }
            dealsUri =
                    new URI(
                            uri.getScheme(),
                            null,
                            uri.getHost(),
                            uri.getPort(),
                            "/api/v2/deals",
                            null,
                            null);
        } catch (URISyntaxException e) {
            throw new IllegalArgumentException("Pipedrive base_url is not a valid API root");
        }
        pageSize = range(config.get(PAGE_SIZE), 1, 500, PAGE_SIZE.key());
        retry = range(config.get(RETRY), 0, 10, RETRY.key());
        backoffMs = range(config.get(RETRY_BACKOFF_MS), 1, 60000, RETRY_BACKOFF_MS.key());
        timeoutMs = range(config.get(REQUEST_TIMEOUT_MS), 1, 300000, REQUEST_TIMEOUT_MS.key());
        OffsetDateTime since = timestamp(config, UPDATED_SINCE);
        OffsetDateTime until = timestamp(config, UPDATED_UNTIL);
        if (since != null && until != null && !since.toInstant().isBefore(until.toInstant())) {
            throw new IllegalArgumentException(
                    "Pipedrive updated_since must precede updated_until");
        }
        updatedSince = config.getOptional(UPDATED_SINCE).orElse(null);
        updatedUntil = config.getOptional(UPDATED_UNTIL).orElse(null);
    }

    private static OffsetDateTime timestamp(ReadonlyConfig config, Option<String> option) {
        if (!config.getOptional(option).isPresent()) {
            return null;
        }
        String value = config.get(option);
        try {
            // Require seconds and an offset, as specified by RFC3339.
            if (!value.matches(
                    "[0-9]{4}-[0-9]{2}-[0-9]{2}[Tt][0-9]{2}:[0-9]{2}:[0-9]{2}(\\.[0-9]+)?([Zz]|[+-][0-9]{2}:[0-9]{2})")) {
                throw new DateTimeParseException("Invalid timestamp", "", 0);
            }
            return OffsetDateTime.parse(value);
        } catch (DateTimeParseException e) {
            throw new IllegalArgumentException(
                    "Pipedrive "
                            + option.key()
                            + " must be an RFC3339 timestamp with an explicit offset");
        }
    }

    private static int range(int value, int min, int max, String option) {
        if (value < min || value > max) {
            throw new IllegalArgumentException(
                    "Pipedrive " + option + " must be between " + min + " and " + max);
        }
        return value;
    }
}
