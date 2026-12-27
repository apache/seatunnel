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

package org.apache.seatunnel.connectors.seatunnel.freshdesk;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.configuration.util.ConfigValidator;

import java.io.Serializable;
import java.net.URI;
import java.net.URISyntaxException;
import java.time.Instant;
import java.time.format.DateTimeParseException;

import static org.apache.seatunnel.connectors.seatunnel.freshdesk.FreshdeskSourceOptions.ALLOW_INSECURE_HTTP;
import static org.apache.seatunnel.connectors.seatunnel.freshdesk.FreshdeskSourceOptions.API_KEY;
import static org.apache.seatunnel.connectors.seatunnel.freshdesk.FreshdeskSourceOptions.BASE_URL;
import static org.apache.seatunnel.connectors.seatunnel.freshdesk.FreshdeskSourceOptions.PAGE_SIZE;
import static org.apache.seatunnel.connectors.seatunnel.freshdesk.FreshdeskSourceOptions.REQUEST_TIMEOUT_MS;
import static org.apache.seatunnel.connectors.seatunnel.freshdesk.FreshdeskSourceOptions.RETRY;
import static org.apache.seatunnel.connectors.seatunnel.freshdesk.FreshdeskSourceOptions.RETRY_BACKOFF_MS;
import static org.apache.seatunnel.connectors.seatunnel.freshdesk.FreshdeskSourceOptions.UPDATED_SINCE;

final class FreshdeskConfig implements Serializable {
    static final String TICKETS_PATH = "/api/v2/tickets";
    final URI ticketsUri;
    final String apiKey;
    final String updatedSince;
    final int pageSize;
    final int retries;
    final int backoffMs;
    final int timeoutMs;

    FreshdeskConfig(ReadonlyConfig config) {
        ConfigValidator.of(config).validate(new FreshdeskSourceFactory().optionRule());
        apiKey = config.get(API_KEY);
        if (!apiKey.matches("[!-~]+") || apiKey.indexOf(':') >= 0) {
            throw new IllegalArgumentException("Freshdesk token must be a nonempty API key");
        }
        try {
            updatedSince = Instant.parse(config.get(UPDATED_SINCE)).toString();
        } catch (DateTimeParseException e) {
            throw new IllegalArgumentException(
                    "Freshdesk updated_since must be an ISO-8601 timestamp");
        }
        try {
            URI origin = new URI(config.get(BASE_URL));
            boolean allowedScheme =
                    "https".equalsIgnoreCase(origin.getScheme())
                            || (config.get(ALLOW_INSECURE_HTTP)
                                    && "http".equalsIgnoreCase(origin.getScheme()));
            if (!allowedScheme
                    || origin.getHost() == null
                    || origin.getRawUserInfo() != null
                    || origin.getRawQuery() != null
                    || origin.getRawFragment() != null
                    || (!origin.getRawPath().isEmpty() && !"/".equals(origin.getRawPath()))
                    || origin.getPort() == 0
                    || origin.getPort() > 65535) {
                throw new IllegalArgumentException(
                        "Freshdesk base_url must be a trusted HTTPS account origin");
            }
            ticketsUri = origin.resolve(TICKETS_PATH);
        } catch (URISyntaxException e) {
            throw new IllegalArgumentException("Freshdesk base_url is not a valid account origin");
        }
        pageSize = range(config, PAGE_SIZE, 1, 100);
        retries = range(config, RETRY, 0, 10);
        backoffMs = range(config, RETRY_BACKOFF_MS, 1, 60000);
        timeoutMs = range(config, REQUEST_TIMEOUT_MS, 1, 300000);
    }

    private static int range(ReadonlyConfig config, Option<Integer> option, int min, int max) {
        int value = config.get(option);
        if (value < min || value > max) {
            throw new IllegalArgumentException(
                    "Freshdesk " + option.key() + " must be between " + min + " and " + max);
        }
        return value;
    }
}
