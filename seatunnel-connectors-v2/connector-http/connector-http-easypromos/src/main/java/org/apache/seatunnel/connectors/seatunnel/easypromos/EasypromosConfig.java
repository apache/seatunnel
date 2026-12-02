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

package org.apache.seatunnel.connectors.seatunnel.easypromos;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;

import java.io.Serializable;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.util.List;

import static org.apache.seatunnel.connectors.seatunnel.easypromos.EasypromosSourceOptions.CONNECT_TIMEOUT_MS;
import static org.apache.seatunnel.connectors.seatunnel.easypromos.EasypromosSourceOptions.MAX_ATTEMPTS;
import static org.apache.seatunnel.connectors.seatunnel.easypromos.EasypromosSourceOptions.MAX_PAGES;
import static org.apache.seatunnel.connectors.seatunnel.easypromos.EasypromosSourceOptions.MAX_RESPONSE_BYTES;
import static org.apache.seatunnel.connectors.seatunnel.easypromos.EasypromosSourceOptions.READ_TIMEOUT_MS;
import static org.apache.seatunnel.connectors.seatunnel.easypromos.EasypromosSourceOptions.REQUEST_DEADLINE_MS;
import static org.apache.seatunnel.connectors.seatunnel.easypromos.EasypromosSourceOptions.RESOURCE;
import static org.apache.seatunnel.connectors.seatunnel.easypromos.EasypromosSourceOptions.TLS_TRUST_CERTIFICATE;
import static org.apache.seatunnel.connectors.seatunnel.easypromos.EasypromosSourceOptions.TOKEN;

/**
 * Validates a collection and scopes each request to the fixed provider API.
 *
 * <p>Promotion identifiers and cursor values are numeric path and query parameters.
 */
final class EasypromosConfig implements Serializable {
    private static final long serialVersionUID = 1L;

    final String host = "api.easypromosapp.com";
    final String token;
    final Resource resource;
    final int maxPages;
    final int connectTimeout;
    final int readTimeout;
    final int deadlineMs;
    final int maxAttempts;
    final int maxBytes;
    final String trustCertificate;
    final String scope;

    EasypromosConfig(ReadonlyConfig options) {
        token = options.get(TOKEN);
        if (token == null
                || token.isEmpty()
                || token.length() > 4096
                || !token.chars().allMatch(value -> value >= 33 && value <= 126)) {
            throw invalid("token must be a nonblank visible ASCII access token");
        }
        resource = Resource.of(options.get(RESOURCE));
        maxPages = number(options, MAX_PAGES, 1, 100000);
        connectTimeout = number(options, CONNECT_TIMEOUT_MS, 1, 120000);
        readTimeout = number(options, READ_TIMEOUT_MS, 1, 300000);
        deadlineMs = number(options, REQUEST_DEADLINE_MS, 1, 300000);
        maxAttempts = number(options, MAX_ATTEMPTS, 1, 10);
        maxBytes = number(options, MAX_RESPONSE_BYTES, 1024, 32 * 1024 * 1024);
        trustCertificate =
                options.getOptional(TLS_TRUST_CERTIFICATE)
                        .map(EasypromosConfig::certificate)
                        .orElse(null);
        scope = EasypromosJson.fingerprint(List.of(token, resource.id));
    }

    static String target(Resource resource, int promotion, int cursor) {
        String path = "/v2/" + resource.path;
        if (resource.child) {
            path += "/" + promotion;
        }
        return cursor == 0 ? path : path + "?next_cursor=" + cursor;
    }

    private static String certificate(String value) {
        try {
            if (Path.of(value).isAbsolute()) {
                return value;
            }
        } catch (InvalidPathException ignored) {
            // Keep the configured path out of error messages.
        }
        throw invalid("tls_trust_certificate must be an absolute path");
    }

    private static int number(ReadonlyConfig options, Option<Integer> option, int min, int max) {
        Integer value = options.get(option);
        if (value == null || value < min || value > max) {
            throw invalid(option.key() + " is outside the permitted range");
        }
        return value;
    }

    static IllegalArgumentException invalid(String reason) {
        return new IllegalArgumentException("Easypromos source: " + reason);
    }

    /**
     * Declares each native collection and its promotion traversal requirement.
     *
     * <p>The rankings path is singular and returns the default overall ranking as an array.
     */
    enum Resource {
        PROMOTIONS("promotions", "promotions", false),
        ORGANIZING_BRANDS("organizing_brands", "organizing_brands", false),
        STAGES("stages", "stages", true),
        USERS("users", "users", true),
        PARTICIPATIONS("participations", "participations", true),
        PRIZES("prizes", "prizes", true),
        RANKINGS("rankings", "ranking", true);

        final String id;
        final String path;
        final boolean child;

        Resource(String id, String path, boolean child) {
            this.id = id;
            this.path = path;
            this.child = child;
        }

        static Resource of(String value) {
            for (Resource resource : values()) {
                if (resource.id.equals(value)) {
                    return resource;
                }
            }
            throw invalid("resource is not a supported collection");
        }
    }
}
