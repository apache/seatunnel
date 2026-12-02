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

package org.apache.seatunnel.connectors.seatunnel.dropboxsign;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;

import java.io.Serializable;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDate;
import java.time.format.DateTimeParseException;
import java.util.List;

import static org.apache.seatunnel.connectors.seatunnel.dropboxsign.DropboxSignSourceOptions.CONNECT_TIMEOUT_MS;
import static org.apache.seatunnel.connectors.seatunnel.dropboxsign.DropboxSignSourceOptions.END_DATE;
import static org.apache.seatunnel.connectors.seatunnel.dropboxsign.DropboxSignSourceOptions.MAX_ATTEMPTS;
import static org.apache.seatunnel.connectors.seatunnel.dropboxsign.DropboxSignSourceOptions.MAX_PAGES;
import static org.apache.seatunnel.connectors.seatunnel.dropboxsign.DropboxSignSourceOptions.MAX_RESPONSE_BYTES;
import static org.apache.seatunnel.connectors.seatunnel.dropboxsign.DropboxSignSourceOptions.PAGE_SIZE;
import static org.apache.seatunnel.connectors.seatunnel.dropboxsign.DropboxSignSourceOptions.READ_TIMEOUT_MS;
import static org.apache.seatunnel.connectors.seatunnel.dropboxsign.DropboxSignSourceOptions.REQUEST_DEADLINE_MS;
import static org.apache.seatunnel.connectors.seatunnel.dropboxsign.DropboxSignSourceOptions.RESOURCE;
import static org.apache.seatunnel.connectors.seatunnel.dropboxsign.DropboxSignSourceOptions.START_DATE;
import static org.apache.seatunnel.connectors.seatunnel.dropboxsign.DropboxSignSourceOptions.TLS_TRUST_CERTIFICATE;
import static org.apache.seatunnel.connectors.seatunnel.dropboxsign.DropboxSignSourceOptions.TOKEN;

/**
 * Validates a Dropbox Sign resource and its inclusive UTC interval.
 *
 * <p>A checkpoint freezes the effective upper bound and binds the credential, interval and paging.
 */
final class DropboxSignConfig implements Serializable {
    private static final long serialVersionUID = 1L;
    static final long MAX_TIME = 253402300799L;
    private static final long DAY_SECONDS = 86400;

    final String host = "api.hellosign.com";
    final String token;
    final Resource resource;
    final long first;
    final long endLimit;
    final int pageSize;
    final int maxPages;
    final int connectTimeout;
    final int readTimeout;
    final int deadlineMs;
    final int maxAttempts;
    final int maxBytes;
    final String trustCertificate;
    final String scope;

    DropboxSignConfig(ReadonlyConfig options) {
        token = options.get(TOKEN);
        if (token == null
                || token.isEmpty()
                || token.length() > 4096
                || token.indexOf(':') >= 0
                || !token.chars().allMatch(value -> value >= 33 && value <= 126)) {
            throw invalid("token must be a nonblank visible ASCII API key without a colon");
        }
        resource = Resource.of(options.get(RESOURCE));
        first = bound(options.get(START_DATE), START_DATE.key(), true);
        endLimit =
                options.getOptional(END_DATE)
                        .map(value -> bound(value, END_DATE.key(), false))
                        .orElse(MAX_TIME);
        if (endLimit < first) {
            throw invalid("end_date precedes the first eligible second");
        }
        pageSize = number(options, PAGE_SIZE, 1, 100);
        maxPages = number(options, MAX_PAGES, 1, 100000);
        connectTimeout = number(options, CONNECT_TIMEOUT_MS, 1, 120000);
        readTimeout = number(options, READ_TIMEOUT_MS, 1, 300000);
        deadlineMs = number(options, REQUEST_DEADLINE_MS, 1, 300000);
        maxAttempts = number(options, MAX_ATTEMPTS, 1, 10);
        maxBytes = number(options, MAX_RESPONSE_BYTES, 1024, 32 * 1024 * 1024);
        trustCertificate =
                options.getOptional(TLS_TRUST_CERTIFICATE)
                        .map(DropboxSignConfig::certificate)
                        .orElse(null);
        scope =
                DropboxSignJson.fingerprint(
                        List.of(
                                token,
                                resource.id,
                                Long.toString(first),
                                Long.toString(endLimit),
                                Integer.toString(pageSize),
                                Integer.toString(maxPages)));
    }

    long initialEnd(Instant now) {
        return Math.min(endLimit, Math.max(0, now.getEpochSecond()));
    }

    String target(int page, long end) {
        String target = resource.path + "?page=" + page + "&page_size=" + pageSize;
        if (resource == Resource.SIGNATURE_REQUESTS) {
            String query =
                    "created:["
                            + LocalDate.ofEpochDay(first / DAY_SECONDS)
                            + " TO "
                            + LocalDate.ofEpochDay(end / DAY_SECONDS)
                            + "]";
            target += "&query=" + URLEncoder.encode(query, StandardCharsets.UTF_8);
        }
        return target;
    }

    private static long bound(String value, String field, boolean lower) {
        if (value != null) {
            try {
                Instant instant = Instant.parse(value);
                long time = instant.getEpochSecond() + (lower && instant.getNano() != 0 ? 1 : 0);
                if (instant.getEpochSecond() >= 0 && time <= MAX_TIME) {
                    return time;
                }
            } catch (DateTimeParseException ignored) {
                // Report the option name without echoing its value.
            }
        }
        throw invalid(field + " must be an ISO-8601 instant from 1970 through 9999");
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
        return new IllegalArgumentException("DropboxSign source: " + reason);
    }

    /**
     * Binds each list to its native array, identity and timestamp.
     *
     * <p>Templates are enumerated without a creation query so older templates can be selected by
     * update time.
     */
    enum Resource {
        SIGNATURE_REQUESTS(
                "signature_requests",
                "/v3/signature_request/list",
                "signature_request_id",
                "created_at"),
        TEMPLATES("templates", "/v3/template/list", "template_id", "updated_at");

        final String id;
        final String path;
        final String identity;
        final String time;

        Resource(String id, String path, String identity, String time) {
            this.id = id;
            this.path = path;
            this.identity = identity;
            this.time = time;
        }

        static Resource of(String value) {
            for (Resource resource : values()) {
                if (resource.id.equals(value)) {
                    return resource;
                }
            }
            throw invalid("resource must be signature_requests or templates");
        }
    }
}
