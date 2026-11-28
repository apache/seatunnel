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

package org.apache.seatunnel.connectors.seatunnel.copper;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;

import java.io.Serializable;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;

import static org.apache.seatunnel.connectors.seatunnel.copper.CopperSourceOptions.CONNECT_TIMEOUT_MS;
import static org.apache.seatunnel.connectors.seatunnel.copper.CopperSourceOptions.MAXIMUM_CREATED_DATE;
import static org.apache.seatunnel.connectors.seatunnel.copper.CopperSourceOptions.MAX_ATTEMPTS;
import static org.apache.seatunnel.connectors.seatunnel.copper.CopperSourceOptions.MAX_PAGES;
import static org.apache.seatunnel.connectors.seatunnel.copper.CopperSourceOptions.MAX_RESPONSE_BYTES;
import static org.apache.seatunnel.connectors.seatunnel.copper.CopperSourceOptions.MINIMUM_CREATED_DATE;
import static org.apache.seatunnel.connectors.seatunnel.copper.CopperSourceOptions.PAGE_SIZE;
import static org.apache.seatunnel.connectors.seatunnel.copper.CopperSourceOptions.READ_TIMEOUT_MS;
import static org.apache.seatunnel.connectors.seatunnel.copper.CopperSourceOptions.REQUEST_DEADLINE_MS;
import static org.apache.seatunnel.connectors.seatunnel.copper.CopperSourceOptions.RESOURCE;
import static org.apache.seatunnel.connectors.seatunnel.copper.CopperSourceOptions.TLS_TRUST_CERTIFICATE;
import static org.apache.seatunnel.connectors.seatunnel.copper.CopperSourceOptions.TOKEN;
import static org.apache.seatunnel.connectors.seatunnel.copper.CopperSourceOptions.USERNAME;

/**
 * Validates fixed-origin search settings and the bounds of a resumable Copper traversal.
 *
 * <p>The selected dates and credentials bind a checkpoint to the corresponding read scope.
 */
final class CopperConfig implements Serializable {
    private static final long serialVersionUID = 1L;
    static final long MAX_CREATED_SECOND = 253402300799L;
    static final int SEARCH_LIMIT = 100_000;

    final String host = "api.copper.com";
    final String username;
    final String token;
    final Resource resource;
    final long minimumCreated;
    final Long maximumCreated;
    final int pageSize;
    final int maxPages;
    final int connectTimeout;
    final int readTimeout;
    final int deadlineMs;
    final int maxAttempts;
    final int maxBytes;
    final String trustCertificate;
    final String scope;

    CopperConfig(ReadonlyConfig options) {
        username = credential(options, USERNAME);
        int separator = username.indexOf('@');
        if (separator <= 0
                || separator != username.lastIndexOf('@')
                || separator == username.length() - 1) {
            throw invalid("username must be the email address of the API token owner");
        }
        token = credential(options, TOKEN);
        resource = Resource.of(options.get(RESOURCE));
        minimumCreated = createdSecond(options.get(MINIMUM_CREATED_DATE), MINIMUM_CREATED_DATE);
        maximumCreated =
                options.getOptional(MAXIMUM_CREATED_DATE)
                        .map(value -> createdSecond(value, MAXIMUM_CREATED_DATE))
                        .orElse(null);
        if (maximumCreated != null && maximumCreated < minimumCreated) {
            throw invalid("maximum_created_date must be at least minimum_created_date");
        }
        pageSize = number(options, PAGE_SIZE, 1, 200);
        maxPages = number(options, MAX_PAGES, 1, 100_000);
        connectTimeout = number(options, CONNECT_TIMEOUT_MS, 1, 120000);
        readTimeout = number(options, READ_TIMEOUT_MS, 1, 300000);
        deadlineMs = number(options, REQUEST_DEADLINE_MS, 1, 300000);
        maxAttempts = number(options, MAX_ATTEMPTS, 1, 10);
        maxBytes = number(options, MAX_RESPONSE_BYTES, 1024, 32 * 1024 * 1024);
        trustCertificate =
                options.getOptional(TLS_TRUST_CERTIFICATE)
                        .map(CopperConfig::certificate)
                        .orElse(null);
        scope =
                CopperJson.fingerprint(
                        List.of(
                                host,
                                username,
                                token,
                                resource.id,
                                Long.toString(minimumCreated),
                                maximumCreated == null
                                        ? "initial-time"
                                        : Long.toString(maximumCreated),
                                Integer.toString(pageSize),
                                Integer.toString(maxPages)));
    }

    /**
     * Freezes the implicit upper bound once, when the initial enumerator creates its split.
     *
     * @param now initial clock time used when the upper date is omitted
     * @return the inclusive upper creation second
     */
    long initialUpperBound(Instant now) {
        long upper = maximumCreated == null ? now.getEpochSecond() : maximumCreated;
        if (upper < minimumCreated || upper > MAX_CREATED_SECOND) {
            throw invalid("initial end precedes the start or exceeds the supported creation time");
        }
        return upper;
    }

    private static String credential(ReadonlyConfig options, Option<String> key) {
        String value = options.get(key);
        if (value == null
                || value.isEmpty()
                || value.length() > 4096
                || !value.chars().allMatch(ch -> ch >= 33 && ch <= 126)) {
            throw invalid(key.key() + " must be a nonblank visible ASCII credential");
        }
        return value;
    }

    private static long createdSecond(long time, Option<Long> key) {
        if (time < 0 || time > MAX_CREATED_SECOND) {
            throw invalid(key.key() + " must be a Unix second from epoch through year 9999");
        }
        return time;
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
        return new IllegalArgumentException("Copper source: " + reason);
    }

    /**
     * Maps the four supported resource names to native developer API search targets.
     *
     * <p>All four search operations use POST with the same body and require the same auth headers.
     */
    enum Resource {
        PEOPLE("people"),
        PROJECTS("projects"),
        COMPANIES("companies"),
        OPPORTUNITIES("opportunities");

        final String id;
        final String target;

        Resource(String id) {
            this.id = id;
            target = "/developer_api/v1/" + id + "/search";
        }

        static Resource of(String value) {
            for (Resource resource : values()) {
                if (resource.id.equals(value)) {
                    return resource;
                }
            }
            throw invalid("resource must name a supported Copper search");
        }
    }
}
