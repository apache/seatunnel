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

package org.apache.seatunnel.connectors.seatunnel.countercyclical;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;

import java.io.Serializable;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.util.List;

import static org.apache.seatunnel.connectors.seatunnel.countercyclical.CountercyclicalSourceOptions.CONNECT_TIMEOUT_MS;
import static org.apache.seatunnel.connectors.seatunnel.countercyclical.CountercyclicalSourceOptions.MAX_ATTEMPTS;
import static org.apache.seatunnel.connectors.seatunnel.countercyclical.CountercyclicalSourceOptions.MAX_PAGES;
import static org.apache.seatunnel.connectors.seatunnel.countercyclical.CountercyclicalSourceOptions.MAX_RESPONSE_BYTES;
import static org.apache.seatunnel.connectors.seatunnel.countercyclical.CountercyclicalSourceOptions.PAGE_SIZE;
import static org.apache.seatunnel.connectors.seatunnel.countercyclical.CountercyclicalSourceOptions.READ_TIMEOUT_MS;
import static org.apache.seatunnel.connectors.seatunnel.countercyclical.CountercyclicalSourceOptions.REQUEST_DEADLINE_MS;
import static org.apache.seatunnel.connectors.seatunnel.countercyclical.CountercyclicalSourceOptions.RESOURCE;
import static org.apache.seatunnel.connectors.seatunnel.countercyclical.CountercyclicalSourceOptions.TLS_TRUST_CERTIFICATE;
import static org.apache.seatunnel.connectors.seatunnel.countercyclical.CountercyclicalSourceOptions.TOKEN;

/**
 * Validates fixed-origin API settings and bounded traversal options.
 *
 * <p>Checkpoints bind the API key, collection and page layout in a scope digest.
 */
final class CountercyclicalConfig implements Serializable {
    private static final long serialVersionUID = 1L;

    final String host = "api.countercyclical.io";
    final String token;
    final Resource resource;
    final int pageSize;
    final int maxPages;
    final int connectTimeout;
    final int readTimeout;
    final int deadlineMs;
    final int maxAttempts;
    final int maxBytes;
    final String trustCertificate;
    final String scope;

    CountercyclicalConfig(ReadonlyConfig options) {
        token = options.get(TOKEN);
        if (token == null
                || token.isEmpty()
                || token.length() > 4096
                || !token.chars().allMatch(ch -> ch >= 33 && ch <= 126)) {
            throw invalid("token must be a nonblank visible ASCII API key");
        }
        resource = Resource.of(options.get(RESOURCE));
        pageSize = number(options, PAGE_SIZE, 1, 200);
        maxPages = number(options, MAX_PAGES, 1, 100_000);
        connectTimeout = number(options, CONNECT_TIMEOUT_MS, 1, 120000);
        readTimeout = number(options, READ_TIMEOUT_MS, 1, 300000);
        deadlineMs = number(options, REQUEST_DEADLINE_MS, 1, 300000);
        maxAttempts = number(options, MAX_ATTEMPTS, 1, 10);
        maxBytes = number(options, MAX_RESPONSE_BYTES, 1024, 32 * 1024 * 1024);
        trustCertificate =
                options.getOptional(TLS_TRUST_CERTIFICATE)
                        .map(CountercyclicalConfig::certificate)
                        .orElse(null);
        scope =
                CountercyclicalJson.fingerprint(
                        List.of(
                                host,
                                token,
                                resource.id,
                                Integer.toString(pageSize),
                                Integer.toString(maxPages)));
    }

    String target(int page) {
        return "/v1/" + resource.id + "?page=" + page + "&limit=" + pageSize;
    }

    private static String certificate(String value) {
        try {
            if (Path.of(value).isAbsolute()) {
                return value;
            }
        } catch (InvalidPathException ignored) {
            // Do not expose local worker paths.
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
        return new IllegalArgumentException("Countercyclical source: " + reason);
    }

    /**
     * Identifies a documented v1 workspace collection.
     *
     * <p>Each selected resource maps to its own fixed HTTPS GET path.
     */
    enum Resource {
        INVESTMENTS("investments"),
        MEMOS("memos");

        final String id;

        Resource(String id) {
            this.id = id;
        }

        static Resource of(String value) {
            for (Resource resource : values()) {
                if (resource.id.equals(value)) {
                    return resource;
                }
            }
            throw invalid("resource must be investments or memos");
        }
    }
}
