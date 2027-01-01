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

package org.apache.seatunnel.connectors.seatunnel.clickup;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;

import java.io.Serializable;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.util.List;
import java.util.regex.Pattern;

import static org.apache.seatunnel.connectors.seatunnel.clickup.ClickUpSourceOptions.API_TOKEN;
import static org.apache.seatunnel.connectors.seatunnel.clickup.ClickUpSourceOptions.CONNECT_TIMEOUT_MS;
import static org.apache.seatunnel.connectors.seatunnel.clickup.ClickUpSourceOptions.INCLUDE_CLOSED_TASKS;
import static org.apache.seatunnel.connectors.seatunnel.clickup.ClickUpSourceOptions.MAX_ATTEMPTS;
import static org.apache.seatunnel.connectors.seatunnel.clickup.ClickUpSourceOptions.MAX_PAGES;
import static org.apache.seatunnel.connectors.seatunnel.clickup.ClickUpSourceOptions.MAX_RESPONSE_BYTES;
import static org.apache.seatunnel.connectors.seatunnel.clickup.ClickUpSourceOptions.READ_TIMEOUT_MS;
import static org.apache.seatunnel.connectors.seatunnel.clickup.ClickUpSourceOptions.REQUEST_DEADLINE_MS;
import static org.apache.seatunnel.connectors.seatunnel.clickup.ClickUpSourceOptions.RESOURCE;
import static org.apache.seatunnel.connectors.seatunnel.clickup.ClickUpSourceOptions.TLS_TRUST_CERTIFICATE;

/**
 * Holds validated settings, fixed API authority and per-job limits.
 *
 * <p>Checkpoint identity is bound to the same personal token, resource and task selection policy
 * without saving the key in a split.
 */
final class ClickUpConfig implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final Pattern PERSONAL_TOKEN = Pattern.compile("pk_[A-Za-z0-9._~+/=-]{1,4093}");
    final String host = "api.clickup.com";
    final String token;
    final ClickUpResource resource;
    final boolean includeClosed;
    final String scope;
    final int maxPages;
    final int connectTimeout;
    final int readTimeout;
    final int deadlineMs;
    final int maxAttempts;
    final int maxBytes;
    final String trustCertificate;

    ClickUpConfig(ReadonlyConfig options) {
        token = options.get(API_TOKEN);
        if (token == null || !PERSONAL_TOKEN.matcher(token).matches()) {
            throw invalid("api_token must be a ClickUp personal token beginning with pk_");
        }
        resource = ClickUpResource.of(options.get(RESOURCE));
        includeClosed = options.get(INCLUDE_CLOSED_TASKS);
        maxPages = number(options, MAX_PAGES, 1, 100000);
        connectTimeout = number(options, CONNECT_TIMEOUT_MS, 1, 120000);
        readTimeout = number(options, READ_TIMEOUT_MS, 1, 300000);
        deadlineMs = number(options, REQUEST_DEADLINE_MS, 1, 300000);
        maxAttempts = number(options, MAX_ATTEMPTS, 1, 10);
        maxBytes = number(options, MAX_RESPONSE_BYTES, 1024, 32 * 1024 * 1024);
        trustCertificate =
                options.getOptional(TLS_TRUST_CERTIFICATE)
                        .map(ClickUpConfig::certificate)
                        .orElse(null);
        scope =
                ClickUpJson.fingerprint(
                        List.of(
                                host,
                                resource.id,
                                token,
                                Boolean.toString(includeClosed),
                                Integer.toString(maxPages)));
    }

    private static String certificate(String value) {
        try {
            if (Path.of(value).isAbsolute()) {
                return value;
            }
        } catch (InvalidPathException ignored) {
            // Keep local paths out of factory errors.
        }
        throw invalid("tls_trust_certificate must be an absolute path");
    }

    private static int number(ReadonlyConfig input, Option<Integer> key, int min, int max) {
        int value = input.get(key);
        if (value < min || value > max) {
            throw invalid(key.key() + " must be between " + min + " and " + max);
        }
        return value;
    }

    private static IllegalArgumentException invalid(String detail) {
        return new IllegalArgumentException("ClickUp source: " + detail);
    }
}
