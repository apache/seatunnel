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
package org.apache.seatunnel.connectors.seatunnel.dbt;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;

import okhttp3.HttpUrl;

import java.io.Serializable;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

import static org.apache.seatunnel.connectors.seatunnel.dbt.DbtCloudSourceOptions.ACCOUNT;
import static org.apache.seatunnel.connectors.seatunnel.dbt.DbtCloudSourceOptions.ATTEMPTS;
import static org.apache.seatunnel.connectors.seatunnel.dbt.DbtCloudSourceOptions.BYTES;
import static org.apache.seatunnel.connectors.seatunnel.dbt.DbtCloudSourceOptions.ENDPOINT;
import static org.apache.seatunnel.connectors.seatunnel.dbt.DbtCloudSourceOptions.INTERVAL;
import static org.apache.seatunnel.connectors.seatunnel.dbt.DbtCloudSourceOptions.PAGE_SIZE;
import static org.apache.seatunnel.connectors.seatunnel.dbt.DbtCloudSourceOptions.REQUESTS;
import static org.apache.seatunnel.connectors.seatunnel.dbt.DbtCloudSourceOptions.RESOURCES;
import static org.apache.seatunnel.connectors.seatunnel.dbt.DbtCloudSourceOptions.TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.dbt.DbtCloudSourceOptions.TOKEN;
import static org.apache.seatunnel.connectors.seatunnel.dbt.DbtCloudSourceOptions.TRUST;

/**
 * Binds account, credential and scan limits to an explicit dbt Cloud Admin API origin.
 *
 * <p>Checkpoints use a digest of the provider scope rather than retaining authentication.
 */
final class DbtCloudConfig implements Serializable {
    private static final long serialVersionUID = 1L;

    final String token;
    final String accountId;
    final List<DbtCloudResource> resources;
    final int pageSize;
    final int maxRequests;
    final int attempts;
    final int interval;
    final int timeout;
    final int maxBytes;
    final String origin;
    final String trustCertificate;
    final String scope;

    DbtCloudConfig(ReadonlyConfig input) {
        token = input.get(TOKEN);
        if (token == null
                || token.isEmpty()
                || token.length() > 4096
                || token.chars().anyMatch(c -> c < 33 || c > 126)) {
            throw invalid(TOKEN.key(), "expected a nonempty credential without whitespace");
        }
        accountId = account(input.get(ACCOUNT));
        HttpUrl authority = origin(input.get(ENDPOINT));
        origin = authority.toString();
        trustCertificate = input.get(TRUST);
        if (trustCertificate != null
                && (trustCertificate.isBlank() || trustCertificate.length() > 4096)) {
            throw invalid(TRUST.key(), "expected a worker-local PEM file path");
        }
        String host = authority.host();
        boolean providerAuthority =
                authority.port() == 443
                        && (host.endsWith(".dbt.com") || host.endsWith(".getdbt.com"));
        if (!providerAuthority && trustCertificate == null) {
            throw invalid(TRUST.key(), "required for a custom endpoint");
        }
        resources = resources(input.get(RESOURCES));
        pageSize = range(input, PAGE_SIZE, 1, 100);
        maxRequests = range(input, REQUESTS, 1, 100000);
        attempts = range(input, ATTEMPTS, 1, 6);
        interval = range(input, INTERVAL, 0, 240000);
        timeout = range(input, TIMEOUT, 100, 600000);
        if (timeout <= interval) {
            throw invalid(TIMEOUT.key(), "must exceed min_request_interval_ms");
        }
        maxBytes = range(input, BYTES, 1024, 32 * 1024 * 1024);
        scope =
                digest(
                        String.join(
                                "\n",
                                "dbt-admin-v1",
                                origin,
                                accountId,
                                digest(token),
                                resources.toString(),
                                Integer.toString(pageSize),
                                Integer.toString(maxRequests),
                                Integer.toString(maxBytes),
                                Objects.toString(trustCertificate, "")));
    }

    static String digest(String value) {
        try {
            byte[] sha =
                    MessageDigest.getInstance("SHA-256")
                            .digest(value.getBytes(StandardCharsets.UTF_8));
            StringBuilder hex = new StringBuilder(64);
            for (byte part : sha) {
                hex.append(Character.forDigit((part >>> 4) & 15, 16));
                hex.append(Character.forDigit(part & 15, 16));
            }
            return hex.toString();
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException("SHA-256 unavailable");
        }
    }

    static IllegalArgumentException invalid(String option, String reason) {
        return new IllegalArgumentException("DbtCloud " + option + ": " + reason);
    }

    private static List<DbtCloudResource> resources(List<String> names) {
        List<DbtCloudResource> selected = new ArrayList<>();
        if (names == null || names.isEmpty() || names.size() > DbtCloudResource.values().length) {
            throw invalid(
                    RESOURCES.key(), "expected a nonempty subset of the five dbt Cloud resources");
        }
        for (String name : names) {
            DbtCloudResource resource = DbtCloudResource.of(name);
            if (selected.contains(resource)) {
                throw invalid(RESOURCES.key(), "duplicate resource");
            }
            selected.add(resource);
        }
        return List.copyOf(selected);
    }

    private static String account(String text) {
        if (text != null && text.matches("[1-9][0-9]{0,18}")) {
            try {
                return Long.toString(Long.parseLong(text));
            } catch (NumberFormatException tooLarge) {
                // An account ID must fit the server's integer path parameter.
            }
        }
        throw invalid(ACCOUNT.key(), "expected a positive int64 account ID");
    }

    private static int range(ReadonlyConfig input, Option<Integer> option, int min, int max) {
        int value = input.get(option);
        if (value < min || value > max) {
            throw invalid(option.key(), "expected a value between " + min + " and " + max);
        }
        return value;
    }

    private static HttpUrl origin(String value) {
        if (value != null) {
            try {
                URI uri = URI.create(value);
                if ("https".equalsIgnoreCase(uri.getScheme())
                        && uri.getHost() != null
                        && uri.getRawUserInfo() == null
                        && uri.getRawQuery() == null
                        && uri.getRawFragment() == null
                        && (uri.getRawPath().isEmpty() || "/".equals(uri.getRawPath()))) {
                    return HttpUrl.get(value);
                }
            } catch (IllegalArgumentException ignored) {
                // An invalid URI can contain accidental credentials.
            }
        }
        throw invalid(
                ENDPOINT.key(),
                "expected an HTTPS origin without path, query, fragment or credentials");
    }
}
