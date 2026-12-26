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
package org.apache.seatunnel.connectors.seatunnel.campayn;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;

import java.io.Serializable;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Base64;
import java.util.EnumSet;
import java.util.List;
import java.util.Locale;
import java.util.Objects;

import static org.apache.seatunnel.connectors.seatunnel.campayn.CampaynSourceOptions.ENDPOINT;
import static org.apache.seatunnel.connectors.seatunnel.campayn.CampaynSourceOptions.MAX_ATTEMPTS;
import static org.apache.seatunnel.connectors.seatunnel.campayn.CampaynSourceOptions.MAX_BYTES;
import static org.apache.seatunnel.connectors.seatunnel.campayn.CampaynSourceOptions.MAX_LISTS;
import static org.apache.seatunnel.connectors.seatunnel.campayn.CampaynSourceOptions.MAX_REQUESTS;
import static org.apache.seatunnel.connectors.seatunnel.campayn.CampaynSourceOptions.RESOURCES;
import static org.apache.seatunnel.connectors.seatunnel.campayn.CampaynSourceOptions.SUB_DOMAIN;
import static org.apache.seatunnel.connectors.seatunnel.campayn.CampaynSourceOptions.TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.campayn.CampaynSourceOptions.TOKEN;
import static org.apache.seatunnel.connectors.seatunnel.campayn.CampaynSourceOptions.TRUST_CERTIFICATE;

/**
 * Validates the selected Campayn tenant, resources and transport bounds.
 *
 * <p>Only a scope fingerprint is needed in checkpoint state.
 */
final class CampaynConfig implements Serializable {
    private static final long serialVersionUID = 1L;

    final String token;
    final String subDomain;
    final List<CampaynResource> resources;
    /**
     * Ordered reads with implicit discovery for list-scoped resources.
     *
     * <p>Output selection remains independent of the list query required to address child routes.
     */
    final List<CampaynResource> plan;

    final int maxLists;
    final int maxRequests;
    final int attempts;
    final int timeout;
    final int maxBytes;
    final String origin;
    final String trustCertificate;
    final String scope;

    CampaynConfig(ReadonlyConfig options) {
        token = options.get(TOKEN);
        if (token == null
                || token.isEmpty()
                || token.length() > 4096
                || token.chars().anyMatch(value -> value < 33 || value > 126)) {
            throw invalid(
                    "token", "expected a token without a prefix, spaces or control characters");
        }
        List<String> selected = options.get(RESOURCES);
        if (selected == null
                || selected.isEmpty()
                || selected.size() > CampaynResource.values().length) {
            throw invalid("resources", "choose at least one supported resource");
        }
        String label = options.get(SUB_DOMAIN);
        if (label == null || !label.matches("[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?")) {
            throw invalid("sub_domain", "expected one DNS label under campayn.com");
        }
        subDomain = label.toLowerCase(Locale.ROOT);
        EnumSet<CampaynResource> unique = EnumSet.noneOf(CampaynResource.class);
        for (String name : selected) {
            if (!unique.add(CampaynResource.from(name))) {
                throw invalid("resources", "choose each resource only once");
            }
        }
        resources = List.copyOf(unique);
        if (resources.stream().anyMatch(resource -> resource.listScoped)) {
            unique.add(CampaynResource.LISTS);
        }
        plan = List.copyOf(unique);
        maxLists = range(options, MAX_LISTS, 1, 50000);
        maxRequests = range(options, MAX_REQUESTS, 1, 1000000);
        attempts = range(options, MAX_ATTEMPTS, 1, 10);
        timeout = range(options, TIMEOUT, 100, 300000);
        maxBytes = range(options, MAX_BYTES, 1024, 64 * 1024 * 1024);
        String endpoint = options.get(ENDPOINT);
        trustCertificate = options.get(TRUST_CERTIFICATE);
        if ((endpoint == null) != (trustCertificate == null)
                || (trustCertificate != null && trustCertificate.isBlank())) {
            throw invalid("endpoint", "custom HTTPS requires trust_certificate");
        }
        origin = endpoint == null ? "https://" + subDomain + ".campayn.com" : httpsOrigin(endpoint);
        scope =
                digest(
                        String.join(
                                "\n",
                                digest(token),
                                subDomain,
                                resources.toString(),
                                origin,
                                Objects.toString(trustCertificate, "")));
    }

    private static String httpsOrigin(String value) {
        try {
            URI uri = URI.create(value);
            if ("https".equalsIgnoreCase(uri.getScheme())
                    && uri.getHost() != null
                    && uri.getRawUserInfo() == null
                    && uri.getRawQuery() == null
                    && uri.getRawFragment() == null
                    && (uri.getPort() == -1 || (uri.getPort() > 0 && uri.getPort() <= 65535))
                    && ("".equals(uri.getRawPath()) || "/".equals(uri.getRawPath()))) {
                return "https://" + uri.getRawAuthority();
            }
        } catch (IllegalArgumentException ignored) {
            // The invalid option value may contain secrets and must not enter diagnostics.
        }
        throw invalid("endpoint", "expected a bare HTTPS origin");
    }

    private static int range(ReadonlyConfig settings, Option<Integer> option, int min, int max) {
        int value = settings.get(option);
        if (value < min || value > max) {
            throw invalid(option.key(), "expected a value from " + min + " to " + max);
        }
        return value;
    }

    static String digest(String text) {
        return Base64.getUrlEncoder()
                .withoutPadding()
                .encodeToString(sha256().digest(text.getBytes(StandardCharsets.UTF_8)));
    }

    static MessageDigest sha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException unavailable) {
            throw new IllegalStateException("SHA-256 is unavailable");
        }
    }

    static IllegalArgumentException invalid(String key, String message) {
        return new IllegalArgumentException("Campayn option " + key + ": " + message);
    }
}
