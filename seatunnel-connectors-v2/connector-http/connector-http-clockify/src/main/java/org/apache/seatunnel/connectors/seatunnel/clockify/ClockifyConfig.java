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
package org.apache.seatunnel.connectors.seatunnel.clockify;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.configuration.util.OptionRule;

import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Base64;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.regex.Pattern;

/**
 * Resolves a Clockify workspace and its bounded, fixed-host traversal.
 *
 * <p>Scope fingerprints keep the active checkpoint independent of raw credentials.
 */
final class ClockifyConfig implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final Pattern ID = Pattern.compile("[A-Za-z0-9_-]{1,128}");
    private static final Map<String, String> ORIGINS =
            Map.of(
                    "global", "https://api.clockify.me",
                    "euc1", "https://euc1.clockify.me",
                    "use2", "https://use2.clockify.me",
                    "euw2", "https://euw2.clockify.me",
                    "apse2", "https://apse2.clockify.me");

    static final Option<String> ACCESS_KEY =
            Options.key("access_key")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Clockify API key for the selected workspace.");
    static final Option<String> WORKSPACE_ID =
            Options.key("workspace_id")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Clockify workspace identifier.");
    static final Option<List<String>> RESOURCES =
            Options.key("resources")
                    .listType()
                    .noDefaultValue()
                    .withDescription("Clockify workspace collections to export.");
    static final Option<String> REGION =
            Options.key("region")
                    .stringType()
                    .defaultValue("global")
                    .withDescription("Documented API region: global, euc1, use2, euw2, or apse2.");
    static final Option<Boolean> INCLUDE_LIMITED =
            Options.key("include_limited_users")
                    .booleanType()
                    .defaultValue(true)
                    .withDescription("Include the separate LIMITED account-status user list.");
    static final Option<Integer> PAGE_SIZE =
            Options.key("page_size")
                    .intType()
                    .defaultValue(50)
                    .withDescription("Requested rows per native Clockify page.");
    static final Option<Integer> MAX_REQUESTS =
            Options.key("max_requests")
                    .intType()
                    .defaultValue(10000)
                    .withDescription("Maximum committed top-level and child pages in a scan.");
    static final Option<Integer> MAX_ATTEMPTS =
            Options.key("max_attempts")
                    .intType()
                    .defaultValue(4)
                    .withDescription("Maximum attempts per page, including the initial GET.");
    static final Option<Integer> REQUEST_INTERVAL =
            Options.key("min_request_interval_ms")
                    .intType()
                    .defaultValue(50)
                    .withDescription(
                            "Minimum worker-local delay after each HTTP attempt in milliseconds.");
    static final Option<Integer> TIMEOUT =
            Options.key("request_timeout_ms")
                    .intType()
                    .defaultValue(30000)
                    .withDescription(
                            "Page deadline including spacing, retries, transfer, and decoding.");
    static final Option<Integer> MAX_BYTES =
            Options.key("max_response_bytes")
                    .intType()
                    .defaultValue(8388608)
                    .withDescription("Maximum decoded response bytes per page.");
    static final Option<String> TRUST_CERTIFICATE =
            Options.key("trust_certificate")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Optional worker-local X.509 PEM trust file for the fixed region.");

    final String accessKey;
    final String workspace;
    final List<ClockifyResource> resources;
    /**
     * Outer collections include hidden parents required by selected child collections.
     *
     * <p>A child is visited through its committed parent page and is never probed independently.
     */
    final List<ClockifyResource> plan;

    final boolean includeLimited;
    final int pageSize;
    final int maxRequests;
    final int attempts;
    final int interval;
    final int timeout;
    final int maxBytes;
    final String origin;
    final String trustCertificate;
    final String scope;

    ClockifyConfig(ReadonlyConfig options) {
        accessKey = options.get(ACCESS_KEY);
        if (accessKey == null
                || accessKey.isEmpty()
                || accessKey.length() > 4096
                || accessKey.chars().anyMatch(value -> value < 33 || value > 126)) {
            throw invalid("access_key", "expected a nonempty API key");
        }
        workspace = options.get(WORKSPACE_ID);
        if (!isId(workspace)) {
            throw invalid("workspace_id", "expected a safe workspace identifier");
        }
        EnumSet<ClockifyResource> selected = selection(options.get(RESOURCES));
        resources = List.copyOf(selected);
        if (selected.remove(ClockifyResource.TIME_ENTRIES)) {
            selected.add(ClockifyResource.USERS);
        }
        if (selected.remove(ClockifyResource.TASKS)) {
            selected.add(ClockifyResource.PROJECTS);
        }
        plan = List.copyOf(selected);
        includeLimited = options.get(INCLUDE_LIMITED);
        pageSize = range(options, PAGE_SIZE, 1, 5000);
        maxRequests = range(options, MAX_REQUESTS, 1, 20000);
        attempts = range(options, MAX_ATTEMPTS, 1, 6);
        interval = range(options, REQUEST_INTERVAL, 0, 240000);
        timeout = range(options, TIMEOUT, 100, 300000);
        if (timeout <= interval) {
            throw invalid("request_timeout_ms", "must exceed min_request_interval_ms");
        }
        maxBytes = range(options, MAX_BYTES, 1024, 32 * 1024 * 1024);
        origin = ORIGINS.get(options.get(REGION));
        if (origin == null) {
            throw invalid("region", "expected global, euc1, use2, euw2, or apse2");
        }
        trustCertificate = options.get(TRUST_CERTIFICATE);
        if (trustCertificate != null && trustCertificate.isBlank()) {
            throw invalid("trust_certificate", "expected a worker-local PEM file path");
        }
        scope =
                digest(
                        String.join(
                                "\n",
                                "clockify-v1",
                                digest(accessKey),
                                workspace,
                                resources.toString(),
                                origin,
                                Boolean.toString(includeLimited),
                                Integer.toString(pageSize),
                                Integer.toString(maxRequests),
                                Integer.toString(maxBytes),
                                Objects.toString(trustCertificate, "")));
    }

    static OptionRule rules() {
        return OptionRule.builder()
                .required(ACCESS_KEY, WORKSPACE_ID, RESOURCES)
                .optional(
                        REGION,
                        INCLUDE_LIMITED,
                        PAGE_SIZE,
                        MAX_REQUESTS,
                        MAX_ATTEMPTS,
                        REQUEST_INTERVAL,
                        TIMEOUT,
                        MAX_BYTES,
                        TRUST_CERTIFICATE)
                .build();
    }

    private static EnumSet<ClockifyResource> selection(List<String> names) {
        if (names == null || names.isEmpty() || names.size() > ClockifyResource.values().length) {
            throw invalid("resources", "choose at least one supported resource");
        }
        EnumSet<ClockifyResource> selected = EnumSet.noneOf(ClockifyResource.class);
        for (String name : names) {
            if (!selected.add(ClockifyResource.from(name))) {
                throw invalid("resources", "choose each resource only once");
            }
        }
        return selected;
    }

    private static int range(ReadonlyConfig options, Option<Integer> key, int min, int max) {
        int value = options.get(key);
        if (value < min || value > max) {
            throw invalid(key.key(), "expected a value from " + min + " to " + max);
        }
        return value;
    }

    static boolean isId(String value) {
        return value != null && ID.matcher(value).matches();
    }

    static String digest(String value) {
        return encoded(sha256().digest(value.getBytes(StandardCharsets.UTF_8)));
    }

    static String fingerprint(byte[] response, Boolean lastPage) {
        MessageDigest digest = sha256();
        digest.update((byte) (lastPage == null ? 0 : lastPage ? 1 : 2));
        return encoded(digest.digest(response));
    }

    private static String encoded(byte[] digest) {
        return Base64.getUrlEncoder().withoutPadding().encodeToString(digest);
    }

    private static MessageDigest sha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException unavailable) {
            throw new IllegalStateException("SHA-256 is unavailable");
        }
    }

    static IllegalArgumentException invalid(String key, String reason) {
        return new IllegalArgumentException("Clockify option " + key + ": " + reason);
    }
}
