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
package org.apache.seatunnel.connectors.seatunnel.convex;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.configuration.util.OptionRule;

import okhttp3.HttpUrl;

import java.io.Serializable;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Base64;
import java.util.Objects;
import java.util.regex.Pattern;

/**
 * Deployment identity and bounded transport options for Convex reads and mutations.
 *
 * <p>The configured origin fixes where the deployment credential can be sent.
 */
final class ConvexConnection implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final Pattern IDENTIFIER = Pattern.compile("[A-Za-z][A-Za-z0-9_]{0,127}");

    static final Option<String> DEPLOYMENT =
            Options.key("deployment_url")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("HTTPS origin of the Convex deployment.");
    static final Option<String> TOKEN =
            Options.key("token")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Convex deployment access key.");
    static final Option<Boolean> SELF_HOSTED =
            Options.key("allow_self_hosted")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Allow an explicitly configured HTTPS host outside convex.cloud.");
    static final Option<String> TRUST =
            Options.key("trust_certificate")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Optional worker-local CA PEM file for this deployment origin.");
    static final Option<Integer> ATTEMPTS =
            Options.key("max_attempts")
                    .intType()
                    .defaultValue(4)
                    .withDescription("Maximum attempts for one read, including the first attempt.");
    static final Option<Integer> INTERVAL =
            Options.key("min_request_interval_ms")
                    .intType()
                    .defaultValue(100)
                    .withDescription(
                            "Minimum spacing after completion of the preceding HTTP attempt.");
    static final Option<Integer> TIMEOUT =
            Options.key("request_timeout_ms")
                    .intType()
                    .defaultValue(30000)
                    .withDescription(
                            "Per-request deadline including pacing, retries and decoding.");
    static final Option<Integer> BYTES =
            Options.key("max_response_bytes")
                    .intType()
                    .defaultValue(8388608)
                    .withDescription("Maximum decoded bytes per provider response.");

    final String origin;
    final String token;
    final String trustCertificate;
    final int attempts;
    final int timeout;
    final int interval;
    final int maxBytes;
    final String scope;

    ConvexConnection(ReadonlyConfig input) {
        origin = origin(input.get(DEPLOYMENT), input.get(SELF_HOSTED));
        token = input.get(TOKEN);
        if (token == null
                || token.isEmpty()
                || token.length() > 8192
                || token.chars().anyMatch(c -> c < 33 || c > 126)) {
            throw invalid(TOKEN.key(), "expected a nonempty key without whitespace");
        }
        trustCertificate = input.get(TRUST);
        if (trustCertificate != null && trustCertificate.isBlank()) {
            throw invalid(TRUST.key(), "expected a worker-local X.509 PEM file path");
        }
        attempts = range(input, ATTEMPTS, 1, 6);
        interval = range(input, INTERVAL, 0, 240000);
        timeout = range(input, TIMEOUT, 100, 300000);
        if (timeout <= interval) {
            throw invalid(TIMEOUT.key(), "must exceed min_request_interval_ms");
        }
        maxBytes = range(input, BYTES, 1024, 32 * 1024 * 1024);
        scope =
                digest(
                        String.join(
                                "\n",
                                origin,
                                digest(token),
                                Objects.toString(trustCertificate, ""),
                                Integer.toString(maxBytes)));
    }

    static OptionRule.Builder rules() {
        return OptionRule.builder()
                .required(DEPLOYMENT, TOKEN)
                .optional(SELF_HOSTED, TRUST, ATTEMPTS, INTERVAL, TIMEOUT, BYTES);
    }

    private static String origin(String value, boolean selfHosted) {
        if (value != null) {
            try {
                URI parsed = URI.create(value);
                if ("https".equalsIgnoreCase(parsed.getScheme())
                        && parsed.getHost() != null
                        && parsed.getRawUserInfo() == null
                        && parsed.getRawQuery() == null
                        && parsed.getRawFragment() == null
                        && ("".equals(parsed.getRawPath()) || "/".equals(parsed.getRawPath()))) {
                    HttpUrl url = HttpUrl.get(value);
                    if (selfHosted || url.host().endsWith(".convex.cloud") && url.port() == 443) {
                        return url.toString();
                    }
                }
            } catch (IllegalArgumentException invalid) {
                // The raw URL may contain credentials, so use a fixed diagnostic.
            }
        }
        throw invalid(
                DEPLOYMENT.key(),
                "expected an HTTPS deployment origin; non-cloud hosts require allow_self_hosted");
    }

    static int range(ReadonlyConfig input, Option<Integer> key, int min, int max) {
        int value = input.get(key);
        if (value < min || value > max) {
            throw invalid(key.key(), "expected a value from " + min + " to " + max);
        }
        return value;
    }

    static boolean identifier(String value) {
        return value != null && IDENTIFIER.matcher(value).matches();
    }

    static String digest(String value) {
        try {
            return Base64.getUrlEncoder()
                    .withoutPadding()
                    .encodeToString(
                            MessageDigest.getInstance("SHA-256")
                                    .digest(value.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException unavailable) {
            throw new IllegalStateException("SHA-256 is unavailable");
        }
    }

    static IllegalArgumentException invalid(String key, String reason) {
        return new IllegalArgumentException("Convex option " + key + ": " + reason);
    }
}
