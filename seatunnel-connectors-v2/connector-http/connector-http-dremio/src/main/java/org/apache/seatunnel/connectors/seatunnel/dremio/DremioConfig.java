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
package org.apache.seatunnel.connectors.seatunnel.dremio;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;

import okhttp3.HttpUrl;

import java.io.Serializable;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Objects;
import java.util.UUID;
import java.util.regex.Pattern;

import static org.apache.seatunnel.connectors.seatunnel.dremio.DremioSourceOptions.ATTEMPTS;
import static org.apache.seatunnel.connectors.seatunnel.dremio.DremioSourceOptions.AUTH;
import static org.apache.seatunnel.connectors.seatunnel.dremio.DremioSourceOptions.BYTES;
import static org.apache.seatunnel.connectors.seatunnel.dremio.DremioSourceOptions.DEPLOYMENT;
import static org.apache.seatunnel.connectors.seatunnel.dremio.DremioSourceOptions.ENDPOINT;
import static org.apache.seatunnel.connectors.seatunnel.dremio.DremioSourceOptions.PROJECT;
import static org.apache.seatunnel.connectors.seatunnel.dremio.DremioSourceOptions.TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.dremio.DremioSourceOptions.TOKEN;
import static org.apache.seatunnel.connectors.seatunnel.dremio.DremioSourceOptions.TRUST;

/**
 * Couples the root catalog route and authorization scheme to one Dremio deployment.
 *
 * <p>A scope digest guards against restoring a catalog from a different origin, project or key.
 */
final class DremioConfig implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final String CLOUD = "https://api.dremio.cloud";
    private static final Pattern PROJECT_UUID =
            Pattern.compile(
                    "[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}");

    final Deployment deployment;
    final AuthScheme auth;
    final String token;
    final String origin;
    final String projectId;
    final String trustCertificate;
    final int attempts;
    final int timeout;
    final int maxBytes;
    final String scope;

    DremioConfig(ReadonlyConfig options) {
        deployment = options.get(DEPLOYMENT);
        auth = options.get(AUTH);
        token = options.get(TOKEN);
        if (token == null
                || token.isEmpty()
                || token.length() > 4096
                || token.startsWith("_dremio")
                || token.chars().anyMatch(ch -> ch < 33 || ch > 126)) {
            throw invalid(
                    TOKEN.key(),
                    "expected a raw token without whitespace or an authorization prefix");
        }
        String configured = options.get(ENDPOINT);
        HttpUrl authority =
                parseOrigin(
                        configured == null && deployment == Deployment.CLOUD ? CLOUD : configured);
        boolean provider = authority.equals(HttpUrl.get(CLOUD));
        if (authority.host().equals("app.dremio.cloud")
                || (provider && deployment != Deployment.CLOUD)) {
            throw invalid(ENDPOINT.key(), "use the Cloud API with deployment CLOUD and project_id");
        }
        origin = authority.toString();
        trustCertificate = options.get(TRUST);
        if (trustCertificate != null
                && (trustCertificate.length() > 65536
                        || !trustCertificate.strip().startsWith("-----BEGIN CERTIFICATE-----"))) {
            throw invalid(TRUST.key(), "expected bounded inline X.509 PEM trust");
        }
        String project = options.get(PROJECT);
        if (deployment == Deployment.CLOUD) {
            if (auth != AuthScheme.BEARER) {
                throw invalid(AUTH.key(), "Cloud requires Bearer authentication");
            }
            if (!provider && trustCertificate == null) {
                throw invalid(TRUST.key(), "a custom Cloud endpoint requires inline PEM trust");
            }
            if (provider && trustCertificate != null) {
                throw invalid(TRUST.key(), "the default Cloud endpoint uses system trust");
            }
            if (project == null || !PROJECT_UUID.matcher(project).matches()) {
                throw invalid(PROJECT.key(), "Cloud requires a project UUID");
            }
            projectId = UUID.fromString(project).toString();
        } else {
            if (project != null) {
                throw invalid(PROJECT.key(), "only Cloud takes a project UUID");
            }
            projectId = null;
        }
        attempts = range(options, ATTEMPTS, 1, 6);
        timeout = range(options, TIMEOUT, 100, 600000);
        maxBytes = range(options, BYTES, 1024, 32 * 1024 * 1024);
        scope =
                digest(
                        String.join(
                                "\n",
                                "dremio-root-catalog-v1",
                                origin,
                                deployment.name(),
                                auth.name(),
                                digest(token),
                                Objects.toString(projectId, ""),
                                digest(Objects.toString(trustCertificate, "")),
                                Integer.toString(maxBytes)));
    }

    HttpUrl target() {
        HttpUrl.Builder url = HttpUrl.get(origin).newBuilder();
        if (deployment == Deployment.CLOUD) {
            url.addPathSegment("v0").addPathSegment("projects").addPathSegment(projectId);
        } else {
            url.addPathSegment("api").addPathSegment("v3");
        }
        return url.addPathSegment("catalog").build();
    }

    String authorization() {
        return (auth == AuthScheme.LEGACY ? "_dremio" : "Bearer ") + token;
    }

    static IllegalArgumentException invalid(String option, String reason) {
        return new IllegalArgumentException("Dremio " + option + ": " + reason);
    }

    private static int range(ReadonlyConfig config, Option<Integer> option, int min, int max) {
        int value = config.get(option);
        if (value < min || value > max) {
            throw invalid(option.key(), "expected a value between " + min + " and " + max);
        }
        return value;
    }

    private static HttpUrl parseOrigin(String value) {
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
                // Credential-like text in malformed input must stay out of configuration errors.
            }
        }
        throw invalid(
                ENDPOINT.key(),
                "expected an HTTPS origin without path, query, fragment or credentials");
    }

    private static String digest(String value) {
        try {
            return hex(
                    MessageDigest.getInstance("SHA-256")
                            .digest(value.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException("SHA-256 unavailable");
        }
    }

    static String hex(byte[] bytes) {
        StringBuilder result = new StringBuilder(bytes.length * 2);
        for (byte b : bytes) {
            result.append(Character.forDigit((b >>> 4) & 15, 16));
            result.append(Character.forDigit(b & 15, 16));
        }
        return result.toString();
    }

    /**
     * Selects the documented self-hosted or project-scoped cloud API route.
     *
     * <p>A project UUID is meaningful only for Cloud.
     */
    enum Deployment {
        SOFTWARE,
        CLOUD
    }

    /**
     * Captures the two Dremio authorization header formats.
     *
     * <p>The legacy authentication token format applies only to Software.
     */
    enum AuthScheme {
        BEARER,
        LEGACY
    }
}
