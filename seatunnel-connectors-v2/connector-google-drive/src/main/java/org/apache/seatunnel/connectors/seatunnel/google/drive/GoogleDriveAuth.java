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

package org.apache.seatunnel.connectors.seatunnel.google.drive;

import com.google.auth.oauth2.AccessToken;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.auth.oauth2.ServiceAccountCredentials;

import java.io.IOException;
import java.net.URI;
import java.util.Collections;
import java.util.Locale;

import static org.apache.seatunnel.connectors.seatunnel.google.drive.GoogleDriveErrors.failure;

/**
 * Loads Application Default Credentials on the worker, restricts them to a service account with the
 * {@code drive.readonly} scope, and refreshes tokens synchronously. Credentials, tokens and
 * underlying authentication exceptions are never included in connector diagnostics.
 */
final class GoogleDriveAuth implements GoogleDriveTokenProvider {
    private static final long EXPIRY_SKEW_MILLIS = 60_000L;

    private final ServiceAccountCredentials credentials;
    private final Object lock = new Object();

    GoogleDriveAuth(ServiceAccountCredentials account, GoogleDriveConfig config)
            throws IOException {
        ServiceAccountCredentials scoped;
        try {
            scoped =
                    (ServiceAccountCredentials)
                            account.createScoped(
                                    Collections.singleton(GoogleDriveConfig.DRIVE_READONLY_SCOPE));
        } catch (RuntimeException e) {
            throw failure("cannot scope service account credentials to drive.readonly");
        }
        validateTokenEndpoint(scoped.getTokenServerUri(), config);
        credentials = scoped;
    }

    static GoogleDriveAuth load(GoogleDriveConfig config) throws IOException {
        GoogleCredentials loaded;
        try {
            loaded = GoogleCredentials.getApplicationDefault();
        } catch (IOException | RuntimeException e) {
            throw failure("cannot load Application Default Credentials on this worker");
        }
        if (!(loaded instanceof ServiceAccountCredentials)) {
            throw failure(
                    "Application Default Credentials must resolve to a service account; user OAuth"
                            + " is not supported");
        }
        return new GoogleDriveAuth((ServiceAccountCredentials) loaded, config);
    }

    @Override
    public String accessToken(boolean force) throws IOException {
        synchronized (lock) {
            AccessToken token = credentials.getAccessToken();
            if (force
                    || token == null
                    || token.getTokenValue() == null
                    || token.getExpirationTime() == null
                    || token.getExpirationTime().getTime()
                            <= System.currentTimeMillis() + EXPIRY_SKEW_MILLIS) {
                try {
                    credentials.refresh();
                } catch (IOException | RuntimeException e) {
                    throw failure("authentication refresh failed (details redacted)");
                }
                token = credentials.getAccessToken();
            }
            if (token == null
                    || token.getTokenValue() == null
                    || !token.getTokenValue().matches("[A-Za-z0-9._~+/=-]+")) {
                throw failure("invalid access token");
            }
            return token.getTokenValue();
        }
    }

    /**
     * Production credentials must exchange tokens only with Google. A configured mock API origin
     * requires the token endpoint to share that exact origin, so real ADC material cannot be sent
     * to an arbitrary test or third-party host.
     */
    private static void validateTokenEndpoint(URI tokenUri, GoogleDriveConfig config)
            throws IOException {
        if (tokenUri == null) {
            throw failure("service account credentials are missing token_uri");
        }
        String scheme =
                tokenUri.getScheme() == null ? "" : tokenUri.getScheme().toLowerCase(Locale.ROOT);
        String host = tokenUri.getHost() == null ? "" : tokenUri.getHost().toLowerCase(Locale.ROOT);
        if (tokenUri.getUserInfo() != null
                || tokenUri.getQuery() != null
                || tokenUri.getFragment() != null) {
            throw failure("service account token_uri must be a plain endpoint origin");
        }
        if (config.isDefaultEndpoint()) {
            boolean googleTokenEndpoint =
                    "https".equals(scheme)
                            && (("oauth2.googleapis.com".equals(host)
                                            && (tokenUri.getPort() == -1
                                                    || tokenUri.getPort() == 443)
                                            && "/token".equals(tokenUri.getPath()))
                                    || ("accounts.google.com".equals(host)
                                            && (tokenUri.getPort() == -1
                                                    || tokenUri.getPort() == 443)
                                            && "/o/oauth2/token".equals(tokenUri.getPath())));
            if (!googleTokenEndpoint) {
                throw failure(
                        "service account token_uri must be Google's OAuth token endpoint for the"
                                + " production api_endpoint");
            }
            return;
        }
        URI endpoint = URI.create(config.getEndpoint());
        boolean sameOrigin =
                endpoint.getScheme() != null
                        && endpoint.getScheme().equalsIgnoreCase(scheme)
                        && endpoint.getHost() != null
                        && endpoint.getHost().equalsIgnoreCase(host)
                        && effectivePort(endpoint) == effectivePort(tokenUri)
                        && tokenUri.getPath() != null
                        && !tokenUri.getPath().isEmpty()
                        && !"/".equals(tokenUri.getPath());
        if (!sameOrigin) {
            throw failure(
                    "service account token_uri must share the origin configured in api_endpoint for"
                            + " mock fixtures");
        }
    }

    private static int effectivePort(URI uri) {
        if (uri.getPort() != -1) {
            return uri.getPort();
        }
        return "https".equalsIgnoreCase(uri.getScheme()) ? 443 : 80;
    }
}
