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
package org.apache.seatunnel.connectors.seatunnel.deputy;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLSocketFactory;
import javax.net.ssl.TrustManagerFactory;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.Serializable;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;

import static org.apache.seatunnel.connectors.seatunnel.deputy.DeputySourceOptions.BASE_URL;
import static org.apache.seatunnel.connectors.seatunnel.deputy.DeputySourceOptions.CONNECT_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.deputy.DeputySourceOptions.MAX_BYTES;
import static org.apache.seatunnel.connectors.seatunnel.deputy.DeputySourceOptions.MAX_PAGES;
import static org.apache.seatunnel.connectors.seatunnel.deputy.DeputySourceOptions.OPERATION_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.deputy.DeputySourceOptions.PAGE_SIZE;
import static org.apache.seatunnel.connectors.seatunnel.deputy.DeputySourceOptions.REQUEST_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.deputy.DeputySourceOptions.RESOURCES;
import static org.apache.seatunnel.connectors.seatunnel.deputy.DeputySourceOptions.RETRIES;
import static org.apache.seatunnel.connectors.seatunnel.deputy.DeputySourceOptions.RETRY_DELAY;
import static org.apache.seatunnel.connectors.seatunnel.deputy.DeputySourceOptions.TOKEN;
import static org.apache.seatunnel.connectors.seatunnel.deputy.DeputySourceOptions.TRUST;

/**
 * Binds an ordered Deputy scan to one tenant origin and its bearer credential.
 *
 * <p>Checkpoints carry a one-way scope value so personal views cannot change identity on restore.
 */
final class DeputyConfig implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final String DNS_LABEL = "[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?";

    final String host;
    // Keep the token in job configuration only. The split contains its scope digest.
    final String token;
    final List<DeputyResource> resources;
    final int pageSize;
    final int maxPages;
    final int maxBytes;
    final int connectTimeout;
    final int requestTimeout;
    final int operationTimeout;
    final int retries;
    final int retryDelay;
    final String certificate;
    final String scope;

    DeputyConfig(ReadonlyConfig options) {
        host = host(options.getOptional(BASE_URL).orElse(null));
        token = options.getOptional(TOKEN).orElse(null);
        if (token == null || token.length() > 8192 || !token.matches("[A-Za-z0-9._~+/-]+=*")) {
            throw invalid(TOKEN.key());
        }
        List<String> names = options.get(RESOURCES);
        if (names == null
                || names.isEmpty()
                || names.size() > DeputyResource.values().length
                || new HashSet<>(names).size() != names.size()) {
            throw invalid(RESOURCES.key());
        }
        List<DeputyResource> order = new ArrayList<>(names.size());
        names.forEach(name -> order.add(DeputyResource.find(name)));
        resources = List.copyOf(order);
        pageSize = number(options, PAGE_SIZE, 1, DeputyResource.NATIVE_LIMIT);
        maxPages = number(options, MAX_PAGES, 1, 1000000);
        maxBytes = number(options, MAX_BYTES, 1024, 67108864);
        connectTimeout = number(options, CONNECT_TIMEOUT, 100, 300000);
        requestTimeout = number(options, REQUEST_TIMEOUT, 100, 300000);
        operationTimeout = number(options, OPERATION_TIMEOUT, requestTimeout, 600000);
        retries = number(options, RETRIES, 0, 8);
        retryDelay = number(options, RETRY_DELAY, 250, 600000);
        certificate = options.getOptional(TRUST).orElse(null);
        if (certificate != null) {
            parseCertificate(certificate);
        }
        scope =
                fingerprint(
                        ("deputy-v1\n"
                                        + host
                                        + "\n"
                                        + String.join(",", names)
                                        + "\n"
                                        + pageSize
                                        + "\n"
                                        + token)
                                .getBytes(StandardCharsets.UTF_8));
    }

    DeputySplit newSplit() {
        return new DeputySplit(scope);
    }

    private static String host(String value) {
        if (value == null || value.length() > 1024) {
            throw invalid(BASE_URL.key());
        }
        try {
            URI uri = new URI(value);
            String hostname = uri.getHost();
            if (!"https".equalsIgnoreCase(uri.getScheme())
                    || hostname == null
                    || uri.getRawUserInfo() != null
                    || uri.getRawQuery() != null
                    || uri.getRawFragment() != null
                    || uri.getPort() != -1 && uri.getPort() != 443
                    || !(uri.getRawPath().isEmpty() || "/".equals(uri.getRawPath()))) {
                throw invalid(BASE_URL.key());
            }
            String normalized = hostname.toLowerCase(Locale.ROOT);
            if (!normalized.matches(DNS_LABEL + "\\." + DNS_LABEL + "\\.deputy\\.com")) {
                throw invalid(BASE_URL.key());
            }
            return normalized;
        } catch (URISyntaxException ex) {
            throw invalid(BASE_URL.key());
        }
    }

    private static int number(ReadonlyConfig options, Option<Integer> key, int min, int max) {
        int value = options.get(key);
        if (value < min || value > max) {
            throw invalid(key.key());
        }
        return value;
    }

    /**
     * Creates source-local trust while keeping the installation hostname verification.
     *
     * <p>The optional anchor applies only to this reader's HTTPS requests.
     */
    SSLSocketFactory socketFactory() {
        if (certificate == null) {
            return (SSLSocketFactory) SSLSocketFactory.getDefault();
        }
        try {
            KeyStore anchors = KeyStore.getInstance(KeyStore.getDefaultType());
            anchors.load(null, null);
            anchors.setCertificateEntry("deputy", parseCertificate(certificate));
            TrustManagerFactory managers =
                    TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            managers.init(anchors);
            SSLContext tls = SSLContext.getInstance("TLS");
            tls.init(null, managers.getTrustManagers(), null);
            return tls.getSocketFactory();
        } catch (GeneralSecurityException | IOException ex) {
            throw invalid(TRUST.key());
        }
    }

    private static Certificate parseCertificate(String text) {
        if (text.length() > 16384) {
            throw invalid(TRUST.key());
        }
        try {
            String encoded =
                    text.replace("-----BEGIN CERTIFICATE-----", "")
                            .replace("-----END CERTIFICATE-----", "")
                            .replaceAll("\\s+", "");
            ByteArrayInputStream der =
                    new ByteArrayInputStream(Base64.getDecoder().decode(encoded));
            Certificate anchor = CertificateFactory.getInstance("X.509").generateCertificate(der);
            if (der.available() != 0) {
                throw invalid(TRUST.key());
            }
            return anchor;
        } catch (IllegalArgumentException | GeneralSecurityException ex) {
            throw invalid(TRUST.key());
        }
    }

    static String fingerprint(byte[] value) {
        try {
            return Base64.getUrlEncoder()
                    .withoutPadding()
                    .encodeToString(MessageDigest.getInstance("SHA-256").digest(value));
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException("SHA-256 is unavailable");
        }
    }

    static IllegalArgumentException invalid(String key) {
        return new IllegalArgumentException("Deputy invalid " + key);
    }
}
