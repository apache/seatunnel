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
package org.apache.seatunnel.connectors.seatunnel.docuseal;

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
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;

import static org.apache.seatunnel.connectors.seatunnel.docuseal.DocuSealSourceOptions.API_URL;
import static org.apache.seatunnel.connectors.seatunnel.docuseal.DocuSealSourceOptions.CONNECT_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.docuseal.DocuSealSourceOptions.END_DATE;
import static org.apache.seatunnel.connectors.seatunnel.docuseal.DocuSealSourceOptions.MAX_BYTES;
import static org.apache.seatunnel.connectors.seatunnel.docuseal.DocuSealSourceOptions.MAX_PAGES;
import static org.apache.seatunnel.connectors.seatunnel.docuseal.DocuSealSourceOptions.OPERATION_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.docuseal.DocuSealSourceOptions.PAGE_SIZE;
import static org.apache.seatunnel.connectors.seatunnel.docuseal.DocuSealSourceOptions.REQUEST_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.docuseal.DocuSealSourceOptions.RESOURCES;
import static org.apache.seatunnel.connectors.seatunnel.docuseal.DocuSealSourceOptions.RETRIES;
import static org.apache.seatunnel.connectors.seatunnel.docuseal.DocuSealSourceOptions.RETRY_DELAY;
import static org.apache.seatunnel.connectors.seatunnel.docuseal.DocuSealSourceOptions.START_DATE;
import static org.apache.seatunnel.connectors.seatunnel.docuseal.DocuSealSourceOptions.TOKEN;
import static org.apache.seatunnel.connectors.seatunnel.docuseal.DocuSealSourceOptions.TRUST;

/**
 * Binds an ordered DocuSeal scan to one API origin, credential and date window.
 *
 * <p>Checkpoints carry a one-way scope value to verify provider identity and read bounds on
 * restore.
 */
final class DocuSealConfig implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final String DNS_LABEL = "[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?";

    final String host;
    final int port;
    final String pathPrefix;
    final Instant start;
    final Instant end;
    // Keep the token in job configuration only. The split contains its scope digest.
    final String token;
    final List<DocuSealResource> resources;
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

    DocuSealConfig(ReadonlyConfig options) {
        URI endpoint = endpoint(options.get(API_URL));
        host = endpoint.getHost().toLowerCase(Locale.ROOT);
        port = endpoint.getPort() < 0 ? 443 : endpoint.getPort();
        pathPrefix = endpoint.getRawPath().startsWith("/api") ? "/api" : "";
        token = options.getOptional(TOKEN).orElse(null);
        if (token == null || token.length() > 8192 || !token.matches("[!-~]+")) {
            throw invalid(TOKEN.key());
        }
        start = timestamp(options.getOptional(START_DATE).orElse(null), START_DATE);
        end = options.getOptional(END_DATE).map(value -> timestamp(value, END_DATE)).orElse(null);
        if (end != null && end.isBefore(start)) {
            throw invalid(END_DATE.key());
        }
        List<String> names = options.get(RESOURCES);
        if (names == null
                || names.isEmpty()
                || names.size() > DocuSealResource.values().length
                || new HashSet<>(names).size() != names.size()) {
            throw invalid(RESOURCES.key());
        }
        List<DocuSealResource> order = new ArrayList<>(names.size());
        names.forEach(name -> order.add(DocuSealResource.find(name)));
        resources = List.copyOf(order);
        pageSize = number(options, PAGE_SIZE, 1, DocuSealResource.NATIVE_LIMIT);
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
                        String.join(
                                        "\n",
                                        "docuseal-v1",
                                        host,
                                        Integer.toString(port),
                                        pathPrefix,
                                        String.join(",", names),
                                        Integer.toString(pageSize),
                                        start.toString(),
                                        end == null ? "" : end.toString(),
                                        token)
                                .getBytes(StandardCharsets.UTF_8));
    }

    /**
     * Freezes the window end before the scan can be assigned.
     *
     * <p>A window ending at or before its start is already complete.
     */
    DocuSealSplit newSplit(Instant now) {
        Instant windowEnd = end == null ? now : end;
        DocuSealSplit split = new DocuSealSplit(scope, windowEnd);
        if (!windowEnd.isAfter(start)) {
            split.resourceIndex = resources.size();
        }
        return split;
    }

    private static URI endpoint(String value) {
        if (value == null || value.length() > 1024) {
            throw invalid(API_URL.key());
        }
        try {
            URI uri = new URI(value);
            String hostname = uri.getHost();
            if (!"https".equalsIgnoreCase(uri.getScheme())
                    || hostname == null
                    || hostname.length() > 253
                    || !hostname.toLowerCase(Locale.ROOT)
                            .matches(DNS_LABEL + "(?:\\." + DNS_LABEL + ")*")
                    || uri.getRawUserInfo() != null
                    || uri.getRawQuery() != null
                    || uri.getRawFragment() != null
                    || uri.getPort() == 0
                    || uri.getPort() > 65535
                    || !List.of("", "/", "/api", "/api/").contains(uri.getRawPath())
                    || !(hostname + (uri.getPort() < 0 ? "" : ":" + uri.getPort()))
                            .equals(uri.getRawAuthority())) {
                throw invalid(API_URL.key());
            }
            return uri;
        } catch (URISyntaxException ex) {
            throw invalid(API_URL.key());
        }
    }

    private static Instant timestamp(String value, Option<String> key) {
        if (value != null && value.length() <= 64) {
            try {
                return OffsetDateTime.parse(value).toInstant();
            } catch (DateTimeParseException ex) {
                throw invalid(key.key());
            }
        }
        throw invalid(key.key());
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
            anchors.setCertificateEntry("docuseal", parseCertificate(certificate));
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

    private static String fingerprint(byte[] value) {
        return encodeDigest(newDigest().digest(value));
    }

    static String encodeDigest(byte[] hash) {
        return Base64.getUrlEncoder().withoutPadding().encodeToString(hash);
    }

    static MessageDigest newDigest() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException("SHA-256 is unavailable");
        }
    }

    static IllegalArgumentException invalid(String key) {
        return new IllegalArgumentException("DocuSeal invalid " + key);
    }
}
