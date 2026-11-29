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
package org.apache.seatunnel.connectors.seatunnel.encharge;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLSocketFactory;
import javax.net.ssl.TrustManagerFactory;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.Serializable;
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

import static org.apache.seatunnel.connectors.seatunnel.encharge.EnchargeSourceOptions.ACCOUNT_VIEW;
import static org.apache.seatunnel.connectors.seatunnel.encharge.EnchargeSourceOptions.API_KEY;
import static org.apache.seatunnel.connectors.seatunnel.encharge.EnchargeSourceOptions.CONNECT_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.encharge.EnchargeSourceOptions.MAX_BYTES;
import static org.apache.seatunnel.connectors.seatunnel.encharge.EnchargeSourceOptions.MAX_PAGES;
import static org.apache.seatunnel.connectors.seatunnel.encharge.EnchargeSourceOptions.MAX_ROWS;
import static org.apache.seatunnel.connectors.seatunnel.encharge.EnchargeSourceOptions.MAX_SEGMENTS;
import static org.apache.seatunnel.connectors.seatunnel.encharge.EnchargeSourceOptions.OPERATION_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.encharge.EnchargeSourceOptions.PAGE_SIZE;
import static org.apache.seatunnel.connectors.seatunnel.encharge.EnchargeSourceOptions.REQUEST_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.encharge.EnchargeSourceOptions.RESOURCES;
import static org.apache.seatunnel.connectors.seatunnel.encharge.EnchargeSourceOptions.RETRIES;
import static org.apache.seatunnel.connectors.seatunnel.encharge.EnchargeSourceOptions.RETRY_DELAY;
import static org.apache.seatunnel.connectors.seatunnel.encharge.EnchargeSourceOptions.TRUST;

/**
 * Binds a native account scan to API key, selected resources, account view and page size.
 *
 * <p>Dependent segment discovery remains inside this connector with explicit memory bounds.
 */
final class EnchargeConfig implements Serializable {
    private static final long serialVersionUID = 1L;
    final String host = "api.encharge.io";
    final String apiKey, accountView, certificate, scope;
    final List<EnchargeResource> resources, scanResources;
    final int pageSize,
            maxPages,
            maxRows,
            maxSegments,
            maxBytes,
            connectTimeout,
            requestTimeout,
            operationTimeout,
            retries,
            retryDelay;

    EnchargeConfig(ReadonlyConfig options) {
        apiKey = credential(options, API_KEY);
        accountView = options.get(ACCOUNT_VIEW);
        if (!"public".equals(accountView) && !"legacy".equals(accountView))
            throw invalid(ACCOUNT_VIEW.key());
        List<String> names = options.get(RESOURCES);
        if (names == null
                || names.isEmpty()
                || names.size() > 7
                || new HashSet<>(names).size() != names.size()) throw invalid(RESOURCES.key());
        List<EnchargeResource> selected = new ArrayList<>();
        names.forEach(v -> selected.add(EnchargeResource.find(v)));
        resources = List.copyOf(selected);
        List<EnchargeResource> scan = new ArrayList<>();
        for (EnchargeResource resource : EnchargeResource.values())
            if (selected.contains(resource)
                    || resource == EnchargeResource.SEGMENTS
                            && selected.contains(EnchargeResource.SEGMENT_PEOPLE))
                scan.add(resource);
        scanResources = List.copyOf(scan);
        pageSize = number(options, PAGE_SIZE, 1, 100);
        maxPages = number(options, MAX_PAGES, 1, 100000);
        maxRows = number(options, MAX_ROWS, 1, 100000);
        maxSegments = number(options, MAX_SEGMENTS, 1, 100000);
        maxBytes = number(options, MAX_BYTES, 1024, 67108864);
        connectTimeout = number(options, CONNECT_TIMEOUT, 100, 300000);
        requestTimeout = number(options, REQUEST_TIMEOUT, 100, 300000);
        operationTimeout = number(options, OPERATION_TIMEOUT, requestTimeout, 600000);
        retries = number(options, RETRIES, 0, 8);
        retryDelay = number(options, RETRY_DELAY, 250, 600000);
        certificate = options.getOptional(TRUST).orElse(null);
        if (certificate != null) parseCertificate(certificate);
        scope =
                fingerprint(
                        String.join(
                                        "\n",
                                        "encharge-v1",
                                        apiKey,
                                        String.join(",", names),
                                        accountView,
                                        Integer.toString(pageSize))
                                .getBytes(StandardCharsets.UTF_8));
    }

    EnchargeSplit newSplit() {
        return new EnchargeSplit(scope);
    }

    /**
     * Normalizes a numeric identity without expanding unbounded exponent notation.
     *
     * <p>The length and scale guards run before creating a plain decimal path component.
     */
    static String numericId(java.math.BigDecimal value) {
        if (value.signum() == 0) return "0";
        if (value.scale() > 128 || (long) value.precision() - value.scale() > 128)
            throw invalid("numeric identity limit");
        String id = value.stripTrailingZeros().toPlainString();
        if (id.length() > 128) throw invalid("numeric identity limit");
        return id;
    }

    private static String credential(ReadonlyConfig options, Option<String> key) {
        String value = options.getOptional(key).orElse(null);
        if (value == null || value.length() > 4096 || !value.matches("[!-~]+")) {
            throw invalid(key.key());
        }
        return value;
    }

    private static int number(ReadonlyConfig options, Option<Integer> key, int min, int max) {
        Integer value = options.get(key);
        if (value == null || value < min || value > max) {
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
            anchors.setCertificateEntry("encharge", parseCertificate(certificate));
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
        return new IllegalArgumentException("Encharge invalid " + key);
    }
}
