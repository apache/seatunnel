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
package org.apache.seatunnel.connectors.seatunnel.drift;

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

import static org.apache.seatunnel.connectors.seatunnel.drift.DriftSourceOptions.ACCOUNT_PAGE_SIZE;
import static org.apache.seatunnel.connectors.seatunnel.drift.DriftSourceOptions.CONNECT_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.drift.DriftSourceOptions.CONTACT_EMAIL;
import static org.apache.seatunnel.connectors.seatunnel.drift.DriftSourceOptions.CONVERSATION_PAGE_SIZE;
import static org.apache.seatunnel.connectors.seatunnel.drift.DriftSourceOptions.MAX_BYTES;
import static org.apache.seatunnel.connectors.seatunnel.drift.DriftSourceOptions.MAX_MESSAGE_CONVERSATIONS;
import static org.apache.seatunnel.connectors.seatunnel.drift.DriftSourceOptions.MAX_PAGES;
import static org.apache.seatunnel.connectors.seatunnel.drift.DriftSourceOptions.MAX_ROWS;
import static org.apache.seatunnel.connectors.seatunnel.drift.DriftSourceOptions.MIN_INTERVAL;
import static org.apache.seatunnel.connectors.seatunnel.drift.DriftSourceOptions.OPERATION_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.drift.DriftSourceOptions.REQUEST_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.drift.DriftSourceOptions.RESOURCES;
import static org.apache.seatunnel.connectors.seatunnel.drift.DriftSourceOptions.RETRIES;
import static org.apache.seatunnel.connectors.seatunnel.drift.DriftSourceOptions.RETRY_DELAY;
import static org.apache.seatunnel.connectors.seatunnel.drift.DriftSourceOptions.TOKEN;
import static org.apache.seatunnel.connectors.seatunnel.drift.DriftSourceOptions.TRUST;

/**
 * Binds the ordered Drift scan to its credential and native data scope.
 *
 * <p>Checkpoints carry a one-way scope value to verify provider identity and read bounds on
 * restore.
 */
final class DriftConfig implements Serializable {
    private static final long serialVersionUID = 1L;

    // Scope hashing keeps the credential and email out of checkpoint state.
    final String token;
    final String email;
    final List<DriftResource> resources;
    final int accountPageSize;
    final int conversationPageSize;
    final int maxPages;
    final int maxMessageConversations;
    final int maxRows;
    final int minInterval;
    final int maxBytes;
    final int connectTimeout;
    final int requestTimeout;
    final int operationTimeout;
    final int retries;
    final int retryDelay;
    final String certificate;
    final String scope;

    DriftConfig(ReadonlyConfig options) {
        token = options.getOptional(TOKEN).orElse(null);
        if (token == null || token.length() > 8192 || !token.matches("[A-Za-z0-9._~+/-]+=*")) {
            throw invalid(TOKEN.key());
        }
        email = options.getOptional(CONTACT_EMAIL).orElse(null);
        List<String> names = options.get(RESOURCES);
        if (names == null
                || names.isEmpty()
                || names.size() > DriftResource.values().length
                || new HashSet<>(names).size() != names.size()) {
            throw invalid(RESOURCES.key());
        }
        List<DriftResource> order = new ArrayList<>(names.size());
        names.forEach(name -> order.add(DriftResource.find(name)));
        resources = List.copyOf(order);
        if (resources.contains(DriftResource.CONTACTS)
                && (email == null
                        || email.length() > 320
                        || !email.matches("[^\\s@\\p{Cntrl}]+@[^\\s@\\p{Cntrl}]+"))) {
            throw invalid(CONTACT_EMAIL.key());
        }
        accountPageSize = number(options, ACCOUNT_PAGE_SIZE, 1, 65);
        conversationPageSize = number(options, CONVERSATION_PAGE_SIZE, 1, 100);
        maxPages = number(options, MAX_PAGES, 1, 10000);
        maxMessageConversations = number(options, MAX_MESSAGE_CONVERSATIONS, 1, 1000000);
        maxRows = number(options, MAX_ROWS, 1, 100000);
        minInterval = number(options, MIN_INTERVAL, 0, 60000);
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
                                        "drift-v1",
                                        String.join(",", names),
                                        resources.contains(DriftResource.CONTACTS) ? email : "",
                                        Integer.toString(accountPageSize),
                                        Integer.toString(conversationPageSize),
                                        token)
                                .getBytes(StandardCharsets.UTF_8));
    }

    DriftSplit newSplit() {
        return new DriftSplit(scope);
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
            anchors.setCertificateEntry("drift", parseCertificate(certificate));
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
        return new IllegalArgumentException("Drift invalid " + key);
    }
}
