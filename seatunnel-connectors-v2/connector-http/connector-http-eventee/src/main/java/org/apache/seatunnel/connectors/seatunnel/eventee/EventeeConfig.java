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
package org.apache.seatunnel.connectors.seatunnel.eventee;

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
import java.util.Set;

import static org.apache.seatunnel.connectors.seatunnel.eventee.EventeeSourceOptions.API_TOKEN;
import static org.apache.seatunnel.connectors.seatunnel.eventee.EventeeSourceOptions.CONNECT_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.eventee.EventeeSourceOptions.MAX_BYTES;
import static org.apache.seatunnel.connectors.seatunnel.eventee.EventeeSourceOptions.MAX_ROWS;
import static org.apache.seatunnel.connectors.seatunnel.eventee.EventeeSourceOptions.OPERATION_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.eventee.EventeeSourceOptions.REQUEST_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.eventee.EventeeSourceOptions.RESOURCES;
import static org.apache.seatunnel.connectors.seatunnel.eventee.EventeeSourceOptions.RETRIES;
import static org.apache.seatunnel.connectors.seatunnel.eventee.EventeeSourceOptions.RETRY_DELAY;
import static org.apache.seatunnel.connectors.seatunnel.eventee.EventeeSourceOptions.TRUST;

/**
 * Binds one event token and a canonical set of resources to bounded response groups.
 *
 * <p>No event ID, time filter, pagination parameter or eager remote check is needed.
 */
final class EventeeConfig implements Serializable {
    private static final long serialVersionUID = 1L;
    final String host = "eventee.com", token, certificate, scope;
    final List<EventeeResource> resources;
    final List<Integer> groups;
    final int maxRows,
            maxBytes,
            connectTimeout,
            requestTimeout,
            operationTimeout,
            retries,
            retryDelay;

    EventeeConfig(ReadonlyConfig options) {
        token = credential(options, API_TOKEN);
        List<String> names = options.get(RESOURCES);
        if (names == null
                || names.isEmpty()
                || names.size() > 9
                || new HashSet<>(names).size() != names.size()) throw invalid(RESOURCES.key());
        Set<EventeeResource> chosen = new HashSet<>();
        names.forEach(v -> chosen.add(EventeeResource.find(v)));
        List<EventeeResource> selected = new ArrayList<>();
        List<Integer> needed = new ArrayList<>();
        for (EventeeResource resource : EventeeResource.values())
            if (chosen.contains(resource)) {
                selected.add(resource);
                if (!needed.contains(resource.group)) needed.add(resource.group);
            }
        resources = List.copyOf(selected);
        groups = List.copyOf(needed);
        maxRows = number(options, MAX_ROWS, 1, 100000);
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
                        ("eventee-current-v1\n"
                                        + token
                                        + "\n"
                                        + String.join(
                                                ",",
                                                resources.stream()
                                                        .map(r -> r.key)
                                                        .collect(
                                                                java.util.stream.Collectors
                                                                        .toList())))
                                .getBytes(StandardCharsets.UTF_8));
    }

    EventeeSplit newSplit() {
        return new EventeeSplit(scope);
    }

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
            anchors.setCertificateEntry("eventee", parseCertificate(certificate));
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
        return new IllegalArgumentException("Eventee invalid " + key);
    }
}
