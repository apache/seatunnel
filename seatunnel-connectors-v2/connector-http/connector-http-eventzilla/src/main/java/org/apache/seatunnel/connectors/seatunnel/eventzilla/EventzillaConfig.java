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
package org.apache.seatunnel.connectors.seatunnel.eventzilla;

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

import static org.apache.seatunnel.connectors.seatunnel.eventzilla.EventzillaSourceOptions.API_KEY;
import static org.apache.seatunnel.connectors.seatunnel.eventzilla.EventzillaSourceOptions.CONNECT_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.eventzilla.EventzillaSourceOptions.MAX_BYTES;
import static org.apache.seatunnel.connectors.seatunnel.eventzilla.EventzillaSourceOptions.MAX_EVENTS;
import static org.apache.seatunnel.connectors.seatunnel.eventzilla.EventzillaSourceOptions.MAX_PAGES;
import static org.apache.seatunnel.connectors.seatunnel.eventzilla.EventzillaSourceOptions.MAX_ROWS;
import static org.apache.seatunnel.connectors.seatunnel.eventzilla.EventzillaSourceOptions.OPERATION_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.eventzilla.EventzillaSourceOptions.PAGE_SIZE;
import static org.apache.seatunnel.connectors.seatunnel.eventzilla.EventzillaSourceOptions.REQUEST_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.eventzilla.EventzillaSourceOptions.RESOURCES;
import static org.apache.seatunnel.connectors.seatunnel.eventzilla.EventzillaSourceOptions.RETRIES;
import static org.apache.seatunnel.connectors.seatunnel.eventzilla.EventzillaSourceOptions.RETRY_DELAY;
import static org.apache.seatunnel.connectors.seatunnel.eventzilla.EventzillaSourceOptions.TRUST;

/**
 * Binds account scope, selected resources and finite event/paging limits without a remote check.
 *
 * <p>Selected output and required event discovery are distinct lists in stable native order.
 */
final class EventzillaConfig implements Serializable {
    private static final long serialVersionUID = 1L;
    final String host = "www.eventzillaapi.net", token, certificate, scope;
    final List<EventzillaResource> resources, scanResources;
    final int pageSize,
            maxPages,
            maxEvents,
            maxRows,
            maxBytes,
            connectTimeout,
            requestTimeout,
            operationTimeout,
            retries,
            retryDelay;

    EventzillaConfig(ReadonlyConfig options) {
        token = credential(options, API_KEY);
        List<String> names = options.get(RESOURCES);
        if (names == null
                || names.isEmpty()
                || names.size() > 6
                || new HashSet<>(names).size() != names.size()) throw invalid(RESOURCES.key());
        Set<EventzillaResource> chosen = new HashSet<>();
        names.forEach(v -> chosen.add(EventzillaResource.find(v)));
        List<EventzillaResource> selected = new ArrayList<>(), scan = new ArrayList<>();
        boolean discover = chosen.stream().anyMatch(r -> r.child);
        for (EventzillaResource resource : EventzillaResource.values()) {
            if (chosen.contains(resource)) selected.add(resource);
            if (chosen.contains(resource) || discover && resource == EventzillaResource.EVENTS)
                scan.add(resource);
        }
        resources = List.copyOf(selected);
        scanResources = List.copyOf(scan);
        pageSize = number(options, PAGE_SIZE, 1, 100);
        maxPages = number(options, MAX_PAGES, 1, 100000);
        maxEvents = number(options, MAX_EVENTS, 1, 100000);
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
                        ("eventzilla-v2\n"
                                        + token
                                        + "\n"
                                        + String.join(
                                                ",",
                                                resources.stream()
                                                        .map(r -> r.key)
                                                        .collect(
                                                                java.util.stream.Collectors
                                                                        .toList()))
                                        + "\n"
                                        + pageSize)
                                .getBytes(StandardCharsets.UTF_8));
    }

    EventzillaSplit newSplit() {
        return new EventzillaSplit(scope);
    }

    static String parentId(String id) {
        if (id == null || id.length() > 128 || !id.matches("-?(0|[1-9][0-9]*)") || id.equals("-0"))
            throw invalid("event identity");
        return id;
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
            anchors.setCertificateEntry("eventzilla", parseCertificate(certificate));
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
        return new IllegalArgumentException("Eventzilla invalid " + key);
    }
}
