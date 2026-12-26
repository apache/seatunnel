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
package org.apache.seatunnel.connectors.seatunnel.everhour;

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
import java.time.LocalDate;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.apache.seatunnel.connectors.seatunnel.everhour.EverhourSourceOptions.API_KEY;
import static org.apache.seatunnel.connectors.seatunnel.everhour.EverhourSourceOptions.CONNECT_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.everhour.EverhourSourceOptions.END_DATE;
import static org.apache.seatunnel.connectors.seatunnel.everhour.EverhourSourceOptions.MAX_BYTES;
import static org.apache.seatunnel.connectors.seatunnel.everhour.EverhourSourceOptions.MAX_PAGES;
import static org.apache.seatunnel.connectors.seatunnel.everhour.EverhourSourceOptions.MAX_PROJECTS;
import static org.apache.seatunnel.connectors.seatunnel.everhour.EverhourSourceOptions.MAX_ROWS;
import static org.apache.seatunnel.connectors.seatunnel.everhour.EverhourSourceOptions.OPERATION_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.everhour.EverhourSourceOptions.PAGE_SIZE;
import static org.apache.seatunnel.connectors.seatunnel.everhour.EverhourSourceOptions.REQUEST_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.everhour.EverhourSourceOptions.RESOURCES;
import static org.apache.seatunnel.connectors.seatunnel.everhour.EverhourSourceOptions.RETRIES;
import static org.apache.seatunnel.connectors.seatunnel.everhour.EverhourSourceOptions.RETRY_DELAY;
import static org.apache.seatunnel.connectors.seatunnel.everhour.EverhourSourceOptions.START_DATE;
import static org.apache.seatunnel.connectors.seatunnel.everhour.EverhourSourceOptions.TRUST;

/**
 * Binds account, project discovery and explicit inclusive time windows to one source scope.
 *
 * <p>Time selections cannot silently fall back to the provider's current-day default.
 */
final class EverhourConfig implements Serializable {
    private static final long serialVersionUID = 1L;
    final String host = "api.everhour.com", token, certificate, scope;
    final LocalDate start, end;
    final List<EverhourResource> resources, scanResources;
    final int pageSize,
            maxPages,
            maxProjects,
            maxRows,
            maxBytes,
            connectTimeout,
            requestTimeout,
            operationTimeout,
            retries,
            retryDelay;

    EverhourConfig(ReadonlyConfig options) {
        token = credential(options, API_KEY);
        List<String> names = options.get(RESOURCES);
        if (names == null
                || names.isEmpty()
                || names.size() > 6
                || new HashSet<>(names).size() != names.size()) throw invalid(RESOURCES.key());
        Set<EverhourResource> chosen = new HashSet<>();
        names.forEach(v -> chosen.add(EverhourResource.find(v)));
        List<EverhourResource> selected = new ArrayList<>(), scan = new ArrayList<>();
        boolean discover = chosen.stream().anyMatch(r -> r.child);
        for (EverhourResource resource : EverhourResource.values()) {
            if (chosen.contains(resource)) selected.add(resource);
            if (chosen.contains(resource) || discover && resource == EverhourResource.PROJECTS)
                scan.add(resource);
        }
        resources = List.copyOf(selected);
        scanResources = List.copyOf(scan);
        String first = options.getOptional(START_DATE).orElse(null),
                last = options.getOptional(END_DATE).orElse(null);
        if ((first == null) != (last == null)
                || first == null && resources.stream().anyMatch(r -> r.dated))
            throw invalid("start_date and end_date required together for time resources");
        start = first == null ? null : date(first, START_DATE.key());
        end = last == null ? null : date(last, END_DATE.key());
        if (start != null && end.isBefore(start)) throw invalid(END_DATE.key());
        pageSize = number(options, PAGE_SIZE, 1, 100);
        maxPages = number(options, MAX_PAGES, 1, 100000);
        maxProjects = number(options, MAX_PROJECTS, 1, 100000);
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
                        ("everhour-current\n"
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
                                        + pageSize
                                        + "\n"
                                        + (start == null ? "" : start.toString())
                                        + "\n"
                                        + (end == null ? "" : end.toString()))
                                .getBytes(StandardCharsets.UTF_8));
    }

    EverhourSplit newSplit() {
        return new EverhourSplit(scope);
    }

    static LocalDate date(String text, String key) {
        if (text == null || !text.matches("[0-9]{4}-[0-9]{2}-[0-9]{2}")) throw invalid(key);
        try {
            return LocalDate.parse(text);
        } catch (DateTimeParseException bad) {
            throw invalid(key);
        }
    }

    static String parentId(String id) {
        if (id == null
                || id.isBlank()
                || id.length() > 512
                || id.equals(".")
                || id.equals("..")
                || id.indexOf('/') >= 0
                || id.indexOf('\\') >= 0
                || id.chars().anyMatch(Character::isISOControl)
                || !StandardCharsets.UTF_8.newEncoder().canEncode(id))
            throw invalid("project identity");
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
            anchors.setCertificateEntry("everhour", parseCertificate(certificate));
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
        return new IllegalArgumentException("Everhour invalid " + key);
    }
}
