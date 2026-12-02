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
package org.apache.seatunnel.connectors.seatunnel.employmenthero;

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

import static org.apache.seatunnel.connectors.seatunnel.employmenthero.EmploymentHeroSourceOptions.CLIENT_ID;
import static org.apache.seatunnel.connectors.seatunnel.employmenthero.EmploymentHeroSourceOptions.CLIENT_SECRET;
import static org.apache.seatunnel.connectors.seatunnel.employmenthero.EmploymentHeroSourceOptions.CONNECT_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.employmenthero.EmploymentHeroSourceOptions.EMPLOYEE_IDS;
import static org.apache.seatunnel.connectors.seatunnel.employmenthero.EmploymentHeroSourceOptions.MAX_BYTES;
import static org.apache.seatunnel.connectors.seatunnel.employmenthero.EmploymentHeroSourceOptions.MAX_PAGES;
import static org.apache.seatunnel.connectors.seatunnel.employmenthero.EmploymentHeroSourceOptions.MAX_SUBJECTS;
import static org.apache.seatunnel.connectors.seatunnel.employmenthero.EmploymentHeroSourceOptions.OPERATION_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.employmenthero.EmploymentHeroSourceOptions.ORGANISATION_IDS;
import static org.apache.seatunnel.connectors.seatunnel.employmenthero.EmploymentHeroSourceOptions.PAGE_SIZE;
import static org.apache.seatunnel.connectors.seatunnel.employmenthero.EmploymentHeroSourceOptions.REFRESH_TOKEN;
import static org.apache.seatunnel.connectors.seatunnel.employmenthero.EmploymentHeroSourceOptions.REQUEST_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.employmenthero.EmploymentHeroSourceOptions.RESOURCES;
import static org.apache.seatunnel.connectors.seatunnel.employmenthero.EmploymentHeroSourceOptions.RETRIES;
import static org.apache.seatunnel.connectors.seatunnel.employmenthero.EmploymentHeroSourceOptions.RETRY_DELAY;
import static org.apache.seatunnel.connectors.seatunnel.employmenthero.EmploymentHeroSourceOptions.TRUST;

/**
 * Binds native reads and discovery dependencies to one consenting application and account seed.
 *
 * <p>The application secret may rotate within the same account scope during restoration.
 */
final class EmploymentHeroConfig implements Serializable {
    private static final long serialVersionUID = 1L;
    final String host = "api.employmenthero.com", tokenHost = "oauth.employmenthero.com";
    final String clientId, clientSecret, refreshToken, certificate, scope;
    final List<EmploymentHeroResource> resources, scanResources;
    final Set<String> organisationIds, employeeIds;
    final int pageSize,
            maxPages,
            maxSubjects,
            maxBytes,
            connectTimeout,
            requestTimeout,
            operationTimeout,
            retries,
            retryDelay;

    EmploymentHeroConfig(ReadonlyConfig options) {
        clientId = credential(options, CLIENT_ID);
        clientSecret = credential(options, CLIENT_SECRET);
        refreshToken = credential(options, REFRESH_TOKEN);
        organisationIds = selection(options, ORGANISATION_IDS);
        employeeIds = selection(options, EMPLOYEE_IDS);
        List<String> names = options.get(RESOURCES);
        if (names == null
                || names.isEmpty()
                || names.size() > 10
                || new HashSet<>(names).size() != names.size()) throw invalid(RESOURCES.key());
        List<EmploymentHeroResource> selected = new ArrayList<>();
        names.forEach(v -> selected.add(EmploymentHeroResource.find(v)));
        resources = List.copyOf(selected);
        List<EmploymentHeroResource> scan = new ArrayList<>();
        scan.add(EmploymentHeroResource.ORGANISATIONS);
        if (selected.contains(EmploymentHeroResource.EMPLOYEES)
                || selected.stream().anyMatch(r -> r.level == 2))
            scan.add(EmploymentHeroResource.EMPLOYEES);
        for (EmploymentHeroResource resource : EmploymentHeroResource.values())
            if (resource != EmploymentHeroResource.ORGANISATIONS
                    && resource != EmploymentHeroResource.EMPLOYEES
                    && selected.contains(resource)) scan.add(resource);
        scanResources = List.copyOf(scan);
        pageSize = number(options, PAGE_SIZE, 1, 100);
        maxPages = number(options, MAX_PAGES, 1, 100000);
        maxSubjects = number(options, MAX_SUBJECTS, 1, 100000);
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
                                        "employmenthero-v1",
                                        clientId,
                                        refreshToken,
                                        String.join(",", names),
                                        organisationIds.stream()
                                                .sorted()
                                                .collect(java.util.stream.Collectors.joining(",")),
                                        employeeIds.stream()
                                                .sorted()
                                                .collect(java.util.stream.Collectors.joining(",")),
                                        Integer.toString(pageSize))
                                .getBytes(StandardCharsets.UTF_8));
    }

    EmploymentHeroSplit newSplit() {
        return new EmploymentHeroSplit(scope);
    }

    static String identifier(String value) {
        if (value == null
                || !value.matches(
                        "[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}"))
            throw invalid("native UUID");
        return value.toLowerCase(java.util.Locale.ROOT);
    }

    private static Set<String> selection(ReadonlyConfig options, Option<List<String>> key) {
        List<String> values = options.get(key);
        if (values == null || values.size() > 100000) throw invalid(key.key());
        Set<String> result = new HashSet<>();
        for (String value : values) {
            String id;
            try {
                id = identifier(value);
            } catch (IllegalArgumentException bad) {
                throw invalid(key.key());
            }
            if (!result.add(id)) throw invalid(key.key());
        }
        return Set.copyOf(result);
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
            anchors.setCertificateEntry("employmenthero", parseCertificate(certificate));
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
        return new IllegalArgumentException("EmploymentHero invalid " + key);
    }
}
