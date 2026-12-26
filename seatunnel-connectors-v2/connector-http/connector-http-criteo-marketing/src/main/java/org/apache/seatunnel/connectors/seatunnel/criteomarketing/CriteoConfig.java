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
package org.apache.seatunnel.connectors.seatunnel.criteomarketing;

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
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Currency;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.apache.seatunnel.connectors.seatunnel.criteomarketing.CriteoMarketingSourceOptions.ACCESS_KEY;
import static org.apache.seatunnel.connectors.seatunnel.criteomarketing.CriteoMarketingSourceOptions.ADSETS;
import static org.apache.seatunnel.connectors.seatunnel.criteomarketing.CriteoMarketingSourceOptions.ADVERTISERS;
import static org.apache.seatunnel.connectors.seatunnel.criteomarketing.CriteoMarketingSourceOptions.BODY_LIMIT;
import static org.apache.seatunnel.connectors.seatunnel.criteomarketing.CriteoMarketingSourceOptions.CERTIFICATE;
import static org.apache.seatunnel.connectors.seatunnel.criteomarketing.CriteoMarketingSourceOptions.CLIENT_SECRET;
import static org.apache.seatunnel.connectors.seatunnel.criteomarketing.CriteoMarketingSourceOptions.CONNECT_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.criteomarketing.CriteoMarketingSourceOptions.CURRENCY;
import static org.apache.seatunnel.connectors.seatunnel.criteomarketing.CriteoMarketingSourceOptions.END;
import static org.apache.seatunnel.connectors.seatunnel.criteomarketing.CriteoMarketingSourceOptions.INTERVAL;
import static org.apache.seatunnel.connectors.seatunnel.criteomarketing.CriteoMarketingSourceOptions.OPERATION_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.criteomarketing.CriteoMarketingSourceOptions.REQUEST_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.criteomarketing.CriteoMarketingSourceOptions.RESOURCES;
import static org.apache.seatunnel.connectors.seatunnel.criteomarketing.CriteoMarketingSourceOptions.RETRIES;
import static org.apache.seatunnel.connectors.seatunnel.criteomarketing.CriteoMarketingSourceOptions.RETRY_DELAY;
import static org.apache.seatunnel.connectors.seatunnel.criteomarketing.CriteoMarketingSourceOptions.ROW_LIMIT;
import static org.apache.seatunnel.connectors.seatunnel.criteomarketing.CriteoMarketingSourceOptions.START;
import static org.apache.seatunnel.connectors.seatunnel.criteomarketing.CriteoMarketingSourceOptions.WINDOW_DAYS;

/**
 * Validates Criteo Marketing configuration and freezes the scope of a bounded scan.
 *
 * <p>Only a one-way identifier derived from the OAuth client ID enters checkpoint scope.
 */
final class CriteoConfig implements Serializable {
    private static final long serialVersionUID = 1L;

    static final String API_HOST = "api.criteo.com";
    static final int MAX_ID_LENGTH = 64;

    final String clientId;
    final String clientSecret;
    final List<CriteoResource> resources;
    final LocalDate start;
    final LocalDate end;
    final String currency;
    final List<String> advertiserIds;
    final List<String> adsetIds;
    final int windowDays;
    final int rowLimit;
    final int connectTimeout;
    final int requestTimeout;
    final int operationTimeout;
    final int interval;
    final int retries;
    final int maxRetryDelay;
    final int bodyLimit;
    final String certificate;
    final String scope;

    CriteoConfig(ReadonlyConfig options) {
        clientId = credential(options, ACCESS_KEY);
        clientSecret = credential(options, CLIENT_SECRET);
        resources = selections(options.get(RESOURCES));
        start = date(options, START);
        end = date(options, END);
        currency = options.getOptional(CURRENCY).orElse(null);
        if (resources.contains(CriteoResource.REPORT)) {
            if (start == null) {
                throw invalid(START);
            }
            if (currency == null || !validCurrency(currency)) {
                throw invalid(CURRENCY);
            }
            if (end != null && end.isBefore(start)) {
                throw invalid(END);
            }
        }
        advertiserIds = identifiers(options, ADVERTISERS);
        adsetIds = identifiers(options, ADSETS);
        windowDays = number(options, WINDOW_DAYS, 1, 4);
        rowLimit = number(options, ROW_LIMIT, 1, 100000);
        connectTimeout = number(options, CONNECT_TIMEOUT, 100, 300000);
        requestTimeout = number(options, REQUEST_TIMEOUT, 100, 300000);
        operationTimeout = number(options, OPERATION_TIMEOUT, requestTimeout, 600000);
        interval = number(options, INTERVAL, 0, 60000);
        retries = number(options, RETRIES, 0, 8);
        maxRetryDelay = number(options, RETRY_DELAY, 250, 600000);
        bodyLimit = number(options, BODY_LIMIT, 256, 33554432);
        certificate = options.getOptional(CERTIFICATE).orElse(null);
        if (certificate != null) {
            parseCertificate(certificate);
        }
        scope =
                hash(
                        String.join(
                                "\n",
                                API_HOST,
                                "2026-07",
                                hash(clientId),
                                resources.toString(),
                                String.valueOf(start),
                                String.valueOf(end),
                                String.valueOf(currency),
                                advertiserIds.toString(),
                                adsetIds.toString(),
                                Integer.toString(windowDays),
                                Integer.toString(rowLimit)));
    }

    /**
     * Pins the UTC final day at initial enumeration and validates the provider retention window.
     */
    CriteoSplit newSplit(Instant now) {
        if (!resources.contains(CriteoResource.REPORT)) {
            return new CriteoSplit(this, null);
        }
        LocalDate today = now.atOffset(ZoneOffset.UTC).toLocalDate();
        LocalDate until = end == null ? today : end;
        if (start.isBefore(today.minusYears(2)) || start.isAfter(until)) {
            throw invalid(START);
        }
        if (until.isAfter(today)) {
            throw invalid(END);
        }
        return new CriteoSplit(this, until);
    }

    private static String credential(ReadonlyConfig options, Option<String> option) {
        String value = options.getOptional(option).orElse(null);
        if (value == null
                || value.isBlank()
                || value.length() > 4096
                || value.codePoints()
                        .anyMatch(c -> Character.isISOControl(c) || c >= 0xd800 && c <= 0xdfff)) {
            throw invalid(option);
        }
        return value;
    }

    private static LocalDate date(ReadonlyConfig options, Option<String> option) {
        String value = options.getOptional(option).orElse(null);
        if (value == null) {
            return null;
        }
        if (!value.matches("[0-9]{4}-[0-9]{2}-[0-9]{2}") || value.startsWith("0000")) {
            throw invalid(option);
        }
        try {
            return LocalDate.parse(value);
        } catch (DateTimeParseException ex) {
            throw invalid(option);
        }
    }

    private static boolean validCurrency(String value) {
        if (!value.matches("[A-Z]{3}") || "XXX".equals(value) || "XTS".equals(value)) {
            return false;
        }
        try {
            Currency.getInstance(value);
            return true;
        } catch (IllegalArgumentException ex) {
            return false;
        }
    }

    private static List<CriteoResource> selections(List<String> names) {
        List<CriteoResource> available = List.of(CriteoResource.values());
        if (names.isEmpty()) {
            throw invalid(RESOURCES);
        }
        List<CriteoResource> ordered = new ArrayList<>(available.size());
        for (String name : names) {
            CriteoResource resource =
                    available.stream()
                            .filter(value -> value.key.equals(name))
                            .findFirst()
                            .orElseThrow(() -> invalid(RESOURCES));
            if (ordered.contains(resource)) {
                throw invalid(RESOURCES);
            }
            ordered.add(resource);
        }
        return List.copyOf(ordered);
    }

    private static List<String> identifiers(ReadonlyConfig options, Option<List<String>> option) {
        List<String> values = options.get(option);
        Set<String> seen = new HashSet<>();
        if (values.size() > 1000) {
            throw invalid(option);
        }
        for (String id : values) {
            if (!validId(id) || !seen.add(id)) {
                throw invalid(option);
            }
        }
        return List.copyOf(values);
    }

    static boolean validId(String id) {
        return id != null && id.length() <= MAX_ID_LENGTH && id.matches("[0-9]+");
    }

    private static int number(ReadonlyConfig options, Option<Integer> option, int min, int max) {
        int value = options.get(option);
        if (value < min || value > max) {
            throw invalid(option);
        }
        return value;
    }

    /**
     * Creates a reader-local trust context while retaining HTTPS hostname verification.
     *
     * <p>A supplied certificate is the trust anchor for this source's connection.
     */
    SSLSocketFactory socketFactory() {
        if (certificate == null) {
            return (SSLSocketFactory) SSLSocketFactory.getDefault();
        }
        try {
            KeyStore anchors = KeyStore.getInstance(KeyStore.getDefaultType());
            anchors.load(null);
            anchors.setCertificateEntry("criteo", parseCertificate(certificate));
            TrustManagerFactory managers =
                    TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            managers.init(anchors);
            SSLContext ssl = SSLContext.getInstance("TLS");
            ssl.init(null, managers.getTrustManagers(), null);
            return ssl.getSocketFactory();
        } catch (GeneralSecurityException | IOException ex) {
            throw invalid(CERTIFICATE);
        }
    }

    private static Certificate parseCertificate(String text) {
        if (text.length() > 16384) {
            throw invalid(CERTIFICATE);
        }
        try {
            String normalized =
                    text.replace("-----BEGIN CERTIFICATE-----", "")
                            .replace("-----END CERTIFICATE-----", "")
                            .replaceAll("\\s+", "");
            byte[] encoded = Base64.getDecoder().decode(normalized);
            ByteArrayInputStream stream = new ByteArrayInputStream(encoded);
            Certificate anchor =
                    CertificateFactory.getInstance("X.509").generateCertificate(stream);
            if (stream.available() != 0) {
                throw invalid(CERTIFICATE);
            }
            return anchor;
        } catch (IllegalArgumentException | GeneralSecurityException ex) {
            throw invalid(CERTIFICATE);
        }
    }

    static String hash(String value) {
        try {
            byte[] bytes =
                    MessageDigest.getInstance("SHA-256")
                            .digest(value.getBytes(StandardCharsets.UTF_8));
            StringBuilder result = new StringBuilder(bytes.length * 2);
            for (byte item : bytes) {
                result.append(Character.forDigit((item >>> 4) & 15, 16));
                result.append(Character.forDigit(item & 15, 16));
            }
            return result.toString();
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException("SHA-256 is unavailable");
        }
    }

    private static IllegalArgumentException invalid(Option<?> option) {
        return new IllegalArgumentException("CriteoMarketing invalid " + option.key());
    }
}
