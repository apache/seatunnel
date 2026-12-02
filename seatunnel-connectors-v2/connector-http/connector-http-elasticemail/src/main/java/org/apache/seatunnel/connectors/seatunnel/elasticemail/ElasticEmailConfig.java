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
package org.apache.seatunnel.connectors.seatunnel.elasticemail;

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
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashSet;
import java.util.List;

import static org.apache.seatunnel.connectors.seatunnel.elasticemail.ElasticEmailSourceOptions.API_KEY;
import static org.apache.seatunnel.connectors.seatunnel.elasticemail.ElasticEmailSourceOptions.CONNECT_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.elasticemail.ElasticEmailSourceOptions.END_DATE;
import static org.apache.seatunnel.connectors.seatunnel.elasticemail.ElasticEmailSourceOptions.MAX_BYTES;
import static org.apache.seatunnel.connectors.seatunnel.elasticemail.ElasticEmailSourceOptions.MAX_PAGES;
import static org.apache.seatunnel.connectors.seatunnel.elasticemail.ElasticEmailSourceOptions.MAX_ROWS;
import static org.apache.seatunnel.connectors.seatunnel.elasticemail.ElasticEmailSourceOptions.OPERATION_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.elasticemail.ElasticEmailSourceOptions.PAGE_SIZE;
import static org.apache.seatunnel.connectors.seatunnel.elasticemail.ElasticEmailSourceOptions.REQUEST_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.elasticemail.ElasticEmailSourceOptions.RESOURCES;
import static org.apache.seatunnel.connectors.seatunnel.elasticemail.ElasticEmailSourceOptions.RETRIES;
import static org.apache.seatunnel.connectors.seatunnel.elasticemail.ElasticEmailSourceOptions.RETRY_DELAY;
import static org.apache.seatunnel.connectors.seatunnel.elasticemail.ElasticEmailSourceOptions.SCOPE_TYPE;
import static org.apache.seatunnel.connectors.seatunnel.elasticemail.ElasticEmailSourceOptions.START_DATE;
import static org.apache.seatunnel.connectors.seatunnel.elasticemail.ElasticEmailSourceOptions.STATISTICS_FROM;
import static org.apache.seatunnel.connectors.seatunnel.elasticemail.ElasticEmailSourceOptions.TRUST;

/**
 * Binds native reads to the API key, selected collections and frozen event/report ranges.
 *
 * <p>Directories stay unfiltered while the event predicate and report dates retain their own scope.
 */
final class ElasticEmailConfig implements Serializable {
    private static final long serialVersionUID = 1L;
    final String host = "api.elasticemail.com";
    final String apiKey, scopeType, certificate, scope;
    final Instant start, end, statisticsFrom;
    final List<ElasticEmailResource> resources;
    final int pageSize,
            maxPages,
            maxRows,
            maxBytes,
            connectTimeout,
            requestTimeout,
            operationTimeout,
            retries,
            retryDelay;

    ElasticEmailConfig(ReadonlyConfig options) {
        apiKey = credential(options, API_KEY);
        start = timestamp(options.getOptional(START_DATE).orElse(null), START_DATE);
        end = options.getOptional(END_DATE).map(v -> timestamp(v, END_DATE)).orElse(null);
        if (end != null && end.isBefore(start)) throw invalid(END_DATE.key());
        statisticsFrom =
                options.getOptional(STATISTICS_FROM)
                        .map(v -> timestamp(v, STATISTICS_FROM))
                        .orElse(start);
        List<String> names = options.get(RESOURCES);
        if (names == null
                || names.isEmpty()
                || names.size() > 9
                || new HashSet<>(names).size() != names.size()) throw invalid(RESOURCES.key());
        List<ElasticEmailResource> selected = new ArrayList<>();
        names.forEach(v -> selected.add(ElasticEmailResource.find(v)));
        resources = List.copyOf(selected);
        scopeType = options.getOptional(SCOPE_TYPE).orElse(null);
        if (scopeType != null && !"Personal".equals(scopeType) && !"Global".equals(scopeType)
                || scopeType == null && resources.contains(ElasticEmailResource.TEMPLATES))
            throw invalid(SCOPE_TYPE.key());
        if (resources.contains(ElasticEmailResource.STATISTICS)
                && end != null
                && statisticsFrom.isAfter(end)) throw invalid(STATISTICS_FROM.key());
        pageSize = number(options, PAGE_SIZE, 1, 1000);
        maxPages = number(options, MAX_PAGES, 1, 100000);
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
                        String.join(
                                        "\n",
                                        "elasticemail-v4",
                                        apiKey,
                                        String.join(",", names),
                                        start.toString(),
                                        end == null ? "" : end.toString(),
                                        statisticsFrom.toString(),
                                        scopeType == null ? "" : scopeType,
                                        Integer.toString(pageSize))
                                .getBytes(StandardCharsets.UTF_8));
    }

    /**
     * Freezes report and event bounds once without fabricating an out-of-range statistics report.
     *
     * <p>Empty event scans can skip that resource while full directory reads remain selected.
     */
    ElasticEmailSplit newSplit(Instant now) {
        Instant upper = end == null ? now.truncatedTo(ChronoUnit.SECONDS) : end;
        if (resources.contains(ElasticEmailResource.STATISTICS) && statisticsFrom.isAfter(upper))
            throw invalid("statistics_from exceeds frozen end_date");
        ElasticEmailSplit split = new ElasticEmailSplit(scope, upper);
        split.skipEmptyEvents(this);
        return split;
    }

    private static String credential(ReadonlyConfig options, Option<String> key) {
        String value = options.getOptional(key).orElse(null);
        if (value == null || value.length() > 4096 || !value.matches("[!-~]+")) {
            throw invalid(key.key());
        }
        return value;
    }

    private static Instant timestamp(String value, Option<String> key) {
        if (value != null && value.length() <= 64) {
            try {
                Instant parsed = OffsetDateTime.parse(value).toInstant();
                if (parsed.getNano() != 0) throw invalid(key.key());
                return parsed;
            } catch (DateTimeParseException ex) {
                throw invalid(key.key());
            }
        }
        throw invalid(key.key());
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
            anchors.setCertificateEntry("elasticemail", parseCertificate(certificate));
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
        return new IllegalArgumentException("ElasticEmail invalid " + key);
    }
}
