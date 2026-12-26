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
package org.apache.seatunnel.connectors.seatunnel.dixa;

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
import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Base64;
import java.util.concurrent.TimeUnit;

import static org.apache.seatunnel.connectors.seatunnel.dixa.DixaSourceOptions.BATCH_SIZE;
import static org.apache.seatunnel.connectors.seatunnel.dixa.DixaSourceOptions.CONNECT_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.dixa.DixaSourceOptions.END_DATE;
import static org.apache.seatunnel.connectors.seatunnel.dixa.DixaSourceOptions.MAX_BYTES;
import static org.apache.seatunnel.connectors.seatunnel.dixa.DixaSourceOptions.MAX_RECORDS;
import static org.apache.seatunnel.connectors.seatunnel.dixa.DixaSourceOptions.MAX_WINDOWS;
import static org.apache.seatunnel.connectors.seatunnel.dixa.DixaSourceOptions.MIN_INTERVAL;
import static org.apache.seatunnel.connectors.seatunnel.dixa.DixaSourceOptions.OPERATION_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.dixa.DixaSourceOptions.REQUEST_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.dixa.DixaSourceOptions.RETRIES;
import static org.apache.seatunnel.connectors.seatunnel.dixa.DixaSourceOptions.RETRY_DELAY;
import static org.apache.seatunnel.connectors.seatunnel.dixa.DixaSourceOptions.START_DATE;
import static org.apache.seatunnel.connectors.seatunnel.dixa.DixaSourceOptions.TOKEN;
import static org.apache.seatunnel.connectors.seatunnel.dixa.DixaSourceOptions.TRUST;

/**
 * Validates a fixed-origin Dixa export and the selected UTC scan bounds.
 *
 * <p>When no ending date is supplied the enumerator freezes its UTC midnight in the split.
 */
final class DixaConfig implements Serializable {
    private static final long serialVersionUID = 1L;
    static final String HOST = "exports.dixa.io";
    private static final long NATIVE_WINDOW_MS = TimeUnit.DAYS.toMillis(31);

    // Treat bearer material as job configuration. Splits carry only its scope digest.
    final String token;
    final long start;
    final Long configuredEnd;
    // The upper limit reserves one millisecond for the native lower-bound overlap.
    final long windowMillis;
    final int maxBytes;
    final int maxRecords;
    final int maxWindows;
    final int minInterval;
    final int connectTimeout;
    final int requestTimeout;
    final int operationTimeout;
    final int retries;
    final int retryDelay;
    final String certificate;
    final String scope;

    DixaConfig(ReadonlyConfig options) {
        token = options.getOptional(TOKEN).orElse(null);
        if (token == null || token.length() > 8192 || !token.matches("[A-Za-z0-9._~+/-]+=*")) {
            throw invalid(TOKEN.key());
        }
        start = date(options.getOptional(START_DATE).orElse(null), START_DATE.key());
        configuredEnd =
                options.getOptional(END_DATE)
                        .map(value -> date(value, END_DATE.key()))
                        .orElse(null);
        if (start == Long.MIN_VALUE || configuredEnd != null && configuredEnd < start) {
            throw invalid("start_date/end_date range");
        }
        int days = number(options, BATCH_SIZE, 1, 31);
        windowMillis = Math.min(TimeUnit.DAYS.toMillis(days), NATIVE_WINDOW_MS - 1);
        maxBytes = number(options, MAX_BYTES, 1024, 67108864);
        maxRecords = number(options, MAX_RECORDS, 1, 1000000);
        maxWindows = number(options, MAX_WINDOWS, 1, 1000000);
        minInterval = number(options, MIN_INTERVAL, 0, 60000);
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
                render(
                        digest().digest(
                                        ("dixa-v1\n"
                                                        + start
                                                        + "\n"
                                                        + configuredEnd
                                                        + "\n"
                                                        + days
                                                        + "\n"
                                                        + token)
                                                .getBytes(StandardCharsets.UTF_8)));
    }

    DixaSplit newSplit(Instant now) {
        long end =
                configuredEnd == null
                        ? now.atOffset(ZoneOffset.UTC)
                                .toLocalDate()
                                .atStartOfDay()
                                .toInstant(ZoneOffset.UTC)
                                .toEpochMilli()
                        : configuredEnd;
        if (end < start) {
            throw invalid("start_date/end_date range");
        }
        return new DixaSplit(scope, end, start, nextEnd(start, end));
    }

    long nextEnd(long from, long scanEnd) {
        return from > Long.MAX_VALUE - windowMillis
                ? scanEnd
                : Math.min(scanEnd, from + windowMillis);
    }

    private static long date(String value, String label) {
        if (value == null || value.length() > 80) {
            throw invalid(label);
        }
        try {
            Instant parsed =
                    value.matches("\\d{4}-\\d{2}-\\d{2}")
                            ? LocalDate.parse(value).atStartOfDay().toInstant(ZoneOffset.UTC)
                            : OffsetDateTime.parse(value).toInstant();
            if (parsed.getNano() % 1000000 != 0) {
                throw invalid(label);
            }
            return parsed.toEpochMilli();
        } catch (DateTimeException | ArithmeticException ex) {
            throw invalid(label);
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
     * Prepares installation-local trust while retaining the fixed Dixa hostname check.
     *
     * <p>The optional certificate is a single trust anchor owned by this source.
     */
    SSLSocketFactory socketFactory() {
        if (certificate == null) {
            return (SSLSocketFactory) SSLSocketFactory.getDefault();
        }
        try {
            KeyStore anchors = KeyStore.getInstance(KeyStore.getDefaultType());
            anchors.load(null, null);
            anchors.setCertificateEntry("dixa", parseCertificate(certificate));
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

    static MessageDigest digest() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException("SHA-256 is unavailable");
        }
    }

    static String render(byte[] digest) {
        return Base64.getUrlEncoder().withoutPadding().encodeToString(digest);
    }

    static IllegalArgumentException invalid(String key) {
        return new IllegalArgumentException("Dixa invalid " + key);
    }
}
