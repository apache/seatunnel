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
package org.apache.seatunnel.connectors.seatunnel.exchangeratesapi;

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
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;

import static org.apache.seatunnel.connectors.seatunnel.exchangeratesapi.ExchangeRatesApiSourceOptions.ACCESS_KEY;
import static org.apache.seatunnel.connectors.seatunnel.exchangeratesapi.ExchangeRatesApiSourceOptions.BASE;
import static org.apache.seatunnel.connectors.seatunnel.exchangeratesapi.ExchangeRatesApiSourceOptions.CONNECT_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.exchangeratesapi.ExchangeRatesApiSourceOptions.END_DATE;
import static org.apache.seatunnel.connectors.seatunnel.exchangeratesapi.ExchangeRatesApiSourceOptions.IGNORE_WEEKENDS;
import static org.apache.seatunnel.connectors.seatunnel.exchangeratesapi.ExchangeRatesApiSourceOptions.MAX_BYTES;
import static org.apache.seatunnel.connectors.seatunnel.exchangeratesapi.ExchangeRatesApiSourceOptions.MAX_DAYS;
import static org.apache.seatunnel.connectors.seatunnel.exchangeratesapi.ExchangeRatesApiSourceOptions.MAX_RATES;
import static org.apache.seatunnel.connectors.seatunnel.exchangeratesapi.ExchangeRatesApiSourceOptions.MODE;
import static org.apache.seatunnel.connectors.seatunnel.exchangeratesapi.ExchangeRatesApiSourceOptions.OPERATION_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.exchangeratesapi.ExchangeRatesApiSourceOptions.REQUEST_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.exchangeratesapi.ExchangeRatesApiSourceOptions.RETRIES;
import static org.apache.seatunnel.connectors.seatunnel.exchangeratesapi.ExchangeRatesApiSourceOptions.RETRY_DELAY;
import static org.apache.seatunnel.connectors.seatunnel.exchangeratesapi.ExchangeRatesApiSourceOptions.START_DATE;
import static org.apache.seatunnel.connectors.seatunnel.exchangeratesapi.ExchangeRatesApiSourceOptions.SYMBOLS;
import static org.apache.seatunnel.connectors.seatunnel.exchangeratesapi.ExchangeRatesApiSourceOptions.TRUST;

/**
 * Binds the fixed marketplace gateway, request mode and date/symbol scope to frozen UTC bounds.
 *
 * <p>Credentials from other gateway products are never retried at a different origin.
 */
final class ExchangeRatesApiConfig implements Serializable {
    private static final long serialVersionUID = 1L;
    final String host = "api.apilayer.com", token, certificate, scope, base;
    final LocalDate start, end;
    final boolean latest, ignoreWeekends;
    final List<String> symbols;
    final int maxDays,
            maxRates,
            maxBytes,
            connectTimeout,
            requestTimeout,
            operationTimeout,
            retries,
            retryDelay;

    ExchangeRatesApiConfig(ReadonlyConfig options) {
        token = credential(options, ACCESS_KEY);
        String mode = options.get(MODE);
        if (!"historical".equals(mode) && !"latest".equals(mode)) throw invalid(MODE.key());
        latest = mode.equals("latest");
        Boolean ignore = options.get(IGNORE_WEEKENDS);
        if (ignore == null) throw invalid(IGNORE_WEEKENDS.key());
        ignoreWeekends = ignore;
        start = date(options.getOptional(START_DATE).orElse(null), START_DATE.key());
        end = options.getOptional(END_DATE).map(v -> date(v, END_DATE.key())).orElse(null);
        if (end != null && end.isBefore(start)) throw invalid(END_DATE.key());
        if (!latest && start.isBefore(LocalDate.of(1999, 1, 1))) throw invalid(START_DATE.key());
        base = options.getOptional(BASE).orElse(null);
        if (base != null && !currency(base)) throw invalid(BASE.key());
        List<String> names = options.get(SYMBOLS);
        if (names == null
                || names.size() > 200
                || new HashSet<>(names).size() != names.size()
                || names.stream().anyMatch(v -> !currency(v))) throw invalid(SYMBOLS.key());
        List<String> sorted = new ArrayList<>(names);
        Collections.sort(sorted);
        symbols = List.copyOf(sorted);
        maxDays = number(options, MAX_DAYS, 1, 100000);
        maxRates = number(options, MAX_RATES, 1, 10000);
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
                                        "marketplace-exchangerates-data",
                                        token,
                                        mode,
                                        start.toString(),
                                        end == null ? "" : end.toString(),
                                        base == null ? "" : base,
                                        Boolean.toString(ignoreWeekends),
                                        String.join(",", symbols))
                                .getBytes(StandardCharsets.UTF_8));
    }

    static boolean currency(String value) {
        return value != null && value.matches("[A-Z]{3}");
    }

    static boolean weekend(LocalDate date) {
        return date.getDayOfWeek().getValue() >= 6;
    }

    static LocalDate date(String value, String key) {
        if (value == null || !value.matches("[0-9]{4}-[0-9]{2}-[0-9]{2}")) throw invalid(key);
        try {
            return LocalDate.parse(value);
        } catch (DateTimeParseException bad) {
            throw invalid(key);
        }
    }

    LocalDate expectedEnd(LocalDate today) {
        return end == null ? (latest ? today : today.minusDays(1)) : end;
    }

    void bounds(LocalDate today, LocalDate upper) {
        if (upper.isAfter(latest ? today : today.minusDays(1)))
            throw invalid(END_DATE.key() + " exceeds available UTC date boundary");
        if (!latest
                && !upper.isBefore(start)
                && ChronoUnit.DAYS.between(start, upper) + 1 > maxDays)
            throw invalid(MAX_DAYS.key());
    }

    String boundScope(LocalDate today, LocalDate upper) {
        return fingerprint((scope + "\n" + today + "\n" + upper).getBytes(StandardCharsets.UTF_8));
    }

    ExchangeRatesApiSplit newSplit(LocalDate today) {
        LocalDate upper = expectedEnd(today);
        bounds(today, upper);
        ExchangeRatesApiSplit split =
                new ExchangeRatesApiSplit(boundScope(today, upper), today, upper, start);
        split.normalize(this);
        return split;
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
            anchors.setCertificateEntry("exchangeratesapi", parseCertificate(certificate));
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
        return new IllegalArgumentException("ExchangeRatesApi invalid " + key);
    }
}
