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
package org.apache.seatunnel.connectors.seatunnel.coinapi;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLSocketFactory;
import javax.net.ssl.TrustManagerFactory;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.Serializable;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.format.DateTimeParseException;
import java.util.Base64;
import java.util.EnumSet;
import java.util.List;

import static org.apache.seatunnel.connectors.seatunnel.coinapi.CoinApiSourceOptions.BODY_LIMIT;
import static org.apache.seatunnel.connectors.seatunnel.coinapi.CoinApiSourceOptions.CERTIFICATE;
import static org.apache.seatunnel.connectors.seatunnel.coinapi.CoinApiSourceOptions.CONNECT_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.coinapi.CoinApiSourceOptions.END;
import static org.apache.seatunnel.connectors.seatunnel.coinapi.CoinApiSourceOptions.ENVIRONMENT;
import static org.apache.seatunnel.connectors.seatunnel.coinapi.CoinApiSourceOptions.INTERVAL;
import static org.apache.seatunnel.connectors.seatunnel.coinapi.CoinApiSourceOptions.LIMIT;
import static org.apache.seatunnel.connectors.seatunnel.coinapi.CoinApiSourceOptions.MAX_WINDOWS;
import static org.apache.seatunnel.connectors.seatunnel.coinapi.CoinApiSourceOptions.OPERATION_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.coinapi.CoinApiSourceOptions.PERIOD;
import static org.apache.seatunnel.connectors.seatunnel.coinapi.CoinApiSourceOptions.REQUEST_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.coinapi.CoinApiSourceOptions.RESOURCES;
import static org.apache.seatunnel.connectors.seatunnel.coinapi.CoinApiSourceOptions.RETRIES;
import static org.apache.seatunnel.connectors.seatunnel.coinapi.CoinApiSourceOptions.RETRY_DELAY;
import static org.apache.seatunnel.connectors.seatunnel.coinapi.CoinApiSourceOptions.SLICE_SECONDS;
import static org.apache.seatunnel.connectors.seatunnel.coinapi.CoinApiSourceOptions.START;
import static org.apache.seatunnel.connectors.seatunnel.coinapi.CoinApiSourceOptions.SYMBOL;
import static org.apache.seatunnel.connectors.seatunnel.coinapi.CoinApiSourceOptions.TOKEN;

/**
 * Validates CoinAPI history bounds, credentials and request limits.
 *
 * <p>The checkpoint scope binds resource selection, symbol, time bounds and slice sizes.
 */
final class CoinApiConfig implements Serializable {
    private static final long serialVersionUID = 1L;
    static final String API_HOST = "rest.coinapi.io";
    private static final DateTimeFormatter WIRE_INSTANT =
            new DateTimeFormatterBuilder().appendInstant(7).toFormatter();

    final String token;
    final String certificate;
    final String symbol;
    final String encodedSymbol;
    final List<CoinApiResource> resources;
    final String period;
    final Instant start;
    final Instant end;
    final int limit;
    final int sliceSeconds;
    final int maxWindows;
    final int connectTimeout;
    final int requestTimeout;
    final int operationTimeout;
    final int interval;
    final int retries;
    final int maxRetryDelay;
    final int bodyLimit;
    final String scope;

    CoinApiConfig(ReadonlyConfig options) {
        token = options.get(TOKEN);
        if (token == null
                || token.isEmpty()
                || token.length() > 8192
                || token.chars().anyMatch(c -> c < 0x21 || c > 0x7e)) {
            throw invalid(TOKEN);
        }
        if (!"production".equals(options.get(ENVIRONMENT))) {
            throw invalid(ENVIRONMENT);
        }
        symbol = options.get(SYMBOL);
        if (symbol == null
                || symbol.isBlank()
                || symbol.length() > 512
                || ".".equals(symbol)
                || "..".equals(symbol)
                || symbol.codePoints().anyMatch(Character::isISOControl)
                || !StandardCharsets.UTF_8.newEncoder().canEncode(symbol)) {
            throw invalid(SYMBOL);
        }
        encodedSymbol =
                URLEncoder.encode(symbol, StandardCharsets.UTF_8)
                        .replace("+", "%20")
                        .replace("*", "%2A");
        resources = selections(options.get(RESOURCES));
        period = options.getOptional(PERIOD).orElse(null);
        if (period == null
                ? resources.contains(CoinApiResource.OHLCV)
                : !period.matches("[A-Z0-9]{2,32}")) {
            throw invalid(PERIOD);
        }
        start = configuredTime(options, START);
        end = configuredTime(options, END);
        if (start == null) {
            throw invalid(START);
        }
        if (end != null && end.isBefore(start)) {
            throw invalid(END);
        }
        certificate = options.getOptional(CERTIFICATE).orElse(null);
        if (certificate != null) {
            parseCertificate(certificate);
        }
        limit = number(options, LIMIT, 1, 100000);
        sliceSeconds = number(options, SLICE_SECONDS, 1, 86400);
        maxWindows = number(options, MAX_WINDOWS, 1, 1000000);
        connectTimeout = number(options, CONNECT_TIMEOUT, 100, 300000);
        requestTimeout = number(options, REQUEST_TIMEOUT, 100, 300000);
        operationTimeout = number(options, OPERATION_TIMEOUT, requestTimeout, 600000);
        interval = number(options, INTERVAL, 0, 60000);
        retries = number(options, RETRIES, 0, 8);
        maxRetryDelay = number(options, RETRY_DELAY, 250, 600000);
        bodyLimit = number(options, BODY_LIMIT, 256, 16777216);
        scope =
                hash(
                        String.join(
                                "\n",
                                API_HOST,
                                hash(token),
                                hash(symbol),
                                resources.toString(),
                                String.valueOf(period),
                                format(start),
                                String.valueOf(end),
                                Integer.toString(limit),
                                Integer.toString(sliceSeconds)));
    }

    /**
     * Freezes the exclusive upper bound once when the scan is constructed.
     *
     * <p>Restore uses this saved instant independent of later wall clock changes.
     */
    CoinApiSplit newSplit(Instant now) {
        Instant current = now.minusNanos(now.getNano() % 100);
        Instant upper = end == null ? current : end;
        if (upper.isAfter(current) || start.isAfter(upper)) {
            throw invalid(END);
        }
        return new CoinApiSplit(this, upper);
    }

    static String format(Instant value) {
        return WIRE_INSTANT.format(value);
    }

    private static Instant configuredTime(ReadonlyConfig options, Option<String> key) {
        String value = options.getOptional(key).orElse(null);
        if (value == null) {
            return null;
        }
        if (!value.matches(
                        "[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\\.[0-9]{1,7})?(?:Z|[+-][0-9]{2}:[0-9]{2})?")
                || value.startsWith("0000")) {
            throw invalid(key);
        }
        try {
            String timestamp =
                    value.length() == 19
                                    || !value.endsWith("Z")
                                            && value.indexOf('+', 19) < 0
                                            && value.indexOf('-', 19) < 0
                            ? value + "Z"
                            : value;
            OffsetDateTime parsed = OffsetDateTime.parse(timestamp);
            Instant instant = parsed.toInstant();
            if (format(instant).length() != 28) {
                throw invalid(key);
            }
            return instant;
        } catch (DateTimeParseException ex) {
            throw invalid(key);
        }
    }

    private static List<CoinApiResource> selections(List<String> names) {
        if (names.isEmpty()) {
            return List.of(CoinApiResource.values());
        }
        EnumSet<CoinApiResource> selected = EnumSet.noneOf(CoinApiResource.class);
        for (String name : names) {
            CoinApiResource resource =
                    List.of(CoinApiResource.values()).stream()
                            .filter(candidate -> candidate.name.equals(name))
                            .findFirst()
                            .orElseThrow(() -> invalid(RESOURCES));
            if (!selected.add(resource)) {
                throw invalid(RESOURCES);
            }
        }
        return List.copyOf(selected);
    }

    private static int number(ReadonlyConfig options, Option<Integer> option, int min, int max) {
        int value = options.get(option);
        if (value < min || value > max) {
            throw invalid(option);
        }
        return value;
    }

    /**
     * Creates a connector-private trust store only if an explicit certificate is supplied.
     *
     * <p>The transport always enables HTTPS endpoint identification on each socket.
     */
    SSLSocketFactory socketFactory() {
        if (certificate == null) {
            return (SSLSocketFactory) SSLSocketFactory.getDefault();
        }
        try {
            KeyStore store = KeyStore.getInstance("PKCS12");
            store.load(null, null);
            store.setCertificateEntry("coinapi", parseCertificate(certificate));
            TrustManagerFactory manager =
                    TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            manager.init(store);
            SSLContext context = SSLContext.getInstance("TLS");
            context.init(null, manager.getTrustManagers(), null);
            return context.getSocketFactory();
        } catch (GeneralSecurityException | IOException ex) {
            throw invalid(CERTIFICATE);
        }
    }

    private static Certificate parseCertificate(String supplied) {
        if (supplied.length() > 65536) {
            throw invalid(CERTIFICATE);
        }
        try {
            String pem = supplied.trim();
            String prefix = "-----BEGIN CERTIFICATE-----";
            String suffix = "-----END CERTIFICATE-----";
            if (pem.startsWith(prefix) && pem.endsWith(suffix)) {
                pem = pem.substring(prefix.length(), pem.length() - suffix.length());
            }
            byte[] decoded = Base64.getDecoder().decode(pem.replaceAll("\\s+", ""));
            ByteArrayInputStream input = new ByteArrayInputStream(decoded);
            Certificate cert = CertificateFactory.getInstance("X.509").generateCertificate(input);
            if (input.available() != 0) {
                throw invalid(CERTIFICATE);
            }
            return cert;
        } catch (GeneralSecurityException | IllegalArgumentException ex) {
            throw invalid(CERTIFICATE);
        }
    }

    static String hash(String text) {
        try {
            byte[] bytes =
                    MessageDigest.getInstance("SHA-256")
                            .digest(text.getBytes(StandardCharsets.UTF_8));
            char[] hex = "0123456789abcdef".toCharArray();
            char[] result = new char[bytes.length * 2];
            for (int i = 0; i < bytes.length; i++) {
                result[2 * i] = hex[(bytes[i] & 255) >>> 4];
                result[2 * i + 1] = hex[bytes[i] & 15];
            }
            return new String(result);
        } catch (NoSuchAlgorithmException error) {
            throw new IllegalStateException("CoinAPI SHA-256 is unavailable");
        }
    }

    private static IllegalArgumentException invalid(Option<?> option) {
        return new IllegalArgumentException("Invalid CoinAPI option " + option.key());
    }
}
