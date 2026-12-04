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
package org.apache.seatunnel.connectors.seatunnel.coinmarketcap;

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
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeParseException;
import java.time.temporal.ChronoUnit;
import java.util.Base64;
import java.util.EnumSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Pattern;

import static org.apache.seatunnel.connectors.seatunnel.coinmarketcap.CoinMarketCapSourceOptions.BODY_LIMIT;
import static org.apache.seatunnel.connectors.seatunnel.coinmarketcap.CoinMarketCapSourceOptions.CERTIFICATE;
import static org.apache.seatunnel.connectors.seatunnel.coinmarketcap.CoinMarketCapSourceOptions.CONNECT_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.coinmarketcap.CoinMarketCapSourceOptions.CONVERT_SYMBOLS;
import static org.apache.seatunnel.connectors.seatunnel.coinmarketcap.CoinMarketCapSourceOptions.DATA_TYPE;
import static org.apache.seatunnel.connectors.seatunnel.coinmarketcap.CoinMarketCapSourceOptions.INTERVAL;
import static org.apache.seatunnel.connectors.seatunnel.coinmarketcap.CoinMarketCapSourceOptions.MAX_PAGES;
import static org.apache.seatunnel.connectors.seatunnel.coinmarketcap.CoinMarketCapSourceOptions.MAX_SCAN_PAGES;
import static org.apache.seatunnel.connectors.seatunnel.coinmarketcap.CoinMarketCapSourceOptions.OPERATION_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.coinmarketcap.CoinMarketCapSourceOptions.PAGE_SIZE;
import static org.apache.seatunnel.connectors.seatunnel.coinmarketcap.CoinMarketCapSourceOptions.QUOTES_COUNT;
import static org.apache.seatunnel.connectors.seatunnel.coinmarketcap.CoinMarketCapSourceOptions.QUOTES_END;
import static org.apache.seatunnel.connectors.seatunnel.coinmarketcap.CoinMarketCapSourceOptions.QUOTES_INTERVAL;
import static org.apache.seatunnel.connectors.seatunnel.coinmarketcap.CoinMarketCapSourceOptions.QUOTES_START;
import static org.apache.seatunnel.connectors.seatunnel.coinmarketcap.CoinMarketCapSourceOptions.REQUEST_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.coinmarketcap.CoinMarketCapSourceOptions.RESOURCES;
import static org.apache.seatunnel.connectors.seatunnel.coinmarketcap.CoinMarketCapSourceOptions.RETRIES;
import static org.apache.seatunnel.connectors.seatunnel.coinmarketcap.CoinMarketCapSourceOptions.RETRY_DELAY;
import static org.apache.seatunnel.connectors.seatunnel.coinmarketcap.CoinMarketCapSourceOptions.SNAPSHOT_DATE;
import static org.apache.seatunnel.connectors.seatunnel.coinmarketcap.CoinMarketCapSourceOptions.SYMBOLS;
import static org.apache.seatunnel.connectors.seatunnel.coinmarketcap.CoinMarketCapSourceOptions.TOKEN;

/**
 * Validates CoinMarketCap mode, market queries, credentials and request limits.
 *
 * <p>The checkpoint scope binds query identity and the effective pagination size.
 */
final class CoinMarketCapConfig implements Serializable {
    private static final long serialVersionUID = 1L;
    static final String API_HOST = "pro-api.coinmarketcap.com";
    private static final Pattern SYMBOL = Pattern.compile("[0-9A-Za-z$@-]{1,32}");
    private static final Set<String> INTERVALS =
            Set.of(
                    "hourly", "daily", "weekly", "monthly", "yearly", "5m", "10m", "15m", "30m",
                    "45m", "1h", "2h", "3h", "4h", "6h", "12h", "24h", "1d", "2d", "3d", "7d",
                    "14d", "15d", "30d", "60d", "90d", "365d");

    final String token;
    final String dataType;
    final String certificate;
    final boolean historical;
    final boolean quoteHistory;
    final List<CoinMarketCapResource> resources;
    final List<String> symbols;
    final List<String> conversions;
    final LocalDate snapshotDate;
    final Instant quotesStart;
    final Instant quotesEnd;
    final int quotesCount;
    final String quotesInterval;
    final int pageSize;
    final int maxPages;
    final int scanPages;
    final int connectTimeout;
    final int requestTimeout;
    final int operationTimeout;
    final int interval;
    final int retries;
    final int maxRetryDelay;
    final int bodyLimit;
    final String scope;

    CoinMarketCapConfig(ReadonlyConfig options) {
        token = options.get(TOKEN);
        if (token == null
                || token.isEmpty()
                || token.length() > 8192
                || token.chars().anyMatch(c -> c < 0x21 || c > 0x7e)) {
            throw invalid(TOKEN);
        }
        dataType = options.get(DATA_TYPE);
        if (!"latest".equals(dataType) && !"historical".equals(dataType)) {
            throw invalid(DATA_TYPE);
        }
        historical = "historical".equals(dataType);
        resources = selections(options.get(RESOURCES));
        quoteHistory = historical && resources.contains(CoinMarketCapResource.QUOTES);
        symbols = symbolList(options, SYMBOLS, 100);
        if (resources.contains(CoinMarketCapResource.QUOTES) && symbols.isEmpty()) {
            throw invalid(SYMBOLS);
        }
        conversions = symbolList(options, CONVERT_SYMBOLS, 3);
        snapshotDate = date(options);
        if (historical
                && resources.contains(CoinMarketCapResource.LISTING)
                && snapshotDate == null) {
            throw invalid(SNAPSHOT_DATE);
        }
        quotesStart = timestamp(options, QUOTES_START);
        quotesEnd = timestamp(options, QUOTES_END);
        if (quotesStart != null && quotesEnd != null && quotesStart.isAfter(quotesEnd)) {
            throw invalid(QUOTES_END);
        }
        quotesCount = number(options, QUOTES_COUNT, 1, 10000);
        quotesInterval = options.get(QUOTES_INTERVAL);
        if (!INTERVALS.contains(quotesInterval)) {
            throw invalid(QUOTES_INTERVAL);
        }
        certificate = options.getOptional(CERTIFICATE).orElse(null);
        if (certificate != null) {
            parseCertificate(certificate);
        }
        pageSize = number(options, PAGE_SIZE, 1, 5000);
        maxPages = number(options, MAX_PAGES, 1, 100000);
        scanPages = number(options, MAX_SCAN_PAGES, 1, 1000000);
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
                                dataType,
                                resources.toString(),
                                symbols.toString(),
                                conversions.toString(),
                                String.valueOf(snapshotDate),
                                String.valueOf(quotesStart),
                                String.valueOf(quotesEnd),
                                String.valueOf(quotesCount),
                                quotesInterval,
                                Integer.toString(pageSize)));
    }

    /**
     * Resolves the historical quote upper bound before assigning the bounded scan.
     *
     * <p>A recovery reuses this bound and the configured listing snapshot date.
     */
    CoinMarketCapSplit newSplit(Instant now) {
        if (historical
                && resources.contains(CoinMarketCapResource.LISTING)
                && !snapshotDate.isBefore(now.atOffset(ZoneOffset.UTC).toLocalDate())) {
            throw invalid(SNAPSHOT_DATE);
        }
        Instant end = null;
        if (quoteHistory) {
            end = quotesEnd == null ? now.truncatedTo(ChronoUnit.MILLIS) : quotesEnd;
            if (end.isAfter(now) || quotesStart != null && quotesStart.isAfter(end)) {
                throw invalid(QUOTES_END);
            }
        }
        return new CoinMarketCapSplit(this, end);
    }

    private static LocalDate date(ReadonlyConfig options) {
        String value = options.getOptional(SNAPSHOT_DATE).orElse(null);
        if (value == null) {
            return null;
        }
        if (!value.matches("[0-9]{4}-[0-9]{2}-[0-9]{2}") || value.startsWith("0000")) {
            throw invalid(SNAPSHOT_DATE);
        }
        try {
            return LocalDate.parse(value);
        } catch (DateTimeParseException ex) {
            throw invalid(SNAPSHOT_DATE);
        }
    }

    private static Instant timestamp(ReadonlyConfig options, Option<String> option) {
        String value = options.getOptional(option).orElse(null);
        if (value == null) {
            return null;
        }
        try {
            if (value.length() > 40
                    || !value.matches("[0-9]{4}-[0-9]{2}-[0-9]{2}T.*")
                    || value.startsWith("0000")) {
                throw invalid(option);
            }
            return OffsetDateTime.parse(value).toInstant();
        } catch (DateTimeParseException ex) {
            throw invalid(option);
        }
    }

    private static List<String> symbolList(
            ReadonlyConfig options, Option<List<String>> key, int limit) {
        List<String> supplied = options.get(key);
        if (supplied.size() > limit) {
            throw invalid(key);
        }
        Set<String> result = new LinkedHashSet<>();
        for (String symbol : supplied) {
            if (symbol == null
                    || !SYMBOL.matcher(symbol).matches()
                    || !result.add(symbol.toUpperCase(Locale.ROOT))) {
                throw invalid(key);
            }
        }
        return List.copyOf(result);
    }

    private static List<CoinMarketCapResource> selections(List<String> names) {
        List<CoinMarketCapResource> available = List.of(CoinMarketCapResource.values());
        if (names.isEmpty()) {
            return available;
        }
        EnumSet<CoinMarketCapResource> result = EnumSet.noneOf(CoinMarketCapResource.class);
        for (String name : names) {
            CoinMarketCapResource found =
                    available.stream()
                            .filter(resource -> resource.name.equals(name))
                            .findFirst()
                            .orElseThrow(() -> invalid(RESOURCES));
            if (!result.add(found)) {
                throw invalid(RESOURCES);
            }
        }
        return List.copyOf(result);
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
            store.setCertificateEntry("coinmarketcap", parseCertificate(certificate));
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
            throw new IllegalStateException("CoinMarketCap SHA-256 is unavailable");
        }
    }

    private static IllegalArgumentException invalid(Option<?> option) {
        return new IllegalArgumentException("Invalid CoinMarketCap option " + option.key());
    }
}
