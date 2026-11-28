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
package org.apache.seatunnel.connectors.seatunnel.ebayfinance;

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

import static org.apache.seatunnel.connectors.seatunnel.ebayfinance.EbayFinanceSourceOptions.CLIENT_ID;
import static org.apache.seatunnel.connectors.seatunnel.ebayfinance.EbayFinanceSourceOptions.CLIENT_SECRET;
import static org.apache.seatunnel.connectors.seatunnel.ebayfinance.EbayFinanceSourceOptions.CONNECT_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.ebayfinance.EbayFinanceSourceOptions.END_DATE;
import static org.apache.seatunnel.connectors.seatunnel.ebayfinance.EbayFinanceSourceOptions.ENVIRONMENT;
import static org.apache.seatunnel.connectors.seatunnel.ebayfinance.EbayFinanceSourceOptions.MARKETPLACE;
import static org.apache.seatunnel.connectors.seatunnel.ebayfinance.EbayFinanceSourceOptions.MAX_BYTES;
import static org.apache.seatunnel.connectors.seatunnel.ebayfinance.EbayFinanceSourceOptions.MAX_PAGES;
import static org.apache.seatunnel.connectors.seatunnel.ebayfinance.EbayFinanceSourceOptions.OPERATION_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.ebayfinance.EbayFinanceSourceOptions.PAGE_SIZE;
import static org.apache.seatunnel.connectors.seatunnel.ebayfinance.EbayFinanceSourceOptions.REFRESH_TOKEN;
import static org.apache.seatunnel.connectors.seatunnel.ebayfinance.EbayFinanceSourceOptions.REQUEST_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.ebayfinance.EbayFinanceSourceOptions.RESOURCES;
import static org.apache.seatunnel.connectors.seatunnel.ebayfinance.EbayFinanceSourceOptions.RETRIES;
import static org.apache.seatunnel.connectors.seatunnel.ebayfinance.EbayFinanceSourceOptions.RETRY_DELAY;
import static org.apache.seatunnel.connectors.seatunnel.ebayfinance.EbayFinanceSourceOptions.SIGNING_KEY_JWE;
import static org.apache.seatunnel.connectors.seatunnel.ebayfinance.EbayFinanceSourceOptions.SIGNING_PRIVATE_KEY;
import static org.apache.seatunnel.connectors.seatunnel.ebayfinance.EbayFinanceSourceOptions.START_DATE;
import static org.apache.seatunnel.connectors.seatunnel.ebayfinance.EbayFinanceSourceOptions.TRUST;
import static org.apache.seatunnel.connectors.seatunnel.ebayfinance.EbayFinanceSourceOptions.WINDOW_DAYS;

/**
 * Binds a seller-finance scan to its environment, seller consent and frozen date scope.
 *
 * <p>Only application secret and optional signing material may rotate within the same scope.
 */
final class EbayFinanceConfig implements Serializable {
    private static final long serialVersionUID = 1L;
    final String host, tokenHost, clientId, clientSecret, refreshToken, marketplace;
    final Instant start, end;
    final List<EbayFinanceResource> resources;
    final int pageSize,
            windowDays,
            maxPages,
            maxBytes,
            connectTimeout,
            requestTimeout,
            operationTimeout,
            retries,
            retryDelay;
    final String certificate, signingPrivateKey, signingKeyJwe, scope;

    EbayFinanceConfig(ReadonlyConfig options) {
        String environment = options.get(ENVIRONMENT);
        if ("production".equals(environment)) {
            host = "apiz.ebay.com";
            tokenHost = "api.ebay.com";
        } else if ("sandbox".equals(environment)) {
            host = "apiz.sandbox.ebay.com";
            tokenHost = "api.sandbox.ebay.com";
        } else throw invalid(ENVIRONMENT.key());
        clientId = credential(options, CLIENT_ID);
        clientSecret = credential(options, CLIENT_SECRET);
        refreshToken = credential(options, REFRESH_TOKEN);
        if (clientId.indexOf(':') >= 0) throw invalid(CLIENT_ID.key());
        marketplace = options.get(MARKETPLACE);
        if (marketplace == null || !marketplace.matches("EBAY_[A-Z_]{2,24}"))
            throw invalid(MARKETPLACE.key());
        start = timestamp(options.getOptional(START_DATE).orElse(null), START_DATE);
        end = options.getOptional(END_DATE).map(value -> timestamp(value, END_DATE)).orElse(null);
        if (end != null && end.isBefore(start)) throw invalid(END_DATE.key());
        List<String> names = options.get(RESOURCES);
        if (names == null
                || names.isEmpty()
                || names.size() > 2
                || new HashSet<>(names).size() != names.size()) throw invalid(RESOURCES.key());
        List<EbayFinanceResource> selected = new ArrayList<>();
        names.forEach(name -> selected.add(EbayFinanceResource.find(name)));
        resources = List.copyOf(selected);
        pageSize = number(options, PAGE_SIZE, 1, 1000);
        windowDays = number(options, WINDOW_DAYS, 1, 365);
        maxPages = number(options, MAX_PAGES, 1, 100000);
        maxBytes = number(options, MAX_BYTES, 1024, 67108864);
        connectTimeout = number(options, CONNECT_TIMEOUT, 100, 300000);
        requestTimeout = number(options, REQUEST_TIMEOUT, 100, 300000);
        operationTimeout = number(options, OPERATION_TIMEOUT, requestTimeout, 600000);
        retries = number(options, RETRIES, 0, 8);
        retryDelay = number(options, RETRY_DELAY, 250, 600000);
        certificate = options.getOptional(TRUST).orElse(null);
        if (certificate != null) parseCertificate(certificate);
        signingPrivateKey = options.getOptional(SIGNING_PRIVATE_KEY).orElse(null);
        signingKeyJwe = options.getOptional(SIGNING_KEY_JWE).orElse(null);
        if ((signingPrivateKey == null) != (signingKeyJwe == null))
            throw invalid("paired signing configuration");
        if (signingPrivateKey != null)
            EbayFinanceSignature.validate(signingPrivateKey, signingKeyJwe);
        scope =
                fingerprint(
                        String.join(
                                        "\n",
                                        "ebayfinance-v1",
                                        host,
                                        clientId,
                                        refreshToken,
                                        marketplace,
                                        String.join(",", names),
                                        start.toString(),
                                        end == null ? "" : end.toString(),
                                        Integer.toString(pageSize),
                                        Integer.toString(windowDays))
                                .getBytes(StandardCharsets.UTF_8));
    }

    /**
     * Freezes a millisecond upper bound before assignment, including an already-empty window.
     *
     * <p>Only empty windows become terminal before acquiring any access token.
     */
    EbayFinanceSplit newSplit(Instant now) {
        Instant upper = end == null ? now.truncatedTo(ChronoUnit.MILLIS) : end;
        return new EbayFinanceSplit(
                scope, upper, start, upper.isAfter(start) ? 0 : resources.size());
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
                if (parsed.getNano() % 1000000 != 0) throw invalid(key.key());
                return parsed;
            } catch (DateTimeParseException ex) {
                throw invalid(key.key());
            }
        }
        throw invalid(key.key());
    }

    private static int number(ReadonlyConfig options, Option<Integer> key, int min, int max) {
        int value = options.get(key);
        if (value < min || value > max) {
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
            anchors.setCertificateEntry("ebayfinance", parseCertificate(certificate));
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
        return new IllegalArgumentException("EbayFinance invalid " + key);
    }
}
