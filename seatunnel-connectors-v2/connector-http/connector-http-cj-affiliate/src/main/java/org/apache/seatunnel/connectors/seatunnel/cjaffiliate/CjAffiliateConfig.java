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
package org.apache.seatunnel.connectors.seatunnel.cjaffiliate;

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
import java.time.OffsetDateTime;
import java.time.temporal.ChronoUnit;
import java.util.Base64;

import static org.apache.seatunnel.connectors.seatunnel.cjaffiliate.CjAffiliateSourceOptions.BODY_LIMIT;
import static org.apache.seatunnel.connectors.seatunnel.cjaffiliate.CjAffiliateSourceOptions.CERTIFICATE;
import static org.apache.seatunnel.connectors.seatunnel.cjaffiliate.CjAffiliateSourceOptions.CID;
import static org.apache.seatunnel.connectors.seatunnel.cjaffiliate.CjAffiliateSourceOptions.CONNECT_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.cjaffiliate.CjAffiliateSourceOptions.END;
import static org.apache.seatunnel.connectors.seatunnel.cjaffiliate.CjAffiliateSourceOptions.INTERVAL;
import static org.apache.seatunnel.connectors.seatunnel.cjaffiliate.CjAffiliateSourceOptions.MAX_SCAN_PAGES;
import static org.apache.seatunnel.connectors.seatunnel.cjaffiliate.CjAffiliateSourceOptions.MAX_WINDOW_PAGES;
import static org.apache.seatunnel.connectors.seatunnel.cjaffiliate.CjAffiliateSourceOptions.OPERATION_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.cjaffiliate.CjAffiliateSourceOptions.REQUEST_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.cjaffiliate.CjAffiliateSourceOptions.RETRIES;
import static org.apache.seatunnel.connectors.seatunnel.cjaffiliate.CjAffiliateSourceOptions.RETRY_DELAY;
import static org.apache.seatunnel.connectors.seatunnel.cjaffiliate.CjAffiliateSourceOptions.START;
import static org.apache.seatunnel.connectors.seatunnel.cjaffiliate.CjAffiliateSourceOptions.TOKEN;
import static org.apache.seatunnel.connectors.seatunnel.cjaffiliate.CjAffiliateSourceOptions.WINDOW_DAYS;

/**
 * Validates the advertiser identity, posting interval and transport settings.
 *
 * <p>The scope binds checkpoint state to the exact query parameters and credential fingerprint.
 */
final class CjAffiliateConfig implements Serializable {
    private static final long serialVersionUID = 1L;
    static final String API_HOST = "commissions.api.cj.com";
    static final int PAGE_CAP = 10000;

    final String token;
    final String cid;
    final String certificate;
    final Instant start;
    final Instant end;
    final int windowDays;
    final int maxWindowPages;
    final int scanPages;
    final int connectTimeout;
    final int requestTimeout;
    final int operationTimeout;
    final int interval;
    final int retries;
    final int maxRetryDelay;
    final int bodyLimit;
    final String scope;

    CjAffiliateConfig(ReadonlyConfig options) {
        token = options.get(TOKEN);
        if (token == null
                || token.isEmpty()
                || token.length() > 8192
                || token.chars().anyMatch(c -> c < 0x21 || c > 0x7e)) {
            throw invalid(TOKEN);
        }
        cid = options.get(CID);
        if (cid == null || !cid.matches("[0-9]{1,64}")) {
            throw invalid(CID);
        }
        start = timestamp(options.get(START), START);
        String rawEnd = options.getOptional(END).orElse(null);
        end = rawEnd == null ? null : timestamp(rawEnd, END);
        if (end != null && end.isBefore(start)) {
            throw invalid(END);
        }
        windowDays = number(options, WINDOW_DAYS, 1, 31);
        maxWindowPages = number(options, MAX_WINDOW_PAGES, 1, 100000);
        scanPages = number(options, MAX_SCAN_PAGES, 1, 1000000);
        connectTimeout = number(options, CONNECT_TIMEOUT, 100, 300000);
        requestTimeout = number(options, REQUEST_TIMEOUT, 100, 300000);
        operationTimeout = number(options, OPERATION_TIMEOUT, requestTimeout, 600000);
        interval = number(options, INTERVAL, 0, 60000);
        retries = number(options, RETRIES, 0, 8);
        maxRetryDelay = number(options, RETRY_DELAY, 250, 600000);
        bodyLimit = number(options, BODY_LIMIT, 256, 16777216);
        certificate = options.getOptional(CERTIFICATE).orElse(null);
        if (certificate != null) {
            parseCertificate(certificate);
        }
        scope =
                hash(
                        String.join(
                                "\n",
                                API_HOST,
                                hash(token),
                                cid,
                                start.toString(),
                                String.valueOf(end),
                                Integer.toString(windowDays)));
    }

    /**
     * Freezes the exclusive posting bound before assigning the scan to its reader.
     *
     * <p>The default clock value is rounded to whole seconds once per new scan.
     */
    CjAffiliateSplit newSplit(Instant now) {
        Instant upper = end == null ? now.truncatedTo(ChronoUnit.SECONDS) : end;
        if (upper.isBefore(start) || upper.isAfter(now)) {
            throw invalid(END);
        }
        return new CjAffiliateSplit(this, upper);
    }

    private static Instant timestamp(String value, Option<String> option) {
        if (value == null
                || value.length() > 40
                || !value.matches("[0-9]{4}-[0-9]{2}-[0-9]{2}T.*")
                || value.startsWith("0000")) {
            throw invalid(option);
        }
        try {
            Instant time = OffsetDateTime.parse(value).toInstant();
            if (time.getNano() != 0) {
                throw invalid(option);
            }
            return time;
        } catch (DateTimeException ex) {
            throw invalid(option);
        }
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
            store.setCertificateEntry("cj-affiliate", parseCertificate(certificate));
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
            throw new IllegalStateException("CJ Affiliate SHA-256 is unavailable");
        }
    }

    private static IllegalArgumentException invalid(Option<?> option) {
        return new IllegalArgumentException("Invalid CJ Affiliate option " + option.key());
    }
}
