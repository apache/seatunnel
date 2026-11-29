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
package org.apache.seatunnel.connectors.seatunnel.facebookpages;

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
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.ResolverStyle;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;

import static org.apache.seatunnel.connectors.seatunnel.facebookpages.FacebookPagesSourceOptions.ACCESS_TOKEN;
import static org.apache.seatunnel.connectors.seatunnel.facebookpages.FacebookPagesSourceOptions.API_VERSION;
import static org.apache.seatunnel.connectors.seatunnel.facebookpages.FacebookPagesSourceOptions.CONNECT_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.facebookpages.FacebookPagesSourceOptions.END_DATE;
import static org.apache.seatunnel.connectors.seatunnel.facebookpages.FacebookPagesSourceOptions.MAX_BYTES;
import static org.apache.seatunnel.connectors.seatunnel.facebookpages.FacebookPagesSourceOptions.MAX_PAGES;
import static org.apache.seatunnel.connectors.seatunnel.facebookpages.FacebookPagesSourceOptions.MAX_PARENTS;
import static org.apache.seatunnel.connectors.seatunnel.facebookpages.FacebookPagesSourceOptions.MAX_ROWS;
import static org.apache.seatunnel.connectors.seatunnel.facebookpages.FacebookPagesSourceOptions.MAX_WINDOWS;
import static org.apache.seatunnel.connectors.seatunnel.facebookpages.FacebookPagesSourceOptions.OPERATION_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.facebookpages.FacebookPagesSourceOptions.PAGE_FIELDS;
import static org.apache.seatunnel.connectors.seatunnel.facebookpages.FacebookPagesSourceOptions.PAGE_ID;
import static org.apache.seatunnel.connectors.seatunnel.facebookpages.FacebookPagesSourceOptions.PAGE_METRICS;
import static org.apache.seatunnel.connectors.seatunnel.facebookpages.FacebookPagesSourceOptions.PAGE_SIZE;
import static org.apache.seatunnel.connectors.seatunnel.facebookpages.FacebookPagesSourceOptions.PERIOD;
import static org.apache.seatunnel.connectors.seatunnel.facebookpages.FacebookPagesSourceOptions.POST_FIELDS;
import static org.apache.seatunnel.connectors.seatunnel.facebookpages.FacebookPagesSourceOptions.POST_METRICS;
import static org.apache.seatunnel.connectors.seatunnel.facebookpages.FacebookPagesSourceOptions.POST_START;
import static org.apache.seatunnel.connectors.seatunnel.facebookpages.FacebookPagesSourceOptions.REEL_METRICS;
import static org.apache.seatunnel.connectors.seatunnel.facebookpages.FacebookPagesSourceOptions.REQUEST_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.facebookpages.FacebookPagesSourceOptions.RESOURCES;
import static org.apache.seatunnel.connectors.seatunnel.facebookpages.FacebookPagesSourceOptions.RETRIES;
import static org.apache.seatunnel.connectors.seatunnel.facebookpages.FacebookPagesSourceOptions.RETRY_DELAY;
import static org.apache.seatunnel.connectors.seatunnel.facebookpages.FacebookPagesSourceOptions.START_DATE;
import static org.apache.seatunnel.connectors.seatunnel.facebookpages.FacebookPagesSourceOptions.TOKEN_TYPE;
import static org.apache.seatunnel.connectors.seatunnel.facebookpages.FacebookPagesSourceOptions.TRUST;
import static org.apache.seatunnel.connectors.seatunnel.facebookpages.FacebookPagesSourceOptions.VIDEO_METRICS;

/**
 * Binds fixed-origin native fields, metrics, discovery and frozen time scopes to one account.
 *
 * <p>Optional historical Page Insights windows never turn a default native window into full
 * history.
 */
final class FacebookPagesConfig implements Serializable {
    private static final long serialVersionUID = 1L;
    final String host = "graph.facebook.com",
            token,
            certificate,
            scope,
            pageId,
            version,
            tokenType,
            period;
    final Instant start, end, postStart;
    final List<FacebookPagesResource> resources, scanResources;
    final List<String> pageFields, postFields, pageMetrics, postMetrics, videoMetrics, reelMetrics;
    final int pageSize,
            maxPages,
            maxParents,
            maxWindows,
            maxRows,
            maxBytes,
            connectTimeout,
            requestTimeout,
            operationTimeout,
            retries,
            retryDelay;

    FacebookPagesConfig(ReadonlyConfig options) {
        token = credential(options, ACCESS_TOKEN);
        pageId = id(options.getOptional(PAGE_ID).orElse(null));
        version = options.get(API_VERSION);
        if (version == null || !version.matches("v[1-9][0-9]{0,2}\\.0"))
            throw invalid(API_VERSION.key());
        tokenType = options.get(TOKEN_TYPE);
        if (!"page".equals(tokenType) && !"user".equals(tokenType)) throw invalid(TOKEN_TYPE.key());
        start = options.getOptional(START_DATE).map(v -> instant(v, START_DATE.key())).orElse(null);
        postStart =
                options.getOptional(POST_START).map(v -> instant(v, POST_START.key())).orElse(null);
        end = options.getOptional(END_DATE).map(v -> instant(v, END_DATE.key())).orElse(null);
        if (end != null
                && (start == null && postStart == null
                        || start != null && !end.isAfter(start)
                        || postStart != null && !end.isAfter(postStart)))
            throw invalid(END_DATE.key());
        period = options.getOptional(PERIOD).orElse(null);
        if (period != null
                && !java.util.Set.of(
                                "day", "week", "days_28", "month", "lifetime", "total_over_range")
                        .contains(period)) throw invalid(PERIOD.key());
        pageFields = names(options, PAGE_FIELDS, true);
        postFields = names(options, POST_FIELDS, true);
        pageMetrics = names(options, PAGE_METRICS, false);
        postMetrics = names(options, POST_METRICS, false);
        videoMetrics = names(options, VIDEO_METRICS, false);
        reelMetrics = names(options, REEL_METRICS, false);
        List<String> names = options.get(RESOURCES);
        if (names == null || names.isEmpty() || new HashSet<>(names).size() != names.size())
            throw invalid(RESOURCES.key());
        EnumSet<FacebookPagesResource> chosen = EnumSet.noneOf(FacebookPagesResource.class);
        for (String name : names) {
            FacebookPagesResource found = null;
            for (FacebookPagesResource r : FacebookPagesResource.values())
                if (!r.hidden && r.key.equals(name)) found = r;
            if (found == null) throw invalid(RESOURCES.key());
            chosen.add(found);
        }
        resources = List.copyOf(chosen);
        EnumSet<FacebookPagesResource> scans = chosen.clone();
        for (FacebookPagesResource r : resources) if (r.parent() != null) scans.add(r.parent());
        scanResources = List.copyOf(scans);
        pageSize = number(options, PAGE_SIZE, 1, 100);
        maxPages = number(options, MAX_PAGES, 1, 100000);
        maxParents = number(options, MAX_PARENTS, 1, 100000);
        maxWindows = number(options, MAX_WINDOWS, 1, 100000);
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
                                        host,
                                        token,
                                        pageId,
                                        version,
                                        tokenType,
                                        resources.toString(),
                                        String.valueOf(start),
                                        String.valueOf(end),
                                        String.valueOf(postStart),
                                        String.valueOf(period),
                                        pageFields.toString(),
                                        postFields.toString(),
                                        pageMetrics.toString(),
                                        postMetrics.toString(),
                                        videoMetrics.toString(),
                                        reelMetrics.toString(),
                                        Integer.toString(pageSize))
                                .getBytes(StandardCharsets.UTF_8));
    }

    static String id(String value) {
        if (value == null
                || value.equals(".")
                || value.equals("..")
                || !value.matches("[A-Za-z0-9_.-]{1,512}")) throw invalid("page_id or parent id");
        return value;
    }

    static List<String> names(
            ReadonlyConfig options, Option<List<String>> option, boolean identity) {
        List<String> list = options.get(option);
        if (list == null
                || list.isEmpty()
                || list.size() > 200
                || new HashSet<>(list).size() != list.size()
                || list.stream()
                        .anyMatch(v -> v == null || !v.matches("[A-Za-z][A-Za-z0-9_]{0,127}")))
            throw invalid(option.key());
        LinkedHashSet<String> fields = new LinkedHashSet<>(list);
        if (identity) fields.add("id");
        List<String> sorted = new ArrayList<>(fields);
        Collections.sort(sorted);
        if (String.join(",", sorted).length() > 8192) throw invalid(option.key());
        return List.copyOf(sorted);
    }

    static Instant instant(String value, String key) {
        if (value == null
                || !value.matches("[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z"))
            throw invalid(key);
        try {
            return LocalDateTime.parse(
                            value.substring(0, 19),
                            DateTimeFormatter.ofPattern("uuuu-MM-dd'T'HH:mm:ss")
                                    .withResolverStyle(ResolverStyle.STRICT))
                    .toInstant(ZoneOffset.UTC);
        } catch (DateTimeException bad) {
            throw invalid(key);
        }
    }

    String boundScope(Instant upper) {
        return fingerprint((scope + "\n" + upper).getBytes(StandardCharsets.UTF_8));
    }

    int windows(Instant upper) {
        if (start == null || !resources.contains(FacebookPagesResource.PAGE_INSIGHTS)) return 1;
        if (!upper.isAfter(start)) return 0;
        long seconds = java.time.Duration.between(start, upper).getSeconds(),
                count = (seconds + 7775999) / 7776000;
        if (count > maxWindows) throw invalid("max_windows");
        return (int) count;
    }

    FacebookPagesSplit newSplit(Instant now) {
        Instant upper = end == null ? now.truncatedTo(ChronoUnit.SECONDS) : end;
        windows(upper);
        FacebookPagesSplit split = new FacebookPagesSplit(boundScope(upper), upper);
        split.skipEmptyParents(this);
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
            anchors.setCertificateEntry("facebookpages", parseCertificate(certificate));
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
        return new IllegalArgumentException("FacebookPages invalid " + key);
    }
}
