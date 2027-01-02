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
package org.apache.seatunnel.connectors.seatunnel.ezofficeinventory;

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
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.ResolverStyle;
import java.util.Base64;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.List;

import static org.apache.seatunnel.connectors.seatunnel.ezofficeinventory.EZOfficeInventorySourceOptions.API_KEY;
import static org.apache.seatunnel.connectors.seatunnel.ezofficeinventory.EZOfficeInventorySourceOptions.CONNECT_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.ezofficeinventory.EZOfficeInventorySourceOptions.END_DATE;
import static org.apache.seatunnel.connectors.seatunnel.ezofficeinventory.EZOfficeInventorySourceOptions.HISTORY_TIMEZONE;
import static org.apache.seatunnel.connectors.seatunnel.ezofficeinventory.EZOfficeInventorySourceOptions.MAX_BYTES;
import static org.apache.seatunnel.connectors.seatunnel.ezofficeinventory.EZOfficeInventorySourceOptions.MAX_PAGES;
import static org.apache.seatunnel.connectors.seatunnel.ezofficeinventory.EZOfficeInventorySourceOptions.MAX_PARENTS;
import static org.apache.seatunnel.connectors.seatunnel.ezofficeinventory.EZOfficeInventorySourceOptions.MAX_ROWS;
import static org.apache.seatunnel.connectors.seatunnel.ezofficeinventory.EZOfficeInventorySourceOptions.OPERATION_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.ezofficeinventory.EZOfficeInventorySourceOptions.REQUEST_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.ezofficeinventory.EZOfficeInventorySourceOptions.RESOURCES;
import static org.apache.seatunnel.connectors.seatunnel.ezofficeinventory.EZOfficeInventorySourceOptions.RETRIES;
import static org.apache.seatunnel.connectors.seatunnel.ezofficeinventory.EZOfficeInventorySourceOptions.RETRY_DELAY;
import static org.apache.seatunnel.connectors.seatunnel.ezofficeinventory.EZOfficeInventorySourceOptions.START_DATE;
import static org.apache.seatunnel.connectors.seatunnel.ezofficeinventory.EZOfficeInventorySourceOptions.SUBDOMAIN;
import static org.apache.seatunnel.connectors.seatunnel.ezofficeinventory.EZOfficeInventorySourceOptions.TRUST;

/**
 * Validates a tenant-scoped token and binds requested history time, timezone and resource scope.
 *
 * <p>Implicit end time is sampled once by enumeration and carried in serialized progress.
 */
final class EZOfficeInventoryConfig implements Serializable {
    private static final long serialVersionUID = 1L;
    final String host, token, certificate, scope;
    final Instant start, end;
    final ZoneId historyZone;
    final List<EZOfficeInventoryResource> resources, scanResources;
    final int maxPages,
            maxParents,
            maxRows,
            maxBytes,
            connectTimeout,
            requestTimeout,
            operationTimeout,
            retries,
            retryDelay;

    EZOfficeInventoryConfig(ReadonlyConfig options) {
        token = credential(options, API_KEY);
        String tenant = options.getOptional(SUBDOMAIN).orElse(null);
        if (tenant == null || !tenant.matches("[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?"))
            throw invalid(SUBDOMAIN.key());
        host = tenant + ".ezofficeinventory.com";
        start = instant(options.getOptional(START_DATE).orElse(null), START_DATE.key());
        end = options.getOptional(END_DATE).map(v -> instant(v, END_DATE.key())).orElse(null);
        if (end != null && !end.isAfter(start)) throw invalid(END_DATE.key());
        try {
            historyZone = ZoneId.of(options.get(HISTORY_TIMEZONE));
        } catch (DateTimeException | NullPointerException bad) {
            throw invalid(HISTORY_TIMEZONE.key());
        }
        List<String> names = options.get(RESOURCES);
        if (names == null || names.isEmpty() || new HashSet<>(names).size() != names.size())
            throw invalid(RESOURCES.key());
        EnumSet<EZOfficeInventoryResource> selected =
                EnumSet.noneOf(EZOfficeInventoryResource.class);
        for (String name : names) {
            EZOfficeInventoryResource found = null;
            for (EZOfficeInventoryResource r : EZOfficeInventoryResource.values())
                if (r.key.equals(name)) found = r;
            if (found == null) throw invalid(RESOURCES.key());
            selected.add(found);
        }
        resources = List.copyOf(selected);
        EnumSet<EZOfficeInventoryResource> scans = selected.clone();
        for (EZOfficeInventoryResource r : resources) if (r.history()) scans.add(r.parent());
        scanResources = List.copyOf(scans);
        maxPages = number(options, MAX_PAGES, 1, 100000);
        maxParents = number(options, MAX_PARENTS, 1, 100000);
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
                                        resources.toString(),
                                        start.toString(),
                                        end == null ? "" : end.toString(),
                                        historyZone.getId())
                                .getBytes(StandardCharsets.UTF_8));
    }

    static Instant instant(String text, String key) {
        if (text == null || !text.matches("[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z"))
            throw invalid(key);
        try {
            return LocalDateTime.parse(
                            text.substring(0, 19),
                            DateTimeFormatter.ofPattern("uuuu-MM-dd'T'HH:mm:ss")
                                    .withResolverStyle(ResolverStyle.STRICT))
                    .toInstant(ZoneOffset.UTC);
        } catch (DateTimeException bad) {
            throw invalid(key);
        }
    }

    /**
     * Interprets native offset-free history time using the configured tenant convention.
     *
     * <p>Offset gaps and overlaps are rejected rather than assigned a guessed instant.
     */
    Instant historyTime(String text) {
        if (text == null || !text.matches("[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}"))
            throw invalid("history updated_at");
        try {
            LocalDateTime local =
                    LocalDateTime.parse(
                            text,
                            DateTimeFormatter.ofPattern("uuuu-MM-dd HH:mm:ss")
                                    .withResolverStyle(ResolverStyle.STRICT));
            List<ZoneOffset> offsets = historyZone.getRules().getValidOffsets(local);
            if (offsets.size() != 1) throw invalid("ambiguous or nonexistent history updated_at");
            return local.toInstant(offsets.get(0));
        } catch (DateTimeException bad) {
            throw invalid("history updated_at");
        }
    }

    boolean discovers(EZOfficeInventoryResource parent) {
        for (EZOfficeInventoryResource r : resources)
            if (r.history() && r.parent() == parent) return true;
        return false;
    }

    String boundScope(Instant upper) {
        return fingerprint((scope + "\n" + upper).getBytes(StandardCharsets.UTF_8));
    }

    EZOfficeInventorySplit newSplit(Instant now) {
        EZOfficeInventorySplit split =
                new EZOfficeInventorySplit(
                        boundScope(end == null ? now : end), end == null ? now : end);
        split.skipEmptyParents(this);
        return split;
    }

    static String sequence(String text) {
        if (text == null || !text.matches("0|[1-9][0-9]{0,127}"))
            throw invalid("parent sequence_num");
        return text;
    }

    static String numericId(java.math.BigDecimal value) {
        if (value.signum() == 0) return "0";
        if (value.scale() > 128 || (long) value.precision() - value.scale() > 128)
            throw invalid("numeric identity limit");
        String id = value.stripTrailingZeros().toPlainString();
        if (id.length() > 128) throw invalid("numeric identity limit");
        return id;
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
            anchors.setCertificateEntry("ezofficeinventory", parseCertificate(certificate));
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
        return new IllegalArgumentException("EZOfficeInventory invalid " + key);
    }
}
