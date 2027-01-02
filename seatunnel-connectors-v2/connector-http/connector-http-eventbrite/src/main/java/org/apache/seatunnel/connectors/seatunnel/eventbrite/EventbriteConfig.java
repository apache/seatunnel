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
package org.apache.seatunnel.connectors.seatunnel.eventbrite;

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
import java.util.Set;

import static org.apache.seatunnel.connectors.seatunnel.eventbrite.EventbriteSourceOptions.CONNECT_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.eventbrite.EventbriteSourceOptions.END_DATE;
import static org.apache.seatunnel.connectors.seatunnel.eventbrite.EventbriteSourceOptions.MAX_BYTES;
import static org.apache.seatunnel.connectors.seatunnel.eventbrite.EventbriteSourceOptions.MAX_PAGES;
import static org.apache.seatunnel.connectors.seatunnel.eventbrite.EventbriteSourceOptions.MAX_ROWS;
import static org.apache.seatunnel.connectors.seatunnel.eventbrite.EventbriteSourceOptions.MAX_SUBJECTS;
import static org.apache.seatunnel.connectors.seatunnel.eventbrite.EventbriteSourceOptions.OPERATION_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.eventbrite.EventbriteSourceOptions.PAGE_SIZE;
import static org.apache.seatunnel.connectors.seatunnel.eventbrite.EventbriteSourceOptions.PRIVATE_TOKEN;
import static org.apache.seatunnel.connectors.seatunnel.eventbrite.EventbriteSourceOptions.REQUEST_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.eventbrite.EventbriteSourceOptions.RESOURCES;
import static org.apache.seatunnel.connectors.seatunnel.eventbrite.EventbriteSourceOptions.RETRIES;
import static org.apache.seatunnel.connectors.seatunnel.eventbrite.EventbriteSourceOptions.RETRY_DELAY;
import static org.apache.seatunnel.connectors.seatunnel.eventbrite.EventbriteSourceOptions.START_DATE;
import static org.apache.seatunnel.connectors.seatunnel.eventbrite.EventbriteSourceOptions.TRUST;

/**
 * Binds native discovery and selected output to one token and a frozen half-open window.
 *
 * <p>Creating the source and enumerator performs no remote connection check or duplicate scan.
 */
final class EventbriteConfig implements Serializable {
    private static final long serialVersionUID = 1L;
    final String host = "www.eventbriteapi.com";
    final String token, certificate, scope;
    final Instant start, end;
    final List<EventbriteResource> resources, scanResources;
    final int pageSize,
            maxPages,
            maxRows,
            maxSubjects,
            maxBytes,
            connectTimeout,
            requestTimeout,
            operationTimeout,
            retries,
            retryDelay;

    EventbriteConfig(ReadonlyConfig options) {
        token = credential(options, PRIVATE_TOKEN);
        start = timestamp(options.getOptional(START_DATE).orElse(null), START_DATE);
        end = options.getOptional(END_DATE).map(v -> timestamp(v, END_DATE)).orElse(null);
        if (end != null && end.isBefore(start)) throw invalid(END_DATE.key());
        List<String> names = options.get(RESOURCES);
        if (names == null
                || names.isEmpty()
                || names.size() > 14
                || new HashSet<>(names).size() != names.size()) throw invalid(RESOURCES.key());
        List<EventbriteResource> selected = new ArrayList<>();
        names.forEach(v -> selected.add(EventbriteResource.find(v)));
        resources = List.copyOf(selected);
        Set<EventbriteResource> needed = new HashSet<>(selected);
        if (selected.stream().anyMatch(r -> r.level > 0))
            needed.add(EventbriteResource.ORGANIZATIONS);
        if (selected.stream().anyMatch(r -> r.level == 2)) needed.add(EventbriteResource.EVENTS);
        List<EventbriteResource> scan = new ArrayList<>();
        for (EventbriteResource resource : EventbriteResource.values())
            if (needed.contains(resource)) scan.add(resource);
        scanResources = List.copyOf(scan);
        pageSize = number(options, PAGE_SIZE, 1, 200);
        maxPages = number(options, MAX_PAGES, 1, 100000);
        maxRows = number(options, MAX_ROWS, 1, 100000);
        maxSubjects = number(options, MAX_SUBJECTS, 1, 100000);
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
                                        "eventbrite-v3",
                                        token,
                                        String.join(",", names),
                                        start.toString(),
                                        end == null ? "" : end.toString(),
                                        Integer.toString(pageSize))
                                .getBytes(StandardCharsets.UTF_8));
    }

    EventbriteSplit newSplit(Instant now) {
        EventbriteSplit split =
                new EventbriteSplit(scope, end == null ? now.truncatedTo(ChronoUnit.SECONDS) : end);
        split.skipEmptyParents(this);
        return split;
    }

    boolean active(EventbriteResource resource, Instant upper) {
        boolean empty = !upper.isAfter(start);
        if (resources.contains(resource) && (!resource.dated() || !empty)) return true;
        if (resource == EventbriteResource.ORGANIZATIONS)
            return resources.stream().anyMatch(r -> r.level > 0 && (!r.dated() || !empty));
        if (resource == EventbriteResource.EVENTS)
            return resources.stream().anyMatch(r -> r.level == 2 && (!r.dated() || !empty));
        return false;
    }

    static String parentId(String id) {
        if (id == null || !id.matches("[A-Za-z0-9_-]{1,256}")) throw invalid("native parent id");
        return id;
    }

    static String cursorHash(String cursor) {
        return fingerprint(cursor.getBytes(StandardCharsets.UTF_8));
    }

    static boolean validCursor(String cursor) {
        return cursor != null && cursor.length() <= 4096 && cursor.matches("[!-~]+");
    }

    private static Instant timestamp(String value, Option<String> key) {
        if (value == null
                || !value.matches("[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z"))
            throw invalid(key.key());
        try {
            return OffsetDateTime.parse(value).toInstant();
        } catch (DateTimeParseException bad) {
            throw invalid(key.key());
        }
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
            anchors.setCertificateEntry("eventbrite", parseCertificate(certificate));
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
        return new IllegalArgumentException("Eventbrite invalid " + key);
    }
}
