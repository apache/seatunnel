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
package org.apache.seatunnel.connectors.seatunnel.clockodo;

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
import java.time.ZoneOffset;
import java.time.format.DateTimeParseException;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Base64;
import java.util.EnumSet;
import java.util.List;
import java.util.TreeSet;

import static org.apache.seatunnel.connectors.seatunnel.clockodo.ClockodoSourceOptions.ACCESS_KEY;
import static org.apache.seatunnel.connectors.seatunnel.clockodo.ClockodoSourceOptions.APPLICATION_CONTACT;
import static org.apache.seatunnel.connectors.seatunnel.clockodo.ClockodoSourceOptions.APPLICATION_NAME;
import static org.apache.seatunnel.connectors.seatunnel.clockodo.ClockodoSourceOptions.BODY_LIMIT;
import static org.apache.seatunnel.connectors.seatunnel.clockodo.ClockodoSourceOptions.CERTIFICATE;
import static org.apache.seatunnel.connectors.seatunnel.clockodo.ClockodoSourceOptions.CONNECT_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.clockodo.ClockodoSourceOptions.END_DATE;
import static org.apache.seatunnel.connectors.seatunnel.clockodo.ClockodoSourceOptions.INTERVAL;
import static org.apache.seatunnel.connectors.seatunnel.clockodo.ClockodoSourceOptions.MAX_ITEMS;
import static org.apache.seatunnel.connectors.seatunnel.clockodo.ClockodoSourceOptions.MAX_PAGES;
import static org.apache.seatunnel.connectors.seatunnel.clockodo.ClockodoSourceOptions.MAX_SCAN_PAGES;
import static org.apache.seatunnel.connectors.seatunnel.clockodo.ClockodoSourceOptions.OPERATION_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.clockodo.ClockodoSourceOptions.PAGE_SIZE;
import static org.apache.seatunnel.connectors.seatunnel.clockodo.ClockodoSourceOptions.REQUEST_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.clockodo.ClockodoSourceOptions.RESOURCES;
import static org.apache.seatunnel.connectors.seatunnel.clockodo.ClockodoSourceOptions.RETRIES;
import static org.apache.seatunnel.connectors.seatunnel.clockodo.ClockodoSourceOptions.RETRY_DELAY;
import static org.apache.seatunnel.connectors.seatunnel.clockodo.ClockodoSourceOptions.START_DATE;
import static org.apache.seatunnel.connectors.seatunnel.clockodo.ClockodoSourceOptions.TOKEN;
import static org.apache.seatunnel.connectors.seatunnel.clockodo.ClockodoSourceOptions.YEARS;

/**
 * Validates the Clockodo credentials, mandatory application contact and scan range.
 *
 * <p>Both authentication fields use option names already masked by SeaTunnel.
 */
final class ClockodoConfig implements Serializable {
    private static final long serialVersionUID = 1L;
    static final String API_HOST = "my.clockodo.com";

    final String token;
    final String email;
    final String application;
    final String certificate;

    final EnumSet<ClockodoResource> resources;
    final List<ClockodoResource> stages;
    final List<ClockodoResource> userChildren;
    final LocalDate startDate;
    final Instant preciseStart;
    final LocalDate endDate;
    final List<Integer> years;
    final int maxItems;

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

    ClockodoConfig(ReadonlyConfig options) {
        token = header(options, TOKEN);
        email = email(options, ACCESS_KEY);
        String name = options.get(APPLICATION_NAME);
        if (name == null
                || name.isBlank()
                || name.length() > 128
                || name.indexOf(';') >= 0
                || name.chars().anyMatch(c -> c < 0x20 || c > 0x7e)) {
            throw invalid(APPLICATION_NAME);
        }
        application = name + ";" + email(options, APPLICATION_CONTACT);
        resources = selections(options.get(RESOURCES));
        List<ClockodoResource> children = new ArrayList<>();
        for (ClockodoResource resource : resources) {
            if (resource.perUser()) {
                children.add(resource);
            }
        }
        userChildren = List.copyOf(children);
        EnumSet<ClockodoResource> scan = EnumSet.copyOf(resources);
        scan.removeAll(children);
        if (!children.isEmpty()) {
            scan.add(ClockodoResource.USERS);
        }
        stages = List.copyOf(scan);

        String suppliedStart = options.getOptional(START_DATE).orElse(null);
        preciseStart = exactStart(suppliedStart);
        startDate =
                preciseStart == null
                        ? date(options, START_DATE)
                        : preciseStart.atOffset(ZoneOffset.UTC).toLocalDate();
        endDate = date(options, END_DATE);
        if (startDate != null && endDate != null && startDate.isAfter(endDate)) {
            throw invalid(END_DATE);
        }
        List<Integer> configuredYears = options.get(YEARS);
        TreeSet<Integer> ordered = new TreeSet<>();
        for (int year : configuredYears) {
            if (year < 1910 || year > 2037 || !ordered.add(year)) {
                throw invalid(YEARS);
            }
        }
        years = List.copyOf(ordered);
        maxItems = number(options, MAX_ITEMS, 1, 100000);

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
                                hash(email),
                                resources.toString(),
                                Integer.toString(pageSize),
                                String.valueOf(startDate),
                                String.valueOf(preciseStart),
                                String.valueOf(endDate),
                                years.toString()));
    }

    /**
     * Resolves the current UTC date, entry cutoff, and year selection once per scan.
     *
     * <p>Restore reuses the saved bounds even when the wall clock has advanced.
     */
    ClockodoSplit newSplit(Instant now) {
        LocalDate today = now.atOffset(ZoneOffset.UTC).toLocalDate();
        LocalDate first = startDate == null ? today.minusDays(7) : startDate;
        LocalDate last = endDate == null ? today : endDate;
        if (first.isAfter(last) || last.isAfter(today)) {
            throw invalid(END_DATE);
        }
        List<Integer> scanYears = years.isEmpty() ? List.of(today.getYear()) : years;
        for (int year : scanYears) {
            if ((resources.contains(ClockodoResource.NON_BUSINESS_DAYS)
                            && (year < 2000 || year > 2037))
                    || (resources.contains(ClockodoResource.USER_REPORTS)
                            && (year < 1910 || year > Math.min(2027, today.getYear() + 1)))) {
                throw invalid(YEARS);
            }
        }
        Instant cutoff =
                last.equals(today)
                        ? now.truncatedTo(ChronoUnit.SECONDS)
                        : last.plusDays(1).atStartOfDay().toInstant(ZoneOffset.UTC);
        Instant since =
                preciseStart == null
                        ? first.atStartOfDay().toInstant(ZoneOffset.UTC)
                        : preciseStart;
        if (since.isAfter(cutoff)) {
            throw invalid(START_DATE);
        }
        return new ClockodoSplit(this, first, last, since, cutoff, scanYears);
    }

    private static Instant exactStart(String value) {
        if (value == null || value.length() == 10) {
            return null;
        }
        if (!value.matches("[0-9]{4}-[0-9]{2}-[0-9]{2}T(?:[01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9]Z")
                || value.startsWith("0000")) {
            throw invalid(START_DATE);
        }
        try {
            return Instant.parse(value);
        } catch (DateTimeParseException ex) {
            throw invalid(START_DATE);
        }
    }

    private static LocalDate date(ReadonlyConfig options, Option<String> option) {
        String value = options.getOptional(option).orElse(null);
        if (value == null) {
            return null;
        }
        if (!value.matches("[0-9]{4}-[0-9]{2}-[0-9]{2}") || value.startsWith("0000")) {
            throw invalid(option);
        }
        try {
            return LocalDate.parse(value);
        } catch (DateTimeParseException ex) {
            throw invalid(option);
        }
    }

    private static String email(ReadonlyConfig options, Option<String> option) {
        String value = header(options, option);
        int separator = value.indexOf('@');
        if (value.length() > 254
                || separator <= 0
                || separator != value.lastIndexOf('@')
                || separator == value.length() - 1
                || value.indexOf(':') >= 0
                || value.indexOf(';') >= 0) {
            throw invalid(option);
        }
        return value;
    }

    private static String header(ReadonlyConfig options, Option<String> option) {
        String value = options.get(option);
        if (value == null
                || value.isBlank()
                || value.length() > 8192
                || value.chars().anyMatch(c -> c < 0x21 || c > 0x7e)) {
            throw invalid(option);
        }
        return value;
    }

    private static EnumSet<ClockodoResource> selections(List<String> names) {
        if (names.isEmpty()) {
            return EnumSet.complementOf(EnumSet.of(ClockodoResource.SURCHARGES));
        }
        EnumSet<ClockodoResource> selected = EnumSet.noneOf(ClockodoResource.class);
        List<ClockodoResource> available = List.of(ClockodoResource.values());
        for (String name : names) {
            ClockodoResource resource =
                    available.stream()
                            .filter(candidate -> candidate.name.equals(name))
                            .findFirst()
                            .orElseThrow(() -> invalid(RESOURCES));
            if (!selected.add(resource)) {
                throw invalid(RESOURCES);
            }
        }
        return selected;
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
            store.setCertificateEntry("clockodo", parseCertificate(certificate));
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
            throw new IllegalStateException("Clockodo SHA-256 is unavailable");
        }
    }

    private static IllegalArgumentException invalid(Option<?> option) {
        return new IllegalArgumentException("Invalid Clockodo option " + option.key());
    }
}
