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
package org.apache.seatunnel.connectors.seatunnel.convertkit;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLSocketFactory;
import javax.net.ssl.TrustManagerFactory;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.time.LocalDate;
import java.time.format.DateTimeParseException;
import java.util.Base64;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;

import static org.apache.seatunnel.connectors.seatunnel.convertkit.ConvertKitSourceOptions.ACCOUNT_ID;
import static org.apache.seatunnel.connectors.seatunnel.convertkit.ConvertKitSourceOptions.AUTH_TYPE;
import static org.apache.seatunnel.connectors.seatunnel.convertkit.ConvertKitSourceOptions.BODY_LIMIT;
import static org.apache.seatunnel.connectors.seatunnel.convertkit.ConvertKitSourceOptions.CERTIFICATE;
import static org.apache.seatunnel.connectors.seatunnel.convertkit.ConvertKitSourceOptions.CONNECT_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.convertkit.ConvertKitSourceOptions.END;
import static org.apache.seatunnel.connectors.seatunnel.convertkit.ConvertKitSourceOptions.INTERVAL;
import static org.apache.seatunnel.connectors.seatunnel.convertkit.ConvertKitSourceOptions.MAX_PAGES;
import static org.apache.seatunnel.connectors.seatunnel.convertkit.ConvertKitSourceOptions.OPERATION_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.convertkit.ConvertKitSourceOptions.PAGE_SIZE;
import static org.apache.seatunnel.connectors.seatunnel.convertkit.ConvertKitSourceOptions.REQUEST_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.convertkit.ConvertKitSourceOptions.RESOURCES;
import static org.apache.seatunnel.connectors.seatunnel.convertkit.ConvertKitSourceOptions.RETRIES;
import static org.apache.seatunnel.connectors.seatunnel.convertkit.ConvertKitSourceOptions.RETRY_DELAY;
import static org.apache.seatunnel.connectors.seatunnel.convertkit.ConvertKitSourceOptions.SCAN_PAGES;
import static org.apache.seatunnel.connectors.seatunnel.convertkit.ConvertKitSourceOptions.START;
import static org.apache.seatunnel.connectors.seatunnel.convertkit.ConvertKitSourceOptions.TOKEN;
import static org.apache.seatunnel.connectors.seatunnel.convertkit.ConvertKitSourceOptions.TOKEN_FILE;

/**
 * Validates Kit V4 configuration and identifies the immutable scope of a scan.
 *
 * <p>A rotating credential is bound to its expected account, so recovery can use the latest
 * externally supplied access token without serializing it.
 */
final class ConvertKitConfig implements Serializable {
    private static final long serialVersionUID = 1L;
    static final String API_HOST = "api.kit.com";
    static final int PAGE_CAP = 1000;
    private static final int TOKEN_LIMIT = 8192;
    final boolean oauth;
    private final String token;
    private final String tokenFile;
    final String accountId;
    final List<ConvertKitResource> resources;
    final LocalDate start;
    final LocalDate end;
    final String certificate;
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

    ConvertKitConfig(ReadonlyConfig options) {
        String auth = options.get(AUTH_TYPE);
        if (!"api_key".equals(auth) && !"oauth".equals(auth)) {
            throw invalid(AUTH_TYPE);
        }
        oauth = "oauth".equals(auth);
        token = options.getOptional(TOKEN).orElse(null);
        tokenFile = options.getOptional(TOKEN_FILE).orElse(null);
        accountId = options.getOptional(ACCOUNT_ID).orElse(null);
        if (token == null && tokenFile == null || token != null && tokenFile != null) {
            throw new IllegalArgumentException(
                    "ConvertKit requires exactly one of token or token_file");
        }
        if (token != null && !validToken(token)) {
            throw invalid(TOKEN);
        }
        if (tokenFile != null && (!oauth || !absolutePath(tokenFile))) {
            throw invalid(TOKEN_FILE);
        }
        if (accountId == null ? tokenFile != null : !validAccount(accountId)) {
            throw invalid(ACCOUNT_ID);
        }
        resources = selections(options.get(RESOURCES));
        if (!oauth && resources.contains(ConvertKitResource.PURCHASES)) {
            throw new IllegalArgumentException("ConvertKit purchases requires auth_type=oauth");
        }
        start = date(options, START);
        end = date(options, END);
        if (start != null && end != null && end.isBefore(start)) {
            throw invalid(END);
        }
        certificate = options.getOptional(CERTIFICATE).orElse(null);
        if (certificate != null) {
            parseCertificate(certificate);
        }
        pageSize = number(options, PAGE_SIZE, 1, PAGE_CAP);
        maxPages = number(options, MAX_PAGES, 1, 100000);
        scanPages = number(options, SCAN_PAGES, 1, 1000000);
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
                                auth,
                                tokenFile == null ? hash(token) : "rotating",
                                String.valueOf(accountId),
                                resources.toString(),
                                String.valueOf(start),
                                String.valueOf(end),
                                Integer.toString(pageSize)));
    }

    private static boolean absolutePath(String name) {
        try {
            return name.length() <= 4096 && Path.of(name).isAbsolute();
        } catch (InvalidPathException ex) {
            return false;
        }
    }

    boolean rotating() {
        return tokenFile != null;
    }

    /**
     * Reads the current access credential from an external publisher when configured.
     *
     * <p>Reading a single bounded file keeps HTTP header validation independent of the publisher,
     * which can atomically replace the file while a job is running.
     */
    String credential() {
        if (!rotating()) {
            return token;
        }
        Path path = Path.of(tokenFile);
        if (!Files.isRegularFile(path)) {
            throw new ConvertKitException("token_file must resolve to a readable regular file");
        }
        try (InputStream input = Files.newInputStream(path)) {
            byte[] bytes = input.readNBytes(TOKEN_LIMIT + 3);
            String value = new String(bytes, StandardCharsets.ISO_8859_1);
            if (value.endsWith("\n")) {
                value = value.substring(0, value.length() - 1);
                if (value.endsWith("\r")) {
                    value = value.substring(0, value.length() - 1);
                }
            }
            if (!validToken(value)) {
                throw new ConvertKitException("token_file does not contain one valid access token");
            }
            return value;
        } catch (IOException | SecurityException ex) {
            throw new ConvertKitException("cannot read token_file");
        }
    }

    private static boolean validToken(String token) {
        return !token.isEmpty()
                && token.length() <= TOKEN_LIMIT
                && token.chars().allMatch(c -> c >= 0x21 && c <= 0x7e);
    }

    private static boolean validAccount(String id) {
        return id.matches("[1-9][0-9]{0,63}");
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

    private static List<ConvertKitResource> selections(List<String> names) {
        List<ConvertKitResource> available = List.of(ConvertKitResource.values());
        if (names.isEmpty()) {
            return available;
        }
        Set<ConvertKitResource> selection = EnumSet.noneOf(ConvertKitResource.class);
        for (String name : names) {
            ConvertKitResource resource =
                    available.stream()
                            .filter(value -> value.key.equals(name))
                            .findFirst()
                            .orElseThrow(() -> invalid(RESOURCES));
            if (!selection.add(resource)) {
                throw invalid(RESOURCES);
            }
        }
        return List.copyOf(selection);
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
            store.setCertificateEntry("convertkit", parseCertificate(certificate));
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
            throw new IllegalStateException("ConvertKit SHA-256 is unavailable");
        }
    }

    private static IllegalArgumentException invalid(Option<?> option) {
        return new IllegalArgumentException("Invalid ConvertKit option " + option.key());
    }
}
