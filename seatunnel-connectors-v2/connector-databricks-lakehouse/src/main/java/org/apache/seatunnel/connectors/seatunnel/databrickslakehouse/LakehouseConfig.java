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
package org.apache.seatunnel.connectors.seatunnel.databrickslakehouse;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLSocketFactory;
import javax.net.ssl.TrustManagerFactory;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.Serializable;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.util.Base64;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;

import static org.apache.seatunnel.connectors.seatunnel.databrickslakehouse.DatabricksLakehouseSinkOptions.BATCH_BYTES;
import static org.apache.seatunnel.connectors.seatunnel.databrickslakehouse.DatabricksLakehouseSinkOptions.BATCH_ROWS;
import static org.apache.seatunnel.connectors.seatunnel.databrickslakehouse.DatabricksLakehouseSinkOptions.CERT;
import static org.apache.seatunnel.connectors.seatunnel.databrickslakehouse.DatabricksLakehouseSinkOptions.CONNECT;
import static org.apache.seatunnel.connectors.seatunnel.databrickslakehouse.DatabricksLakehouseSinkOptions.CREATE;
import static org.apache.seatunnel.connectors.seatunnel.databrickslakehouse.DatabricksLakehouseSinkOptions.EVOLVE;
import static org.apache.seatunnel.connectors.seatunnel.databrickslakehouse.DatabricksLakehouseSinkOptions.KEYS;
import static org.apache.seatunnel.connectors.seatunnel.databrickslakehouse.DatabricksLakehouseSinkOptions.LOAD_ID;
import static org.apache.seatunnel.connectors.seatunnel.databrickslakehouse.DatabricksLakehouseSinkOptions.MAX_FILES;
import static org.apache.seatunnel.connectors.seatunnel.databrickslakehouse.DatabricksLakehouseSinkOptions.MODE;
import static org.apache.seatunnel.connectors.seatunnel.databrickslakehouse.DatabricksLakehouseSinkOptions.OPERATION;
import static org.apache.seatunnel.connectors.seatunnel.databrickslakehouse.DatabricksLakehouseSinkOptions.PARTITIONS;
import static org.apache.seatunnel.connectors.seatunnel.databrickslakehouse.DatabricksLakehouseSinkOptions.POLL;
import static org.apache.seatunnel.connectors.seatunnel.databrickslakehouse.DatabricksLakehouseSinkOptions.PURGE;
import static org.apache.seatunnel.connectors.seatunnel.databrickslakehouse.DatabricksLakehouseSinkOptions.REQUEST;
import static org.apache.seatunnel.connectors.seatunnel.databrickslakehouse.DatabricksLakehouseSinkOptions.RETRIES;
import static org.apache.seatunnel.connectors.seatunnel.databrickslakehouse.DatabricksLakehouseSinkOptions.RETRY_DELAY;
import static org.apache.seatunnel.connectors.seatunnel.databrickslakehouse.DatabricksLakehouseSinkOptions.STAGE;
import static org.apache.seatunnel.connectors.seatunnel.databrickslakehouse.DatabricksLakehouseSinkOptions.STATEMENT;
import static org.apache.seatunnel.connectors.seatunnel.databrickslakehouse.DatabricksLakehouseSinkOptions.TABLE;
import static org.apache.seatunnel.connectors.seatunnel.databrickslakehouse.DatabricksLakehouseSinkOptions.TOKEN;
import static org.apache.seatunnel.connectors.seatunnel.databrickslakehouse.DatabricksLakehouseSinkOptions.WAREHOUSE;
import static org.apache.seatunnel.connectors.seatunnel.databrickslakehouse.DatabricksLakehouseSinkOptions.WORKSPACE;

/**
 * Validates and binds a sink to one workspace, Delta table and volume directory.
 *
 * <p>The load namespace identifies resumable staged files independently of their content hash.
 */
final class LakehouseConfig implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final String OBJECT_NAME = "[A-Za-z_][A-Za-z0-9_-]{0,127}";
    private static final String PATH_SEGMENT = "[A-Za-z0-9_][A-Za-z0-9_-]{0,127}";

    final String host;
    final String token;
    final String warehouse;
    final String target;
    final String directory;
    final String loadId;
    final boolean merge;
    final String operationColumn;
    final List<String> keys;
    final List<String> partitions;
    final boolean create;
    final boolean evolution;
    final boolean purge;
    final int rows;
    final int bytes;
    final int maxFiles;
    final int connectTimeout;
    final int requestTimeout;
    final int statementTimeout;
    final int pollInterval;
    final int retries;
    final int maxRetryDelay;
    final String certificate;

    LakehouseConfig(ReadonlyConfig options) {
        host = workspace(options.get(WORKSPACE));
        token = options.get(TOKEN);
        if (token == null
                || token.isEmpty()
                || token.length() > 8192
                || token.chars().anyMatch(c -> c < 0x21 || c > 0x7e)) {
            throw invalid(TOKEN);
        }
        warehouse = bounded(options, WAREHOUSE, "[A-Za-z0-9][A-Za-z0-9_-]{0,127}");
        String supplied = options.get(TABLE);
        String[] parts = supplied == null ? new String[0] : supplied.split("\\.", -1);
        if (parts.length != 3
                || List.of(parts).stream().anyMatch(part -> !part.matches(OBJECT_NAME))) {
            throw invalid(TABLE);
        }
        target = quote(parts[0]) + "." + quote(parts[1]) + "." + quote(parts[2]);
        directory = volume(options.get(STAGE));
        loadId = bounded(options, LOAD_ID, "[A-Za-z0-9][A-Za-z0-9_-]{0,63}");
        String mode = options.get(MODE);
        if (!"append".equals(mode) && !"merge".equals(mode)) {
            throw invalid(MODE);
        }
        merge = "merge".equals(mode);
        keys = columns(options, KEYS);
        operationColumn = options.getOptional(OPERATION).orElse(null);
        if (merge == keys.isEmpty()) {
            throw invalid(KEYS);
        }
        if (operationColumn != null && (!merge || !validColumn(operationColumn))) {
            throw invalid(OPERATION);
        }
        create = options.get(CREATE);
        partitions = columns(options, PARTITIONS);
        if (!create && !partitions.isEmpty()) {
            throw invalid(PARTITIONS);
        }
        evolution = options.get(EVOLVE);
        purge = options.get(PURGE);
        rows = number(options, BATCH_ROWS, 1, 10000);
        bytes = number(options, BATCH_BYTES, 256, 8 * 1024 * 1024);
        maxFiles = number(options, MAX_FILES, 1, 1024);
        connectTimeout = number(options, CONNECT, 100, 300000);
        requestTimeout = number(options, REQUEST, 100, 300000);
        statementTimeout = number(options, STATEMENT, requestTimeout, 3600000);
        pollInterval = number(options, POLL, 50, 60000);
        retries = number(options, RETRIES, 0, 8);
        maxRetryDelay = number(options, RETRY_DELAY, 250, 600000);
        certificate = options.getOptional(CERT).orElse(null);
        if (certificate != null) {
            parseCertificate(certificate);
        }
    }

    private static String workspace(String value) {
        try {
            URI uri = URI.create(value == null ? "" : value);
            String host = uri.getHost();
            if (host != null) {
                host = host.toLowerCase(Locale.ROOT);
            }
            if (!"https".equalsIgnoreCase(uri.getScheme())
                    || host == null
                    || !(host.endsWith(".cloud.databricks.com")
                            || host.endsWith(".azuredatabricks.net")
                            || host.endsWith(".gcp.databricks.com"))
                    || uri.getRawUserInfo() != null
                    || uri.getRawQuery() != null
                    || uri.getRawFragment() != null
                    || uri.getPort() != -1 && uri.getPort() != 443
                    || !uri.getRawPath().isEmpty() && !uri.getRawPath().equals("/")) {
                throw invalid(WORKSPACE);
            }
            return host;
        } catch (IllegalArgumentException ex) {
            throw invalid(WORKSPACE);
        }
    }

    private static String volume(String value) {
        if (value == null || value.length() > 1024 || !value.startsWith("/Volumes/")) {
            throw invalid(STAGE);
        }
        String[] parts = value.substring("/Volumes/".length()).split("/", -1);
        if (parts.length < 3
                || List.of(parts).stream().anyMatch(part -> !part.matches(PATH_SEGMENT))) {
            throw invalid(STAGE);
        }
        return value;
    }

    private static List<String> columns(ReadonlyConfig options, Option<List<String>> key) {
        List<String> columns = options.get(key);
        if (columns.size() > 32
                || columns.stream().anyMatch(c -> !validColumn(c))
                || new HashSet<>(columns).size() != columns.size()) {
            throw invalid(key);
        }
        return List.copyOf(columns);
    }

    static boolean validColumn(String column) {
        return column != null && column.matches("[A-Za-z_][A-Za-z0-9_ ]{0,127}");
    }

    static String quote(String identifier) {
        return "\u0060" + identifier + "\u0060";
    }

    private static String bounded(ReadonlyConfig options, Option<String> key, String pattern) {
        String value = options.get(key);
        if (value == null || !value.matches(pattern)) {
            throw invalid(key);
        }
        return value;
    }

    /**
     * Binds a load to its target, ordered layout and write policy without keeping credentials.
     *
     * <p>The layout is included so a changed input schema cannot replay a prior write position.
     */
    String scope(String layout) {
        return hash(
                String.join(
                        "\n",
                        host,
                        warehouse,
                        target,
                        directory,
                        loadId,
                        Boolean.toString(merge),
                        keys.toString(),
                        partitions.toString(),
                        String.valueOf(operationColumn),
                        Boolean.toString(create),
                        Boolean.toString(evolution),
                        layout,
                        Integer.toString(rows),
                        Integer.toString(bytes)));
    }

    static String hash(byte[] data) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(data);
            char[] digit = "0123456789abcdef".toCharArray();
            char[] encoded = new char[digest.length * 2];
            for (int i = 0; i < digest.length; ++i) {
                encoded[i * 2] = digit[digest[i] >>> 4 & 15];
                encoded[i * 2 + 1] = digit[digest[i] & 15];
            }
            return new String(encoded);
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException("Databricks Lakehouse SHA-256 is unavailable");
        }
    }

    static boolean hashValue(String value) {
        return value != null && value.matches("[0-9a-f]{64}");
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
            store.setCertificateEntry("databricks-lakehouse", parseCertificate(certificate));
            TrustManagerFactory manager =
                    TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            manager.init(store);
            SSLContext context = SSLContext.getInstance("TLS");
            context.init(null, manager.getTrustManagers(), null);
            return context.getSocketFactory();
        } catch (GeneralSecurityException | IOException ex) {
            throw invalid(CERT);
        }
    }

    private static Certificate parseCertificate(String supplied) {
        if (supplied.length() > 65536) {
            throw invalid(CERT);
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
                throw invalid(CERT);
            }
            return cert;
        } catch (GeneralSecurityException | IllegalArgumentException ex) {
            throw invalid(CERT);
        }
    }

    static String hash(String value) {
        return hash(value.getBytes(StandardCharsets.UTF_8));
    }

    private static IllegalArgumentException invalid(Option<?> option) {
        return new IllegalArgumentException("Invalid Databricks Lakehouse option " + option.key());
    }
}
