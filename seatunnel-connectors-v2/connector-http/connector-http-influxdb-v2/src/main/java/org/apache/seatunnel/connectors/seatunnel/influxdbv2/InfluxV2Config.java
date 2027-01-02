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
package org.apache.seatunnel.connectors.seatunnel.influxdbv2;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLSocketFactory;
import javax.net.ssl.TrustManagerFactory;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.Serializable;
import java.net.URI;
import java.net.URISyntaxException;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.util.Base64;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;

import static org.apache.seatunnel.connectors.seatunnel.influxdbv2.InfluxDBV2SinkOptions.BATCH_BYTES;
import static org.apache.seatunnel.connectors.seatunnel.influxdbv2.InfluxDBV2SinkOptions.BATCH_ROWS;
import static org.apache.seatunnel.connectors.seatunnel.influxdbv2.InfluxDBV2SinkOptions.BUCKET;
import static org.apache.seatunnel.connectors.seatunnel.influxdbv2.InfluxDBV2SinkOptions.CONNECT_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.influxdbv2.InfluxDBV2SinkOptions.CREATE_BUCKET;
import static org.apache.seatunnel.connectors.seatunnel.influxdbv2.InfluxDBV2SinkOptions.MEASUREMENT;
import static org.apache.seatunnel.connectors.seatunnel.influxdbv2.InfluxDBV2SinkOptions.MEASUREMENT_FIELD;
import static org.apache.seatunnel.connectors.seatunnel.influxdbv2.InfluxDBV2SinkOptions.OPERATION_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.influxdbv2.InfluxDBV2SinkOptions.ORGANIZATION;
import static org.apache.seatunnel.connectors.seatunnel.influxdbv2.InfluxDBV2SinkOptions.ORGANIZATION_ID;
import static org.apache.seatunnel.connectors.seatunnel.influxdbv2.InfluxDBV2SinkOptions.PRECISION;
import static org.apache.seatunnel.connectors.seatunnel.influxdbv2.InfluxDBV2SinkOptions.REQUEST_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.influxdbv2.InfluxDBV2SinkOptions.RETENTION_SECONDS;
import static org.apache.seatunnel.connectors.seatunnel.influxdbv2.InfluxDBV2SinkOptions.RETRIES;
import static org.apache.seatunnel.connectors.seatunnel.influxdbv2.InfluxDBV2SinkOptions.RETRY_DELAY;
import static org.apache.seatunnel.connectors.seatunnel.influxdbv2.InfluxDBV2SinkOptions.TAG_FIELDS;
import static org.apache.seatunnel.connectors.seatunnel.influxdbv2.InfluxDBV2SinkOptions.TIME_FIELD;
import static org.apache.seatunnel.connectors.seatunnel.influxdbv2.InfluxDBV2SinkOptions.TOKEN;
import static org.apache.seatunnel.connectors.seatunnel.influxdbv2.InfluxDBV2SinkOptions.TRUST_CERTIFICATE;
import static org.apache.seatunnel.connectors.seatunnel.influxdbv2.InfluxDBV2SinkOptions.URL;
import static org.apache.seatunnel.connectors.seatunnel.influxdbv2.InfluxDBV2SinkOptions.VALUE_FIELDS;

/**
 * Validates one configured native InfluxDB address, bucket, and point schema.
 *
 * <p>Network access begins only when the writer has a nonempty batch.
 */
final class InfluxV2Config implements Serializable {
    private static final long serialVersionUID = 1L;
    // InfluxDB OSS converts retention seconds to a signed nanosecond duration.
    private static final long MAX_RETENTION_SECONDS = Long.MAX_VALUE / 1_000_000_000L;

    final URI origin;
    final boolean secure;
    final String host;
    final int port;
    final String hostHeader;
    // Used only in the Authorization header. No validation message includes its value.
    final String token;
    // Exactly one organization selector is present. Names require a lookup only for provisioning.
    final String orgName;
    final String orgId;
    final String bucket;
    // A fixed name or a field resolved against the upstream catalog schema.
    final String measurement;
    final String measurementField;
    // An omitted field captures the writer clock before a point enters the batch.
    final String timeField;
    final InfluxV2Precision precision;
    final List<String> tags;
    final List<String> fields;
    final boolean createBucket;
    // This retention applies only to newly created buckets.
    final long retention;
    final int batchRows;
    final int batchBytes;
    final int connectTimeout;
    final int requestTimeout;
    final int operationTimeout;
    final int retries;
    final int retryDelay;
    final String certificate;

    InfluxV2Config(ReadonlyConfig options) {
        origin = origin(options.getOptional(URL).orElse(null));
        secure = "https".equalsIgnoreCase(origin.getScheme());
        String authorityHost = origin.getHost();
        host =
                authorityHost.startsWith("[")
                        ? authorityHost.substring(1, authorityHost.length() - 1)
                        : authorityHost;
        port = origin.getPort() < 0 ? (secure ? 443 : 80) : origin.getPort();
        hostHeader = origin.getRawAuthority();
        token = options.getOptional(TOKEN).orElse(null);
        if (token == null
                || token.isEmpty()
                || token.length() > 8192
                || !token.chars().allMatch(c -> c >= 0x21 && c <= 0x7e)) {
            throw invalid(TOKEN.key());
        }
        orgName = text(options, ORGANIZATION);
        String rawId = text(options, ORGANIZATION_ID);
        if ((orgName == null) == (rawId == null) || rawId != null && !validId(rawId)) {
            throw invalid("organization or organization_id");
        }
        orgId = rawId == null ? null : rawId.toLowerCase(Locale.ROOT);
        bucket = text(options, BUCKET);
        if (bucket == null) {
            throw invalid(BUCKET.key());
        }
        measurement = text(options, MEASUREMENT);
        measurementField = text(options, MEASUREMENT_FIELD);
        if ((measurement == null) == (measurementField == null)) {
            throw invalid("measurement or measurement_field");
        }
        if (measurement != null && !validMeasurement(measurement)) {
            throw invalid(MEASUREMENT.key());
        }
        timeField = text(options, TIME_FIELD);
        precision = InfluxV2Precision.parse(options.get(PRECISION));
        tags = fieldNames(options, TAG_FIELDS, false);
        fields = fieldNames(options, VALUE_FIELDS, true);
        createBucket = options.get(CREATE_BUCKET);
        retention = options.get(RETENTION_SECONDS);
        if (createBucket
                && (bucket.length() < 2 || bucket.startsWith("_") || bucket.contains("\""))) {
            throw invalid(BUCKET.key());
        }
        if (retention != 0
                && (!createBucket || retention < 3600 || retention > MAX_RETENTION_SECONDS)) {
            throw invalid(RETENTION_SECONDS.key());
        }
        batchRows = number(options, BATCH_ROWS, 1, 100000);
        batchBytes = number(options, BATCH_BYTES, 64, 16777216);
        connectTimeout = number(options, CONNECT_TIMEOUT, 100, 300000);
        requestTimeout = number(options, REQUEST_TIMEOUT, 100, 300000);
        operationTimeout = number(options, OPERATION_TIMEOUT, requestTimeout, 600000);
        retries = number(options, RETRIES, 0, 8);
        retryDelay = number(options, RETRY_DELAY, 250, 600000);
        certificate = options.getOptional(TRUST_CERTIFICATE).orElse(null);
        if (certificate != null) {
            if (!secure) {
                throw invalid(TRUST_CERTIFICATE.key());
            }
            parseCertificate(certificate);
        }
    }

    private static URI origin(String value) {
        if (value == null || value.length() > 1024) {
            throw invalid(URL.key());
        }
        try {
            URI uri = new URI(value);
            if (!("https".equalsIgnoreCase(uri.getScheme())
                            || "http".equalsIgnoreCase(uri.getScheme()))
                    || uri.getHost() == null
                    || uri.getPort() == 0
                    || uri.getPort() > 65535
                    || uri.getRawUserInfo() != null
                    || uri.getRawQuery() != null
                    || uri.getRawFragment() != null
                    || !(uri.getRawPath().isEmpty() || "/".equals(uri.getRawPath()))) {
                throw invalid(URL.key());
            }
            return uri;
        } catch (URISyntaxException ex) {
            throw invalid(URL.key());
        }
    }

    private static List<String> fieldNames(
            ReadonlyConfig options, Option<List<String>> key, boolean required) {
        List<String> names = options.getOptional(key).orElse(List.of());
        if (required && names.isEmpty()
                || names.size() > 512
                || new HashSet<>(names).size() != names.size()
                || names.stream().anyMatch(name -> !validText(name))) {
            throw invalid(key.key());
        }
        return List.copyOf(names);
    }

    private static String text(ReadonlyConfig options, Option<String> key) {
        String value = options.getOptional(key).orElse(null);
        if (value != null && !validText(value)) {
            throw invalid(key.key());
        }
        return value;
    }

    private static boolean validText(String value) {
        return value != null && !value.isBlank() && value.length() <= 1024 && clean(value);
    }

    static boolean clean(String value) {
        return value.codePoints()
                .noneMatch(c -> Character.isISOControl(c) || c >= 0xd800 && c <= 0xdfff);
    }

    static boolean validId(String value) {
        return value != null && value.matches("[0-9a-fA-F]{16}");
    }

    static boolean validMeasurement(String value) {
        return validText(value) && !value.startsWith("#") && !value.startsWith("_");
    }

    private static int number(ReadonlyConfig options, Option<Integer> key, int min, int max) {
        int value = options.get(key);
        if (value < min || value > max) {
            throw invalid(key.key());
        }
        return value;
    }

    /**
     * Creates a sink-local trust context while retaining HTTPS hostname verification.
     *
     * <p>A supplied certificate is the trust anchor for this writer's connections.
     */
    SSLSocketFactory socketFactory() {
        if (certificate == null) {
            return (SSLSocketFactory) SSLSocketFactory.getDefault();
        }
        try {
            KeyStore anchors = KeyStore.getInstance(KeyStore.getDefaultType());
            anchors.load(null, null);
            anchors.setCertificateEntry("influxdb-v2", parseCertificate(certificate));
            TrustManagerFactory managers =
                    TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            managers.init(anchors);
            SSLContext ssl = SSLContext.getInstance("TLS");
            ssl.init(null, managers.getTrustManagers(), null);
            return ssl.getSocketFactory();
        } catch (GeneralSecurityException | IOException ex) {
            throw invalid("tls_trust_certificate");
        }
    }

    private static Certificate parseCertificate(String text) {
        if (text.length() > 16384) {
            throw invalid("tls_trust_certificate");
        }
        try {
            String normalized =
                    text.replace("-----BEGIN CERTIFICATE-----", "")
                            .replace("-----END CERTIFICATE-----", "")
                            .replaceAll("\\s+", "");
            byte[] encoded = Base64.getDecoder().decode(normalized);
            ByteArrayInputStream stream = new ByteArrayInputStream(encoded);
            Certificate anchor =
                    CertificateFactory.getInstance("X.509").generateCertificate(stream);
            if (stream.available() != 0) {
                throw invalid("tls_trust_certificate");
            }
            return anchor;
        } catch (IllegalArgumentException | GeneralSecurityException ex) {
            throw invalid("tls_trust_certificate");
        }
    }

    static IllegalArgumentException invalid(String key) {
        return new IllegalArgumentException("InfluxDBV2 invalid " + key);
    }
}
