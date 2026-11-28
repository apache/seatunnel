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
package org.apache.seatunnel.connectors.seatunnel.curve;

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
import java.util.Base64;

import static org.apache.seatunnel.connectors.seatunnel.curve.CurveSourceOptions.ACCESS_KEY;
import static org.apache.seatunnel.connectors.seatunnel.curve.CurveSourceOptions.CERTIFICATE;
import static org.apache.seatunnel.connectors.seatunnel.curve.CurveSourceOptions.CONNECT_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.curve.CurveSourceOptions.OPERATION_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.curve.CurveSourceOptions.RECORD_BYTES;
import static org.apache.seatunnel.connectors.seatunnel.curve.CurveSourceOptions.REQUEST_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.curve.CurveSourceOptions.RESPONSE_BYTES;
import static org.apache.seatunnel.connectors.seatunnel.curve.CurveSourceOptions.RETRIES;
import static org.apache.seatunnel.connectors.seatunnel.curve.CurveSourceOptions.RETRY_DELAY;

/**
 * Validates fixed Curve endpoint credentials and response limits.
 *
 * <p>The optional Pro key is scoped to the Pro host and is omitted from the split.
 */
final class CurveConfig implements Serializable {
    private static final long serialVersionUID = 1L;
    static final String PROTOCOL = "curve-finance";
    static final String CHAIN = "Plume Mainnet";

    final String accessKey;
    final String host;
    final String endpoint;
    final int connectTimeout;
    final int requestTimeout;
    final int operationTimeout;
    final int retries;
    final int maxRetryDelay;
    final int responseLimit;
    final int recordLimit;
    final String certificate;
    final String scope;

    CurveConfig(ReadonlyConfig options) {
        accessKey = options.getOptional(ACCESS_KEY).orElse(null);
        if (accessKey != null
                && (accessKey.isEmpty()
                        || accessKey.length() > 4096
                        || !accessKey.chars().allMatch(c -> c >= 0x21 && c <= 0x7e))) {
            throw invalid(ACCESS_KEY);
        }
        host = accessKey == null ? "api.llama.fi" : "pro-api.llama.fi";
        endpoint = (accessKey == null ? "/protocol/" : "/api/protocol/") + PROTOCOL;
        connectTimeout = number(options, CONNECT_TIMEOUT, 100, 300000);
        requestTimeout = number(options, REQUEST_TIMEOUT, 100, 300000);
        operationTimeout = number(options, OPERATION_TIMEOUT, requestTimeout, 600000);
        retries = number(options, RETRIES, 0, 8);
        maxRetryDelay = number(options, RETRY_DELAY, 250, 600000);
        responseLimit = number(options, RESPONSE_BYTES, 256, 134217728);
        recordLimit = Math.min(responseLimit, number(options, RECORD_BYTES, 256, 67108864));
        certificate = options.getOptional(CERTIFICATE).orElse(null);
        if (certificate != null) {
            parseCertificate(certificate);
        }
        scope =
                hash(
                        host
                                + "\n"
                                + endpoint
                                + "\n"
                                + CHAIN
                                + "\n"
                                + (accessKey == null ? "public" : hash(accessKey)));
    }

    /**
     * Creates the single pending aggregate assignment for a new job.
     *
     * <p>No provider response is needed by the coordinator.
     */
    CurveSplit newSplit() {
        return new CurveSplit(scope);
    }

    private static int number(ReadonlyConfig options, Option<Integer> option, int min, int max) {
        int value = options.get(option);
        if (value < min || value > max) {
            throw invalid(option);
        }
        return value;
    }

    /**
     * Creates a reader-local trust context while retaining HTTPS hostname verification.
     *
     * <p>A supplied certificate is the trust anchor for this source's connection.
     */
    SSLSocketFactory socketFactory() {
        if (certificate == null) {
            return (SSLSocketFactory) SSLSocketFactory.getDefault();
        }
        try {
            KeyStore anchors = KeyStore.getInstance(KeyStore.getDefaultType());
            anchors.load(null, null);
            anchors.setCertificateEntry("curve", parseCertificate(certificate));
            TrustManagerFactory managers =
                    TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            managers.init(anchors);
            SSLContext ssl = SSLContext.getInstance("TLS");
            ssl.init(null, managers.getTrustManagers(), null);
            return ssl.getSocketFactory();
        } catch (GeneralSecurityException | IOException ex) {
            throw invalid(CERTIFICATE);
        }
    }

    private static Certificate parseCertificate(String text) {
        if (text.length() > 16384) {
            throw invalid(CERTIFICATE);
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
                throw invalid(CERTIFICATE);
            }
            return anchor;
        } catch (IllegalArgumentException | GeneralSecurityException ex) {
            throw invalid(CERTIFICATE);
        }
    }

    static String hash(String value) {
        try {
            byte[] bytes =
                    MessageDigest.getInstance("SHA-256")
                            .digest(value.getBytes(StandardCharsets.UTF_8));
            StringBuilder result = new StringBuilder(bytes.length * 2);
            for (byte item : bytes) {
                result.append(Character.forDigit((item >>> 4) & 15, 16));
                result.append(Character.forDigit(item & 15, 16));
            }
            return result.toString();
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException("SHA-256 is unavailable");
        }
    }

    private static IllegalArgumentException invalid(Option<?> option) {
        return new IllegalArgumentException("Curve invalid " + option.key());
    }
}
