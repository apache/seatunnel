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
package org.apache.seatunnel.connectors.seatunnel.deepset;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.configuration.util.OptionRule;

import okhttp3.HttpUrl;

import java.io.Serializable;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.List;
import java.util.Objects;

/**
 * Validates a Deepset destination and bounds each worker's HTTPS activity.
 *
 * <p>An explicit namespace identifies the input document collection within its workspace.
 */
final class DeepsetConfig implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final String EU = "https://api.cloud.deepset.ai";
    private static final String US = "https://api.us.deepset.ai";

    static final Option<String> TOKEN =
            Options.key("token")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Haystack Enterprise Platform API key.");
    static final Option<String> WORKSPACE =
            Options.key("workspace")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Exact name of the destination workspace.");
    static final Option<String> NAMESPACE =
            Options.key("file_namespace")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Stable namespace for the logical input document collection.");
    static final Option<String> ENDPOINT =
            Options.key("endpoint")
                    .stringType()
                    .defaultValue(EU)
                    .withDescription(
                            "EU, US or privately hosted Deepset HTTPS origin without a path.");
    static final Option<String> TRUST =
            Options.key("trust_certificate")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Worker-local X.509 PEM trust file for a custom HTTPS origin.");
    static final Option<String> KEY_FIELD =
            Options.key("document_key_field")
                    .stringType()
                    .defaultValue("document_key")
                    .withDescription("STRING input column containing a stable document key.");
    static final Option<String> CONTENT_FIELD =
            Options.key("content_field")
                    .stringType()
                    .defaultValue("content")
                    .withDescription(
                            "STRING input column containing the extracted Markdown document.");
    static final Option<DeepsetMode> MODE =
            Options.key("write_mode")
                    .enumType(DeepsetMode.class)
                    .defaultValue(DeepsetMode.APPEND_DEDUP)
                    .withDescription(
                            "Same-name handling: APPEND, APPEND_DEDUP, KEEP or OVERWRITE.");
    static final Option<Integer> DOCUMENT_BYTES =
            Options.key("max_document_bytes")
                    .intType()
                    .defaultValue(16777216)
                    .withDescription("Maximum UTF-8 bytes in one Markdown file.");
    static final Option<Integer> METADATA_BYTES =
            Options.key("max_metadata_bytes")
                    .intType()
                    .defaultValue(32766)
                    .withDescription("Maximum UTF-8 bytes in one metadata object.");
    static final Option<Integer> RESPONSE_BYTES =
            Options.key("max_response_bytes")
                    .intType()
                    .defaultValue(1048576)
                    .withDescription("Maximum decoded bytes in one provider response.");
    static final Option<Integer> TIMEOUT =
            Options.key("request_timeout_ms")
                    .intType()
                    .defaultValue(30000)
                    .withDescription("Deadline per HTTP operation including safe read retries.");
    static final Option<Integer> ATTEMPTS =
            Options.key("max_read_attempts")
                    .intType()
                    .defaultValue(4)
                    .withDescription(
                            "Maximum attempts for a read-only API operation, including the first.");

    final String token;
    final String workspace;
    final String namespace;
    final String origin;
    final String trustCertificate;
    final String keyField;
    final String contentField;
    final DeepsetMode mode;
    final int documentBytes;
    final int metadataBytes;
    final int responseBytes;
    final int timeout;
    final int readAttempts;
    final String scope;

    DeepsetConfig(ReadonlyConfig input) {
        token = input.get(TOKEN);
        if (token == null
                || token.length() < 8
                || token.length() > 4096
                || token.chars().anyMatch(c -> c < 33 || c > 126)) {
            throw invalid(TOKEN.key(), "expected an API key without whitespace");
        }
        workspace = name(input.get(WORKSPACE), WORKSPACE, 128);
        if (".".equals(workspace)
                || "..".equals(workspace)
                || workspace.chars().anyMatch(c -> c == '/' || c == '\\' || c == '%')) {
            throw invalid(WORKSPACE.key(), "expected one workspace path segment");
        }
        namespace = name(input.get(NAMESPACE), NAMESPACE, 256);
        origin = origin(input.get(ENDPOINT));
        trustCertificate = input.get(TRUST);
        if (trustCertificate != null
                && (trustCertificate.isBlank() || trustCertificate.length() > 4096)) {
            throw invalid(TRUST.key(), "expected a worker-local PEM file path");
        }
        if (!List.of(EU + "/", US + "/").contains(origin) && trustCertificate == null) {
            throw invalid(TRUST.key(), "required for a custom endpoint");
        }
        keyField = name(input.get(KEY_FIELD), KEY_FIELD, 256);
        contentField = name(input.get(CONTENT_FIELD), CONTENT_FIELD, 256);
        if (keyField.equals(contentField)) {
            throw invalid(CONTENT_FIELD.key(), "must differ from document_key_field");
        }
        mode = input.get(MODE);
        documentBytes = range(input, DOCUMENT_BYTES, 1, 200000000);
        metadataBytes = range(input, METADATA_BYTES, 256, 32766);
        responseBytes = range(input, RESPONSE_BYTES, 1024, 8388608);
        timeout = range(input, TIMEOUT, 100, 300000);
        readAttempts = range(input, ATTEMPTS, 1, 6);
        scope =
                digest(
                        "Deepset-v1",
                        digest(token),
                        workspace,
                        namespace,
                        origin,
                        Objects.toString(trustCertificate, ""),
                        keyField,
                        contentField,
                        mode.name(),
                        Integer.toString(documentBytes),
                        Integer.toString(metadataBytes),
                        Integer.toString(responseBytes));
    }

    static OptionRule rules() {
        return OptionRule.builder()
                .required(TOKEN, WORKSPACE, NAMESPACE)
                .optional(
                        ENDPOINT,
                        TRUST,
                        KEY_FIELD,
                        CONTENT_FIELD,
                        MODE,
                        DOCUMENT_BYTES,
                        METADATA_BYTES,
                        RESPONSE_BYTES,
                        TIMEOUT,
                        ATTEMPTS)
                .build();
    }

    static IllegalArgumentException invalid(String option, String reason) {
        return new IllegalArgumentException("Deepset " + option + ": " + reason);
    }

    static String digest(String... values) {
        byte[][] bytes = new byte[values.length][];
        for (int i = 0; i < values.length; i++) {
            bytes[i] = values[i].getBytes(StandardCharsets.UTF_8);
        }
        return digest(bytes);
    }

    static String digest(byte[]... values) {
        try {
            MessageDigest sha = MessageDigest.getInstance("SHA-256");
            for (byte[] value : values) {
                sha.update(ByteBuffer.allocate(Integer.BYTES).putInt(value.length).array());
                sha.update(value);
            }
            StringBuilder hex = new StringBuilder(64);
            for (byte part : sha.digest()) {
                hex.append(Character.forDigit((part >>> 4) & 15, 16));
                hex.append(Character.forDigit(part & 15, 16));
            }
            return hex.toString();
        } catch (NoSuchAlgorithmException unavailable) {
            throw new IllegalStateException("SHA-256 unavailable");
        }
    }

    private static int range(ReadonlyConfig input, Option<Integer> option, int min, int max) {
        int value = input.get(option);
        if (value < min || value > max) {
            throw invalid(option.key(), "expected a value between " + min + " and " + max);
        }
        return value;
    }

    private static String name(String value, Option<String> option, int max) {
        if (value == null
                || value.isBlank()
                || value.length() > max
                || value.chars().anyMatch(Character::isISOControl)
                || !StandardCharsets.UTF_8.newEncoder().canEncode(value)) {
            throw invalid(option.key(), "expected a nonempty value without control characters");
        }
        return value;
    }

    private static String origin(String value) {
        try {
            URI uri = URI.create(value);
            if ("https".equalsIgnoreCase(uri.getScheme())
                    && uri.getHost() != null
                    && uri.getRawUserInfo() == null
                    && uri.getRawQuery() == null
                    && uri.getRawFragment() == null
                    && (uri.getRawPath().isEmpty() || "/".equals(uri.getRawPath()))) {
                return HttpUrl.get(value).toString();
            }
        } catch (IllegalArgumentException ignored) {
            // Report just the option name because an invalid URL can contain credentials.
        }
        throw invalid(
                ENDPOINT.key(),
                "expected an HTTPS origin without path, query, fragment or credentials");
    }
}
