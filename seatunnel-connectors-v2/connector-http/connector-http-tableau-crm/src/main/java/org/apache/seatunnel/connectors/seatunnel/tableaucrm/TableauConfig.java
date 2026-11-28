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

package org.apache.seatunnel.connectors.seatunnel.tableaucrm;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.configuration.util.OptionRule;

import okhttp3.HttpUrl;

import java.io.Serializable;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Base64;
import java.util.Objects;
import java.util.regex.Pattern;

/**
 * Validated destination, authentication and resource bounds for a CRM Analytics writer.
 *
 * <p>The configured tenant fixes the only origin permitted to receive the API token.
 */
final class TableauConfig implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final Pattern ALIAS = Pattern.compile("[A-Za-z][A-Za-z0-9_]{0,79}");
    static final int MAX_PARTS = 1024;
    static final int MAX_METADATA_BYTES = 1024 * 1024;

    /**
     * Native InsightsExternalData operations and their provider spellings.
     *
     * <p>Overwrite additionally declares the complete expected dataset cardinality.
     */
    enum Operation {
        APPEND("Append"),
        DELETE("Delete"),
        OVERWRITE("Overwrite"),
        UPSERT("Upsert");

        final String wire;

        Operation(String wire) {
            this.wire = wire;
        }
    }

    /**
     * Fixed OAuth access token or tenant-validated signed JWT exchange.
     *
     * <p>Each mode limits authentication material to the origin that needs it.
     */
    enum Auth {
        ACCESS_TOKEN,
        JWT_BEARER
    }

    static final Option<String> INSTANCE =
            Options.key("instance_url")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Salesforce HTTPS tenant origin.");
    static final Option<String> VERSION =
            Options.key("api_version")
                    .stringType()
                    .defaultValue("66.0")
                    .withDescription("Pinned Salesforce REST API major version such as 66.0.");
    static final Option<Auth> AUTH =
            Options.key("auth_mode")
                    .enumType(Auth.class)
                    .defaultValue(Auth.ACCESS_TOKEN)
                    .withDescription("OAuth access token or signed JWT bearer authentication.");
    static final Option<String> TOKEN =
            Options.key("token")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Salesforce OAuth access token in ACCESS_TOKEN mode.");
    static final Option<String> LOGIN =
            Options.key("login_url")
                    .stringType()
                    .defaultValue("https://login.salesforce.com")
                    .withDescription("Salesforce JWT audience and Salesforce login origin.");
    static final Option<String> CLIENT =
            Options.key("client_id")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Salesforce external client application consumer key.");
    static final Option<String> USER =
            Options.key("username")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Salesforce username authorized for the JWT application.");
    static final Option<String> KEY_FILE =
            Options.key("private_key_file")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Worker-local PKCS#8 RSA PEM signing key file.");
    static final Option<String> TRUST =
            Options.key("trust_certificate")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Optional worker-local TLS CA PEM file.");
    static final Option<String> DATASET =
            Options.key("dataset_alias")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Salesforce CRM Analytics dataset API alias.");
    static final Option<String> CONTAINER =
            Options.key("dataset_container")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Exact app developer name or Salesforce app ID.");
    static final Option<Operation> OPERATION =
            Options.key("operation")
                    .enumType(Operation.class)
                    .defaultValue(Operation.APPEND)
                    .withDescription("Append, keyed delete, full overwrite, or upsert.");
    static final Option<String> METADATA =
            Options.key("metadata_json")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Native UTF-8 upload metadata matching input columns.");
    static final Option<Long> ROWS =
            Options.key("expected_rows")
                    .longType()
                    .noDefaultValue()
                    .withDescription("Exact total number of rows declared for OVERWRITE.");
    static final Option<Boolean> TIMESTAMP_ALIAS =
            Options.key("append_timestamp_to_alias")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription("Create a time-suffixed dataset for the declared overwrite.");
    static final Option<String> DATAFLOW =
            Options.key("dataflow_id")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Optional existing configured dataflow to start after the upload.");
    static final Option<Integer> PART_BYTES =
            Options.key("part_bytes")
                    .intType()
                    .defaultValue(8388608)
                    .withDescription("Maximum compressed bytes per part, strictly below 10 MB.");
    static final Option<Integer> BATCH_BYTES =
            Options.key("max_upload_bytes")
                    .intType()
                    .defaultValue(33554432)
                    .withDescription("Maximum uncompressed bytes staged into one upload.");
    static final Option<Integer> REQUEST_TIMEOUT =
            Options.key("request_timeout_ms")
                    .intType()
                    .defaultValue(30000)
                    .withDescription(
                            "Deadline for one request and any permitted read-only retries.");
    static final Option<Integer> PROCESS_TIMEOUT =
            Options.key("process_timeout_ms")
                    .intType()
                    .defaultValue(120000)
                    .withDescription(
                            "Total deadline for processing and polling one accepted upload.");
    static final Option<Integer> POLL_INTERVAL =
            Options.key("poll_interval_ms")
                    .intType()
                    .defaultValue(1000)
                    .withDescription("Minimum interval between upload status reads.");
    static final Option<Integer> ATTEMPTS =
            Options.key("read_attempts")
                    .intType()
                    .defaultValue(3)
                    .withDescription("Maximum attempts per read, including the first.");

    final String instance;
    final String version;
    final Auth auth;
    final String token;
    final String login;
    final String client;
    final String user;
    final String keyFile;
    final String trustCertificate;
    final String dataset;
    final String container;
    final Operation operation;
    final String metadata;
    final Long expectedRows;
    final boolean timestampAlias;
    final String dataflow;
    final int partBytes;
    final int maxUploadBytes;
    final int requestTimeout;
    final int processTimeout;
    final int pollInterval;
    final int attempts;

    TableauConfig(ReadonlyConfig input) {
        instance = origin(input.get(INSTANCE), INSTANCE);
        version = input.get(VERSION);
        if (!version.matches("(?:[4-9][0-9]|[1-9][0-9]{2})\\.0")) {
            throw invalid(VERSION, "expected a supported major API version");
        }
        auth = input.get(AUTH);
        token = input.get(TOKEN);
        login = origin(input.get(LOGIN), LOGIN);
        client = input.get(CLIENT);
        user = input.get(USER);
        keyFile = input.get(KEY_FILE);
        if (auth == Auth.ACCESS_TOKEN) {
            if (!headerValue(token) || client != null || user != null || keyFile != null) {
                throw invalid(TOKEN, "expected only an OAuth access token");
            }
        } else if (token != null
                || !headerValue(client)
                || !headerValue(user)
                || keyFile == null
                || keyFile.isBlank()) {
            throw invalid(AUTH, "JWT mode requires client_id, username and private_key_file");
        }
        trustCertificate = input.get(TRUST);
        if (trustCertificate != null && trustCertificate.isBlank()) {
            throw invalid(TRUST, "expected a worker-local CA PEM file");
        }
        dataset = input.get(DATASET);
        if (dataset == null
                || !ALIAS.matcher(dataset).matches()
                || dataset.endsWith("_")
                || dataset.contains("__")) {
            throw invalid(DATASET, "expected a Salesforce dataset API alias");
        }
        container = input.get(CONTAINER);
        if (container != null && !ALIAS.matcher(container).matches() && !objectId(container)) {
            throw invalid(CONTAINER, "expected an app developer name or Salesforce ID");
        }
        operation = input.get(OPERATION);
        metadata = input.get(METADATA);
        if (metadata != null
                && (metadata.isBlank()
                        || metadata.length() > MAX_METADATA_BYTES
                        || metadata.getBytes(StandardCharsets.UTF_8).length > MAX_METADATA_BYTES)) {
            throw invalid(METADATA, "metadata is blank or exceeds the 1 MiB limit");
        }
        if (operation != Operation.OVERWRITE && metadata == null) {
            throw invalid(METADATA, "required for APPEND, DELETE and UPSERT");
        }
        expectedRows = input.get(ROWS);
        timestampAlias = input.get(TIMESTAMP_ALIAS);
        if (operation == Operation.OVERWRITE) {
            if (expectedRows == null || expectedRows <= 0L || expectedRows > Integer.MAX_VALUE) {
                throw invalid(ROWS, "OVERWRITE requires a positive declared dataset cardinality");
            }
            if (timestampAlias && dataset.length() > 65) {
                throw invalid(DATASET, "alias is too long to append its timestamp");
            }
        } else if (expectedRows != null || timestampAlias) {
            throw invalid(ROWS, "dataset cardinality and timestamp aliases require OVERWRITE");
        }
        dataflow = input.get(DATAFLOW);
        if (dataflow != null && !objectId(dataflow)) {
            throw invalid(DATAFLOW, "expected one existing Salesforce dataflow ID");
        }
        partBytes = bound(input, PART_BYTES, 1024, 9999999);
        maxUploadBytes = bound(input, BATCH_BYTES, 1024, 128 * 1024 * 1024);
        requestTimeout = bound(input, REQUEST_TIMEOUT, 100, 300000);
        processTimeout = bound(input, PROCESS_TIMEOUT, 1000, 900000);
        pollInterval = bound(input, POLL_INTERVAL, 100, 60000);
        if (pollInterval >= processTimeout) {
            throw invalid(POLL_INTERVAL, "must be less than the processing deadline");
        }
        attempts = bound(input, ATTEMPTS, 1, 5);
    }

    static OptionRule rules() {
        return OptionRule.builder()
                .required(INSTANCE, DATASET)
                .optional(
                        VERSION,
                        AUTH,
                        TOKEN,
                        LOGIN,
                        CLIENT,
                        USER,
                        KEY_FILE,
                        TRUST,
                        CONTAINER,
                        OPERATION,
                        METADATA,
                        ROWS,
                        TIMESTAMP_ALIAS,
                        DATAFLOW,
                        PART_BYTES,
                        BATCH_BYTES,
                        REQUEST_TIMEOUT,
                        PROCESS_TIMEOUT,
                        POLL_INTERVAL,
                        ATTEMPTS)
                .build();
    }

    static String origin(String value, Option<String> option) {
        if (value != null) {
            try {
                URI parsed = URI.create(value);
                if ("https".equalsIgnoreCase(parsed.getScheme())
                        && parsed.getHost() != null
                        && parsed.getRawUserInfo() == null
                        && parsed.getRawQuery() == null
                        && parsed.getRawFragment() == null
                        && ("".equals(parsed.getRawPath()) || "/".equals(parsed.getRawPath()))) {
                    HttpUrl url = HttpUrl.get(value);
                    if (url.port() == 443
                            && url.host().endsWith(".salesforce.com")
                            && (option != INSTANCE || url.host().endsWith(".my.salesforce.com"))) {
                        return url.toString();
                    }
                }
            } catch (IllegalArgumentException invalid) {
                // A malformed origin may contain sensitive userinfo.
            }
        }
        throw invalid(
                option,
                option == INSTANCE
                        ? "expected an HTTPS Salesforce My Domain origin"
                        : "expected an HTTPS salesforce.com origin");
    }

    static boolean objectId(String value) {
        return value != null
                && (value.length() == 15 || value.length() == 18)
                && value.chars()
                        .allMatch(
                                c ->
                                        c >= '0' && c <= '9'
                                                || c >= 'A' && c <= 'Z'
                                                || c >= 'a' && c <= 'z');
    }

    static boolean headerValue(String value) {
        return value != null
                && !value.isEmpty()
                && value.length() <= 8192
                && value.chars().allMatch(c -> c >= 33 && c <= 126);
    }

    private static int bound(ReadonlyConfig input, Option<Integer> option, int min, int max) {
        int value = input.get(option);
        if (value < min || value > max) {
            throw invalid(option, "outside the supported range " + min + " to " + max);
        }
        return value;
    }

    static IllegalArgumentException invalid(Option<?> key, String reason) {
        return new IllegalArgumentException("TableauCRM option " + key.key() + ": " + reason);
    }

    String scope(String schema, String jobId) {
        return digest(
                String.join(
                                "\n",
                                "tableau-crm-v1",
                                instance,
                                version,
                                auth.name(),
                                Objects.toString(user, ""),
                                Objects.toString(client, ""),
                                Objects.toString(trustCertificate, ""),
                                dataset,
                                Objects.toString(container, ""),
                                operation.name(),
                                Objects.toString(expectedRows, ""),
                                Boolean.toString(timestampAlias),
                                Objects.toString(dataflow, ""),
                                digest(
                                        Objects.toString(metadata, "")
                                                .getBytes(StandardCharsets.UTF_8)),
                                schema,
                                jobId)
                        .getBytes(StandardCharsets.UTF_8));
    }

    static String digest(byte[] data) {
        return Base64.getUrlEncoder().withoutPadding().encodeToString(sha256(data));
    }

    static byte[] sha256(byte[] data) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(data);
        } catch (NoSuchAlgorithmException unavailable) {
            throw new IllegalStateException("SHA-256 is unavailable");
        }
    }
}
