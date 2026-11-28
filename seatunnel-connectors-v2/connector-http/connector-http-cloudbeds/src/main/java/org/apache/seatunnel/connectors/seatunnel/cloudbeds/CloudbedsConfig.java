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
package org.apache.seatunnel.connectors.seatunnel.cloudbeds;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.configuration.util.OptionRule;

import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.time.temporal.ChronoUnit;
import java.util.Base64;
import java.util.EnumSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Validates distinct Cloudbeds API credentials, per-property routing, and fixed read windows.
 *
 * <p>Credential and selection fingerprints bind a saved scan to its intended provider scope.
 */
final class CloudbedsConfig implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final Pattern PROPERTY_ID = Pattern.compile("[1-9][0-9]{0,18}");
    private static final Pattern DATE = Pattern.compile("[0-9]{4}-[0-9]{2}-[0-9]{2}");

    static final Option<String> ACCESS_KEY =
            Options.key("access_key")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Bearer API credential for Cloudbeds API v1.2 reads.");
    static final Option<String> TOKEN =
            Options.key("token")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Accounting OAuth access token with read:payment permission.");
    static final Option<List<String>> RESOURCES =
            Options.key("resources")
                    .listType()
                    .noDefaultValue()
                    .withDescription("Cloudbeds resources to read.");
    static final Option<List<String>> PROPERTIES =
            Options.key("property_ids")
                    .listType()
                    .noDefaultValue()
                    .withDescription("Optional ordered property IDs. Required for transactions.");
    static final Option<Boolean> GUEST_CURSOR =
            Options.key("guest_use_cursor")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Use native guest ID pagination where the property supports it.");
    static final Option<String> BLOCK_START =
            Options.key("room_block_start_date")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Inclusive first local calendar date for room blocks.");
    static final Option<String> BLOCK_END =
            Options.key("room_block_end_date")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Inclusive last local calendar date for room blocks.");
    static final Option<String> TRANSACTION_START =
            Options.key("transaction_start")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Inclusive RFC 3339 timestamp for posted transactions.");
    static final Option<String> TRANSACTION_END =
            Options.key("transaction_end")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Exclusive RFC 3339 timestamp for posted transactions.");
    static final Option<Integer> PAGE_SIZE =
            Options.key("page_size")
                    .intType()
                    .defaultValue(20)
                    .withDescription("Requested page size for legacy paginated resources.");
    static final Option<Integer> TRANSACTION_LIMIT =
            Options.key("transaction_limit")
                    .intType()
                    .defaultValue(100)
                    .withDescription("Requested posted transactions per accounting page.");
    static final Option<Integer> MAX_REQUESTS =
            Options.key("max_requests")
                    .intType()
                    .defaultValue(10000)
                    .withDescription("Maximum committed provider responses per scan.");
    static final Option<Integer> MAX_ATTEMPTS =
            Options.key("max_attempts")
                    .intType()
                    .defaultValue(4)
                    .withDescription(
                            "Maximum HTTP attempts per read page including the initial one.");
    static final Option<Integer> INTERVAL =
            Options.key("min_request_interval_ms")
                    .intType()
                    .defaultValue(100)
                    .withDescription("Worker-local delay after each completed HTTP attempt.");
    static final Option<Integer> TIMEOUT =
            Options.key("request_timeout_ms")
                    .intType()
                    .defaultValue(30000)
                    .withDescription(
                            "Page deadline including request spacing, retries, and decoding.");
    static final Option<Integer> MAX_BYTES =
            Options.key("max_response_bytes")
                    .intType()
                    .defaultValue(8388608)
                    .withDescription("Maximum decoded response bytes per page.");
    static final Option<String> TRUST_CERTIFICATE =
            Options.key("trust_certificate")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Optional worker-local X.509 PEM file for the fixed API hostname.");

    final String accessKey;
    final String token;
    final List<CloudbedsResource> resources;
    final List<String> properties;
    final boolean guestCursor;
    final LocalDate blockStart;
    final LocalDate blockEnd;
    final Instant transactionStart;
    final Instant transactionEnd;
    final int pageSize;
    final int transactionLimit;
    final int maxRequests;
    final int attempts;
    final int interval;
    final int timeout;
    final int maxBytes;
    final String trustCertificate;
    final String scope;

    CloudbedsConfig(ReadonlyConfig options) {
        resources = selection(options.get(RESOURCES));
        boolean accounting = resources.contains(CloudbedsResource.TRANSACTIONS);
        accessKey = credential(options, ACCESS_KEY, resources.size() > (accounting ? 1 : 0));
        token = credential(options, TOKEN, accounting);
        properties = properties(options.get(PROPERTIES), accounting);
        guestCursor = options.get(GUEST_CURSOR);
        blockStart = date(options.get(BLOCK_START), "room_block_start_date");
        blockEnd = date(options.get(BLOCK_END), "room_block_end_date");
        if (resources.contains(CloudbedsResource.ROOMS)
                && (blockStart == null
                        || blockEnd == null
                        || blockEnd.isBefore(blockStart)
                        || ChronoUnit.DAYS.between(blockStart, blockEnd) >= 35)) {
            throw invalid(
                    "room_block_start_date / room_block_end_date",
                    "rooms requires an inclusive interval of one to 35 calendar days");
        }
        transactionStart = time(options.get(TRANSACTION_START), "transaction_start");
        transactionEnd = time(options.get(TRANSACTION_END), "transaction_end");
        if (accounting
                && (transactionStart == null
                        || transactionEnd == null
                        || !transactionStart.isBefore(transactionEnd))) {
            throw invalid(
                    "transaction_start / transaction_end",
                    "transactions requires a fixed, nonempty accounting time window");
        }
        pageSize = range(options, PAGE_SIZE, 1, 100);
        transactionLimit = range(options, TRANSACTION_LIMIT, 1, 1100);
        maxRequests = range(options, MAX_REQUESTS, 1, 20000);
        attempts = range(options, MAX_ATTEMPTS, 1, 6);
        interval = range(options, INTERVAL, 0, 240000);
        timeout = range(options, TIMEOUT, 100, 300000);
        if (timeout <= interval) {
            throw invalid("request_timeout_ms", "must exceed min_request_interval_ms");
        }
        maxBytes = range(options, MAX_BYTES, 1024, 32 * 1024 * 1024);
        trustCertificate = options.get(TRUST_CERTIFICATE);
        if (trustCertificate != null && trustCertificate.isBlank()) {
            throw invalid("trust_certificate", "expected a worker-local PEM file path");
        }
        scope =
                digest(
                        String.join(
                                "\n",
                                "cloudbeds-v1",
                                digest(Objects.toString(accessKey, "")),
                                digest(Objects.toString(token, "")),
                                resources.toString(),
                                properties.toString(),
                                Boolean.toString(guestCursor),
                                Objects.toString(blockStart, ""),
                                Objects.toString(blockEnd, ""),
                                Objects.toString(transactionStart, ""),
                                Objects.toString(transactionEnd, ""),
                                Integer.toString(pageSize),
                                Integer.toString(transactionLimit),
                                Integer.toString(maxRequests),
                                Integer.toString(maxBytes),
                                Objects.toString(trustCertificate, "")));
    }

    static OptionRule rules() {
        return OptionRule.builder()
                .required(RESOURCES)
                .optional(
                        ACCESS_KEY,
                        TOKEN,
                        PROPERTIES,
                        GUEST_CURSOR,
                        BLOCK_START,
                        BLOCK_END,
                        TRANSACTION_START,
                        TRANSACTION_END,
                        PAGE_SIZE,
                        TRANSACTION_LIMIT,
                        MAX_REQUESTS,
                        MAX_ATTEMPTS,
                        INTERVAL,
                        TIMEOUT,
                        MAX_BYTES,
                        TRUST_CERTIFICATE)
                .build();
    }

    private static List<CloudbedsResource> selection(List<String> names) {
        if (names == null || names.isEmpty() || names.size() > CloudbedsResource.values().length) {
            throw invalid("resources", "choose at least one supported resource");
        }
        EnumSet<CloudbedsResource> picked = EnumSet.noneOf(CloudbedsResource.class);
        for (String name : names) {
            if (!picked.add(CloudbedsResource.from(name))) {
                throw invalid("resources", "choose each resource only once");
            }
        }
        return List.copyOf(picked);
    }

    private static List<String> properties(List<String> configured, boolean required) {
        if (configured == null || configured.isEmpty()) {
            if (required) {
                throw invalid("property_ids", "transactions requires an explicit property");
            }
            return List.of();
        }
        if (configured.size() > 100) {
            throw invalid("property_ids", "choose at most 100 properties");
        }
        Set<String> ordered = new LinkedHashSet<>();
        for (String property : configured) {
            if (!isProperty(property) || !ordered.add(property)) {
                throw invalid("property_ids", "expected unique positive Int64 property IDs");
            }
        }
        return List.copyOf(ordered);
    }

    static boolean isProperty(String value) {
        if (value == null || !PROPERTY_ID.matcher(value).matches()) {
            return false;
        }
        try {
            Long.parseLong(value);
            return true;
        } catch (NumberFormatException overflow) {
            return false;
        }
    }

    static boolean unsafeCharacter(int value) {
        return Character.isISOControl(value)
                || value >= Character.MIN_SURROGATE && value <= Character.MAX_SURROGATE;
    }

    private static String credential(ReadonlyConfig options, Option<String> key, boolean required) {
        String value = options.get(key);
        if (value == null && !required) {
            return null;
        }
        if (value == null
                || value.isEmpty()
                || value.length() > 4096
                || value.chars().anyMatch(character -> character < 33 || character > 126)) {
            throw invalid(key.key(), "expected a nonempty bearer credential for the selected API");
        }
        return value;
    }

    private static LocalDate date(String value, String key) {
        if (value == null) {
            return null;
        }
        try {
            if (DATE.matcher(value).matches()) {
                return LocalDate.parse(value);
            }
        } catch (DateTimeParseException invalid) {
            // Preserve diagnostic privacy.
        }
        throw invalid(key, "expected a calendar date in yyyy-MM-dd form");
    }

    static Instant instant(String value) {
        if (value != null && value.length() <= 64) {
            try {
                return OffsetDateTime.parse(value).toInstant();
            } catch (DateTimeParseException invalid) {
                return null;
            }
        }
        return null;
    }

    private static Instant time(String value, String key) {
        Instant parsed = instant(value);
        if (parsed == null && value != null) {
            throw invalid(key, "expected an RFC 3339 timestamp with a UTC offset");
        }
        return parsed;
    }

    private static int range(ReadonlyConfig options, Option<Integer> key, int min, int max) {
        int value = options.get(key);
        if (value < min || value > max) {
            throw invalid(key.key(), "expected a value from " + min + " to " + max);
        }
        return value;
    }

    static String digest(String value) {
        return digest(value.getBytes(StandardCharsets.UTF_8));
    }

    static String digest(byte[] value) {
        try {
            return Base64.getUrlEncoder()
                    .withoutPadding()
                    .encodeToString(MessageDigest.getInstance("SHA-256").digest(value));
        } catch (NoSuchAlgorithmException unavailable) {
            throw new IllegalStateException("SHA-256 is unavailable");
        }
    }

    static IllegalArgumentException invalid(String key, String reason) {
        return new IllegalArgumentException("Cloudbeds option " + key + ": " + reason);
    }
}
