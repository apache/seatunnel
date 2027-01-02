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

package org.apache.seatunnel.connectors.seatunnel.commercetools;

import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonParser;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.StreamReadConstraints;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.StreamReadFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;

/**
 * Validates commercetools OAuth and query envelopes before their contents are used.
 *
 * <p>Page identities, order and time bounds are verified while the native record stays intact.
 */
final class CommercetoolsJson {
    private static final int MAX_TOKENS = 500000;
    private static final int MAX_TOKEN_SECONDS = 7 * 24 * 60 * 60;
    private static final Pattern BEARER = Pattern.compile("[A-Za-z0-9._~+/=-]{1,4096}");
    private static final ObjectMapper JSON =
            new ObjectMapper(
                            JsonFactory.builder()
                                    .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
                                    .streamReadConstraints(
                                            StreamReadConstraints.builder()
                                                    .maxNestingDepth(80)
                                                    .maxNumberLength(256)
                                                    .maxStringLength(32 * 1024 * 1024)
                                                    .build())
                                    .build())
                    .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                    .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
                    .setNodeFactory(JsonNodeFactory.withExactBigDecimals(true));

    private CommercetoolsJson() {}

    /**
     * Parses one bounded UTF-8 JSON object.
     *
     * <p>A streaming token limit caps sparse input that would otherwise allocate many tree nodes
     * even within the wire-byte budget.
     */
    static JsonNode parse(byte[] bytes) throws Failure {
        JsonNode root;
        try {
            StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(bytes));
            try (JsonParser parser = JSON.getFactory().createParser(bytes)) {
                int count = 0;
                while (parser.nextToken() != null) {
                    if (++count > MAX_TOKENS) {
                        throw failure("response exceeds the JSON token limit");
                    }
                }
            }
            root = JSON.readTree(bytes);
        } catch (CharacterCodingException ignored) {
            throw failure("response is not valid UTF-8 JSON");
        } catch (Failure error) {
            throw error;
        } catch (IOException | RuntimeException ignored) {
            throw failure("invalid JSON response");
        }
        if (root == null || !root.isObject()) {
            throw failure("response must be a JSON object");
        }
        return root;
    }

    /**
     * Validates a token and computes a conservative expiration from the request start.
     *
     * <p>Every requested scope is singular. A response that reports another scope is rejected.
     */
    static Token token(JsonNode root, String scope, long requestedNanos) throws Failure {
        String value = root.path("access_token").textValue();
        JsonNode seconds = root.path("expires_in");
        if (value == null
                || !BEARER.matcher(value).matches()
                || !"Bearer".equalsIgnoreCase(root.path("token_type").textValue())
                || !seconds.isIntegralNumber()
                || !seconds.canConvertToInt()
                || seconds.intValue() < 1
                || seconds.intValue() > MAX_TOKEN_SECONDS
                || root.has("scope") && !scope.equals(root.path("scope").textValue())) {
            throw failure("invalid OAuth token, scope or expiry metadata");
        }
        long lifetime = TimeUnit.SECONDS.toNanos(seconds.intValue());
        long margin = Math.min(TimeUnit.SECONDS.toNanos(30), lifetime / 10);
        return new Token(value, requestedNanos + lifetime - margin);
    }

    /**
     * Validates a query page against its exact keyset cursor and fixed time predicate.
     *
     * <p>No record may be emitted before the entire envelope and the page's strict ID order pass
     * validation.
     */
    static Page page(JsonNode root, CommercetoolsConfig config, Instant upper, String afterId)
            throws Failure {
        JsonNode data = root.path("results");
        if (!data.isArray()
                || data.size() > config.pageSize
                || !equalsInteger(root.path("count"), data.size())
                || !equalsInteger(root.path("offset"), 0)
                || !equalsInteger(root.path("limit"), config.pageSize)) {
            throw failure("invalid results, count, offset or limit in the query page");
        }
        List<Item> items = new ArrayList<>(data.size());
        MessageDigest digest = sha256();
        String lastId = afterId;
        for (JsonNode row : data) {
            String id = row.path("id").textValue();
            if (!row.isObject()
                    || !CommercetoolsConfig.validId(id)
                    || lastId != null && id.compareTo(lastId) <= 0) {
                throw failure("query page contains an invalid or non-advancing ID");
            }
            Instant modified = instant(row.path("lastModifiedAt").textValue());
            if (modified.isBefore(config.lower) || modified.isAfter(upper)) {
                throw failure("query record is outside the frozen lastModifiedAt window");
            }
            String payload = row.toString();
            update(digest, payload);
            items.add(new Item(id, modified.toString(), payload));
            lastId = id;
        }
        boolean more = items.size() == config.pageSize;
        update(digest, Boolean.toString(more));
        return new Page(items, lastId, more, hex(digest.digest()));
    }

    private static boolean equalsInteger(JsonNode value, int expected) {
        return value.isIntegralNumber() && value.canConvertToInt() && value.intValue() == expected;
    }

    private static Instant instant(String value) throws Failure {
        if (value != null && value.length() <= 64) {
            try {
                return OffsetDateTime.parse(value).toInstant();
            } catch (DateTimeException ignored) {
                // Failure details must describe only the invalid provider field.
            }
        }
        throw failure("lastModifiedAt must be an ISO timestamp with an offset");
    }

    static String fingerprint(List<String> values) {
        MessageDigest digest = sha256();
        for (String value : values) {
            update(digest, value);
        }
        return hex(digest.digest());
    }

    private static MessageDigest sha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException error) {
            throw new IllegalStateException("SHA-256 is unavailable", error);
        }
    }

    private static void update(MessageDigest digest, String value) {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(bytes.length).array());
        digest.update(bytes);
    }

    private static String hex(byte[] bytes) {
        StringBuilder result = new StringBuilder(bytes.length * 2);
        for (byte value : bytes) {
            result.append(Character.forDigit((value >>> 4) & 15, 16));
            result.append(Character.forDigit(value & 15, 16));
        }
        return result.toString();
    }

    static Failure failure(String reason) {
        return new Failure(reason);
    }

    /**
     * Keeps a bearer token in the active transport only.
     *
     * <p>Monotonic time allows the reader to detect expiry without wall-clock adjustments.
     */
    static final class Token {
        final String value;
        private final long usableUntil;

        Token(String value, long usableUntil) {
            this.value = value;
            this.usableUntil = usableUntil;
        }

        boolean usable() {
            return usableUntil - System.nanoTime() > 0L;
        }
    }

    /**
     * Holds one fully validated response and its ordered content digest.
     *
     * <p>A short or empty native result terminates keyset pagination.
     */
    static final class Page {
        final List<Item> rows;
        final String lastId;
        final boolean more;
        final String digest;

        Page(List<Item> rows, String lastId, boolean more, String digest) {
            this.rows = rows;
            this.lastId = lastId;
            this.more = more;
            this.digest = digest;
        }
    }

    /**
     * Carries projected fields and the complete native resource.
     *
     * <p>Money, version and localized fields stay in the original JSON payload.
     */
    static final class Item {
        final String id;
        final String modified;
        final String data;

        Item(String id, String modified, String data) {
            this.id = id;
            this.modified = modified;
            this.data = data;
        }
    }

    /**
     * Carries a job-facing failure that excludes credentials and provider payloads.
     *
     * <p>Only locally defined errors cross the asynchronous transport boundary.
     */
    static final class Failure extends IOException {
        private static final long serialVersionUID = 1L;

        Failure(String reason) {
            super(reason);
        }
    }
}
