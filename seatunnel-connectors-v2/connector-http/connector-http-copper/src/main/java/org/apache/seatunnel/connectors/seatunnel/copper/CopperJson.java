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

package org.apache.seatunnel.connectors.seatunnel.copper;

import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonParser;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.StreamReadConstraints;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.StreamReadFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.connectors.seatunnel.copper.CopperSource.Window;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Validates one complete Copper search page before any record is eligible to publish.
 *
 * <p>Native records retain their shape, order, optional fields and numeric precision.
 */
final class CopperJson {
    private static final int MAX_TOKENS = 500000;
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

    private CopperJson() {}

    /**
     * Parses one bounded UTF-8 JSON search result.
     *
     * <p>A streaming token limit caps sparse input that would otherwise allocate many tree nodes
     * even within the wire-byte budget.
     */
    private static JsonNode parse(byte[] bytes) throws Failure {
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
        if (root == null || !root.isArray()) {
            throw failure("response must be a root JSON array");
        }
        return root;
    }

    /**
     * Constructs the immutable provider search body for a page.
     *
     * <p>All pagination and date parameters are sent as JSON fields in the POST body.
     */
    static byte[] search(Window window, int page, int pageSize) {
        ObjectNode body = JSON.createObjectNode();
        body.put("page_number", page);
        body.put("page_size", pageSize);
        body.put("sort_by", "date_created");
        body.put("sort_direction", "asc");
        body.put("minimum_created_date", window.first);
        body.put("maximum_created_date", window.last);
        return body.toString().getBytes(StandardCharsets.UTF_8);
    }

    /**
     * Validates a complete response against the requested window and provider sort order.
     *
     * <p>The digest covers all records in order so recovery can safely skip a raw prefix.
     */
    static Page page(byte[] body, Window window, int size, long previousCreated, long total)
            throws Failure {
        JsonNode root = parse(body);
        if (root.size() > size) {
            throw failure("search response contains more records than page_size");
        }
        List<Item> items = new ArrayList<>(root.size());
        Set<Long> ids = new HashSet<>(root.size());
        MessageDigest digest = sha256();
        long lastCreated = previousCreated;
        for (JsonNode row : root) {
            if (!row.isObject()) {
                throw failure("search records must be JSON objects");
            }
            long id = integral(row, "id");
            long created = integral(row, "date_created");
            if (created < window.first || created > window.last || created < lastCreated) {
                throw failure("search creation dates are outside the window or out of order");
            }
            if (!ids.add(id)) {
                throw failure("search response repeats an identifier within one page");
            }
            String data = row.toString();
            update(digest, data);
            items.add(new Item(id, created, data));
            lastCreated = created;
        }
        return new Page(items, hex(digest.digest()), lastCreated, total);
    }

    private static long integral(JsonNode row, String field) throws Failure {
        JsonNode value = row.path(field);
        if (!value.isIntegralNumber() || !value.canConvertToLong()) {
            throw failure("record has an invalid or missing " + field);
        }
        return value.longValue();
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
     * Holds one authorized search result and its ordered recovery digest.
     *
     * <p>The total estimate is used before publishing the first page of a partition.
     */
    static final class Page {
        final List<Item> rows;
        final String digest;
        final long lastCreated;
        final long total;

        Page(List<Item> rows, String digest, long lastCreated, long total) {
            this.rows = rows;
            this.digest = digest;
            this.lastCreated = lastCreated;
            this.total = total;
        }
    }

    /**
     * Holds the Copper row identity, creation second and complete native JSON.
     *
     * <p>Other provider attributes remain in the JSON payload.
     */
    static final class Item {
        final long id;
        final long created;
        final String data;

        Item(long id, long created, String data) {
            this.id = id;
            this.created = created;
            this.data = data;
        }
    }

    /**
     * Carries a job-facing error that excludes credentials and provider values.
     *
     * <p>Only this type is propagated directly through asynchronous reads.
     */
    static final class Failure extends IOException {
        private static final long serialVersionUID = 1L;

        Failure(String reason) {
            super(reason);
        }
    }
}
