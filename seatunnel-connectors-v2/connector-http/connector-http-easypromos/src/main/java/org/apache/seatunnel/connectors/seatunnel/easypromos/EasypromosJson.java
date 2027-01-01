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

package org.apache.seatunnel.connectors.seatunnel.easypromos;

import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonParser;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.StreamReadConstraints;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.StreamReadFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;

import org.apache.seatunnel.connectors.seatunnel.easypromos.EasypromosConfig.Resource;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Pattern;

/**
 * Validates one bounded Easypromos response before any record is eligible to publish.
 *
 * <p>Native records retain their shape, order, optional fields and numeric precision.
 */
final class EasypromosJson {
    private static final Pattern ID = Pattern.compile("[1-9][0-9]{0,9}");
    private static final int MAX_TOKENS = 2_000_000;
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

    private EasypromosJson() {}

    /**
     * Parses one bounded UTF-8 response body.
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
        if (root == null || root.isMissingNode()) {
            throw failure("missing JSON response");
        }
        return root;
    }

    /**
     * Decodes a native collection or overall ranking.
     *
     * <p>Hidden promotion pages hash only the ordered promotion identities and cursor that govern
     * child traversal. Result pages hash the complete ordered row data and continuation.
     */
    static Page page(JsonNode root, Resource resource, int promotion, boolean discovery)
            throws Failure {
        int next = 0;
        JsonNode items;
        if (resource == Resource.RANKINGS) {
            items = root;
        } else {
            items = root.path("items");
            JsonNode paging = root.path("paging");
            if (!paging.isObject()) {
                throw failure("collection has no paging object");
            }
            JsonNode cursor = paging.path("next_cursor");
            if (!cursor.isMissingNode() && !cursor.isNull()) {
                next = nonnegative(cursor, "next_cursor");
            }
            JsonNode count = paging.path("items_page");
            if (!count.isMissingNode()
                    && !count.isNull()
                    && nonnegative(count, "items_page") != items.size()) {
                throw failure("items_page does not match the returned row count");
            }
        }
        if (!items.isArray() || items.size() > (resource == Resource.RANKINGS ? 25 : 100)) {
            throw failure("expected a bounded native row array");
        }
        MessageDigest digest = sha256();
        digestPart(digest, Integer.toString(next));
        List<Item> rows = new ArrayList<>(items.size());
        for (JsonNode row : items) {
            if (!row.isObject()) {
                throw failure("collection has a non-object row");
            }
            int id = identity(row.path("id"), "id");
            JsonNode owner = row.path("promotion_id");
            if (promotion != 0
                    && !owner.isMissingNode()
                    && !owner.isNull()
                    && identity(owner, "promotion_id") != promotion) {
                throw failure("row promotion_id conflicts with its requested promotion");
            }
            String data = discovery ? null : row.toString();
            digestPart(digest, discovery ? Integer.toString(id) : data);
            rows.add(new Item(id, data));
        }
        return new Page(rows, next, hex(digest.digest()));
    }

    private static int identity(JsonNode node, String name) throws Failure {
        if (node.isIntegralNumber() && node.canConvertToInt() && node.intValue() > 0) {
            return node.intValue();
        }
        if (node.isTextual() && ID.matcher(node.textValue()).matches()) {
            try {
                return Integer.parseInt(node.textValue());
            } catch (NumberFormatException ignored) {
                // Report a field name without echoing upstream values.
            }
        }
        throw failure("invalid " + name + " identity");
    }

    private static int nonnegative(JsonNode node, String name) throws Failure {
        if (!node.isIntegralNumber() || !node.canConvertToInt() || node.intValue() < 0) {
            throw failure("invalid " + name);
        }
        return node.intValue();
    }

    static String fingerprint(List<String> values) {
        MessageDigest digest = sha256();
        values.forEach(value -> digestPart(digest, value));
        return hex(digest.digest());
    }

    private static MessageDigest sha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException ignored) {
            throw new IllegalStateException("SHA-256 is unavailable");
        }
    }

    private static void digestPart(MessageDigest digest, String value) {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(bytes.length).array());
        digest.update(bytes);
    }

    private static String hex(byte[] bytes) {
        char[] result = new char[bytes.length * 2];
        for (int i = 0; i < bytes.length; i++) {
            result[i * 2] = Character.forDigit((bytes[i] & 255) >>> 4, 16);
            result[i * 2 + 1] = Character.forDigit(bytes[i] & 15, 16);
        }
        return new String(result);
    }

    static Failure failure(String reason) {
        return new Failure(reason);
    }

    /**
     * Holds the native page, its next cursor and ordered content digest.
     *
     * <p>The digest includes the continuation even when the returned collection is empty.
     */
    static final class Page {
        final List<Item> items;
        final int next;
        final String digest;

        Page(List<Item> items, int next, String digest) {
            this.items = items;
            this.next = next;
            this.digest = digest;
        }
    }

    /**
     * Preserves the native numeric identity separately from the unmodified JSON representation.
     *
     * <p>Discovery uses the identity while result publication retains all provider fields.
     */
    static final class Item {
        final int id;
        final String data;

        Item(int id, String data) {
            this.id = id;
            this.data = data;
        }
    }

    /**
     * Carries a fixed, safe error message for the job log.
     *
     * <p>Provider response bodies and credential values are excluded.
     */
    static final class Failure extends IOException {
        Failure(String reason) {
            super(reason);
        }
    }
}
