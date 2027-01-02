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

package org.apache.seatunnel.connectors.seatunnel.configcat;

import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonParser;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.StreamReadConstraints;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.StreamReadFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;

import org.apache.seatunnel.connectors.seatunnel.configcat.ConfigCatConfig.Resource;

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
 * Validates one complete ConfigCat management list before any record is eligible to publish.
 *
 * <p>Native records retain their shape, order, optional fields and numeric precision.
 */
final class ConfigCatJson {
    private static final int MAX_TOKENS = 500000;
    static final int MAX_COLLECTION_ITEMS = 100000;
    private static final Pattern UUID =
            Pattern.compile("[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}");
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

    private ConfigCatJson() {}

    /**
     * Parses one bounded UTF-8 JSON array.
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
        if (root == null || !root.isArray()) {
            throw failure("response must be a root JSON array");
        }
        return root;
    }

    /**
     * Accepts one ordered list and validates each native identity.
     *
     * <p>For hidden discovery only the ID and whole-list digest are retained after validation.
     */
    static Page page(JsonNode root, Resource resource, boolean selected) throws Failure {
        if (root.size() > MAX_COLLECTION_ITEMS) {
            throw failure("root collection exceeds the row limit");
        }
        List<Item> items = new ArrayList<>(root.size());
        MessageDigest digest = sha256();
        for (JsonNode row : root) {
            if (!row.isObject()) {
                throw failure("collection records must be JSON objects");
            }
            String id = identifier(row.path(resource.field), resource);
            String data = row.toString();
            update(digest, data);
            items.add(new Item(id, selected ? data : null));
        }
        return new Page(items, hex(digest.digest()));
    }

    private static String identifier(JsonNode node, Resource resource) throws Failure {
        switch (resource.identity) {
            case UUID:
                String uuid = node.textValue();
                if (uuid != null && UUID.matcher(uuid).matches()) {
                    return uuid;
                }
                break;
            case TEXT:
                String id = node.textValue();
                if (id != null
                        && !id.isBlank()
                        && id.length() <= 512
                        && id.codePoints().noneMatch(Character::isISOControl)
                        && StandardCharsets.UTF_8.newEncoder().canEncode(id)) {
                    return id;
                }
                break;
            case INT64:
                if (node.isIntegralNumber() && node.canConvertToLong()) {
                    return Long.toString(node.longValue());
                }
                break;
            default:
                throw failure("unsupported identity type");
        }
        throw failure("record has an invalid or missing " + resource.field);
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
     * Holds the ordered native list and its checkpoint digest.
     *
     * <p>The digest validates raw record offsets and protects a discovered parent identity.
     */
    static final class Page {
        final List<Item> rows;
        final String digest;

        Page(List<Item> rows, String digest) {
            this.rows = rows;
            this.digest = digest;
        }
    }

    /**
     * Holds a projected identity and the complete JSON for selected rows.
     *
     * <p>A hidden inventory uses the ID only to derive a known child route.
     */
    static final class Item {
        final String id;
        final String data;

        Item(String id, String data) {
            this.id = id;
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
