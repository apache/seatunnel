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

package org.apache.seatunnel.connectors.seatunnel.countercyclical;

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
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Validates one complete Countercyclical workspace page before any record is eligible to publish.
 *
 * <p>Native records retain their shape, order, optional fields and numeric precision.
 */
final class CountercyclicalJson {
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

    private CountercyclicalJson() {}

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
     * Validates a page and preserves the full provider record before publication.
     *
     * <p>Page and identifier digests detect invalid continuation without checkpointing any rows.
     */
    static Page page(JsonNode root, int size) throws Failure {
        if (root.size() > size) {
            throw failure("response exceeds the requested page_size");
        }
        List<Item> rows = new ArrayList<>(root.size());
        List<String> identities = new ArrayList<>(root.size());
        Set<String> unique = new HashSet<>(root.size());
        MessageDigest digest = sha256();
        for (JsonNode row : root) {
            if (!row.isObject()) {
                throw failure("page records must be JSON objects");
            }
            String id = row.path("id").textValue();
            if (id == null
                    || id.isBlank()
                    || id.length() > 1024
                    || id.codePoints().anyMatch(Character::isISOControl)
                    || !StandardCharsets.UTF_8.newEncoder().canEncode(id)) {
                throw failure("record has an invalid or missing string id");
            }
            String identity = fingerprint(List.of(id));
            if (!unique.add(identity)) {
                throw failure("response repeats an id within the page");
            }
            String data = row.toString();
            update(digest, data);
            rows.add(new Item(id, data));
            identities.add(identity);
        }
        return new Page(rows, identities, hex(digest.digest()));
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
     * Holds the validated records and hashes for resumable pagination.
     *
     * <p>Only the hashes and counts can be written to split state.
     */
    static final class Page {
        final List<Item> rows;
        final List<String> identities;
        final String digest;

        Page(List<Item> rows, List<String> identities, String digest) {
            this.rows = rows;
            this.identities = identities;
            this.digest = digest;
        }
    }

    /**
     * Holds the native identity and original record encoded as JSON text.
     *
     * <p>Memo body markup is an inert string in the record.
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
