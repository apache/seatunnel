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

package org.apache.seatunnel.connectors.seatunnel.dropboxsign;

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
import java.util.List;

/**
 * Validates one bounded Dropbox Sign list response before any record is eligible to publish.
 *
 * <p>Native records retain their shape, order, optional fields and numeric precision.
 */
final class DropboxSignJson {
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

    private DropboxSignJson() {}

    /**
     * Parses one bounded UTF-8 response envelope.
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
            throw failure("response must be a root JSON object");
        }
        return root;
    }

    /**
     * Verifies the native response and selects the requested time range.
     *
     * <p>Out-of-window records keep their raw offsets for deterministic page replay.
     */
    static Page page(JsonNode root, DropboxSignConfig config, int number, long end) throws Failure {
        JsonNode rows = root.path(config.resource.id);
        JsonNode info = root.path("list_info");
        int page = coordinate(info.path("page"));
        int pageSize = coordinate(info.path("page_size"));
        int pages = coordinate(info.path("num_pages"));
        JsonNode results = info.path("num_results");
        if (!results.isNull()
                && !results.isMissingNode()
                && (!results.isIntegralNumber() || results.bigIntegerValue().signum() < 0)) {
            throw failure("response has an invalid num_results");
        }
        if (!rows.isArray()
                || page != number
                || pageSize < 1
                || pageSize > config.pageSize
                || rows.size() > pageSize
                || rows.size() > 0 && pages < number) {
            throw failure("list_info does not match the requested page or result array");
        }
        boolean next = number < pages;
        MessageDigest digest = sha256();
        digestPart(digest, Boolean.toString(next));
        List<Item> items = new ArrayList<>(rows.size());
        for (JsonNode row : rows) {
            JsonNode identity = row.path(config.resource.identity);
            String id = identity.textValue();
            if (!row.isObject()
                    || id == null
                    || id.isBlank()
                    || id.length() > 256
                    || id.chars().anyMatch(Character::isISOControl)
                    || !StandardCharsets.UTF_8.newEncoder().canEncode(id)) {
                throw failure("list item has an invalid resource identity");
            }
            JsonNode time = row.path(config.resource.time);
            if (!time.isIntegralNumber()
                    || !time.canConvertToLong()
                    || time.longValue() < 0
                    || time.longValue() > DropboxSignConfig.MAX_TIME) {
                throw failure("list item has an invalid Unix-second cursor time");
            }
            long timestamp = time.longValue();
            String data = row.toString();
            digestPart(digest, data);
            items.add(
                    timestamp >= config.first && timestamp <= end
                            ? new Item(id, timestamp, data)
                            : null);
        }
        return new Page(items, next, hex(digest.digest()));
    }

    private static int coordinate(JsonNode value) throws Failure {
        if (!value.isIntegralNumber() || !value.canConvertToInt() || value.intValue() < 0) {
            throw failure("list_info has an invalid page coordinate");
        }
        return value.intValue();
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
     * Holds validated list items and its next-page decision.
     *
     * <p>Null slots preserve the offsets of otherwise valid records outside the time range.
     */
    static final class Page {
        final List<Item> items;
        final boolean next;
        final String digest;

        Page(List<Item> items, boolean next, String digest) {
            this.items = items;
            this.next = next;
            this.digest = digest;
        }
    }

    /**
     * Carries an identity and its complete provider record.
     *
     * <p>JSON retains optional fields, nulls and native numeric precision.
     */
    static final class Item {
        final String id;
        final long time;
        final String data;

        Item(String id, long time, String data) {
            this.id = id;
            this.time = time;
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
