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

package org.apache.seatunnel.connectors.seatunnel.closecom;

import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonParser;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.StreamReadConstraints;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.StreamReadFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;

import org.apache.seatunnel.connectors.seatunnel.closecom.CloseComResource.Paging;
import org.apache.seatunnel.connectors.seatunnel.closecom.CloseComResource.Window;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.DateTimeException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

/**
 * Validates complete Close.com pages before any of their rows become eligible for publication.
 *
 * <p>The payload retains dynamic provider fields and precise JSON numbers while projections use
 * validated scalar identities and UTC instants.
 */
final class CloseComJson {
    private static final int MAX_TOKENS = 500000;
    static final int MAX_UNPAGED_ROWS = 10000;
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

    private CloseComJson() {}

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
     * Validates metadata, all raw records and their filtering before returning an immutable page.
     *
     * <p>The fingerprint covers provider order and the selected continuation so a checkpoint can't
     * skip records in a changed page.
     */
    static Page page(JsonNode root, CloseComConfig config, long skip, Instant upper)
            throws Failure {
        CloseComResource resource = config.resource;
        JsonNode data = root.path("data");
        int limit = resource.paging == Paging.ONCE ? MAX_UNPAGED_ROWS : config.pageSize;
        if (!data.isArray() || data.size() > limit) {
            throw failure("invalid data array or page exceeds the selected resource limit");
        }
        JsonNode nextNode = root.path("cursor_next");
        JsonNode more = root.path("has_more");
        long nextSkip = -1;
        String nextCursor = null;
        switch (resource.paging) {
            case OFFSET:
                if (!more.isBoolean() || !absent(nextNode)) {
                    throw failure("offset response must carry boolean has_more");
                }
                if (more.booleanValue()) {
                    if (data.isEmpty()) {
                        throw failure("empty offset page has has_more=true");
                    }
                    if (skip > resource.maxSkip - data.size()) {
                        throw failure("next offset exceeds the provider pagination limit");
                    }
                    nextSkip = skip + data.size();
                }
                break;
            case CURSOR:
                if (!nextNode.isNull()) {
                    nextCursor = nextNode.textValue();
                    if (!validCursor(nextCursor)) {
                        throw failure("invalid or missing event cursor_next");
                    }
                }
                break;
            case ONCE:
                if (!more.isMissingNode() && (!more.isBoolean() || more.booleanValue())
                        || !absent(nextNode)) {
                    throw failure("unexpected continuation for an unpaged resource");
                }
                break;
            default:
                throw failure("unsupported paging mode");
        }

        MessageDigest digest = sha256();
        List<Record> records = new ArrayList<>(data.size());
        for (JsonNode row : data) {
            String json = row.toString();
            update(digest, json);
            records.add(project(row, json, config, upper));
        }
        String content = hex(digest.digest());
        return new Page(
                records,
                nextSkip,
                nextCursor,
                content,
                fingerprint(
                        List.of(
                                content,
                                Long.toString(nextSkip),
                                nextCursor == null ? "" : nextCursor)));
    }

    private static Record project(JsonNode row, String data, CloseComConfig config, Instant upper)
            throws Failure {
        String id = row.path("id").textValue();
        if (!row.isObject()
                || id == null
                || id.isBlank()
                || id.length() > 512
                || id.codePoints().anyMatch(Character::isISOControl)
                || !StandardCharsets.UTF_8.newEncoder().canEncode(id)) {
            throw failure("record has an invalid opaque id");
        }
        CloseComResource resource = config.resource;
        if (resource.type != null) {
            String type = row.path("_type").textValue();
            if (type == null || type.isBlank()) {
                throw failure("record is missing its _type discriminator");
            }
            if (!resource.type.equals(type)) {
                if (resource.paging == Paging.ONCE) {
                    return null;
                }
                throw failure("task _type does not match the selected resource");
            }
        }
        String field = resource.window.field;
        if (field == null) {
            return new Record(id, null, data);
        }
        String value = row.path(field).textValue();
        if (value == null || value.length() > 64) {
            throw failure("record is missing a valid " + field + " timestamp");
        }
        Instant timestamp;
        try {
            timestamp = CloseComConfig.timestamp(value);
        } catch (DateTimeException ignored) {
            throw failure("record " + field + " is not an ISO 8601 timestamp");
        }
        if (config.lower != null) {
            int comparison = timestamp.compareTo(config.lower);
            if (comparison < 0
                    || comparison == 0 && resource.window != Window.UPDATED_LOCAL
                    || timestamp.isAfter(upper)) {
                return null;
            }
        }
        return new Record(id, timestamp.toString(), data);
    }

    static boolean validCursor(String value) {
        return value != null
                && !value.isEmpty()
                && value.length() <= 4096
                && value.chars().allMatch(ch -> ch >= 33 && ch <= 126);
    }

    private static boolean absent(JsonNode node) {
        return node.isMissingNode() || node.isNull();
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
     * Holds one validated page, including raw positions for records outside the configured range.
     *
     * <p>Continuation and content fingerprints are independent of the number of emitted records.
     */
    static final class Page {
        final List<Record> rows;
        final long nextSkip;
        final String nextCursor;
        final String content;
        final String digest;

        Page(List<Record> rows, long nextSkip, String nextCursor, String content, String digest) {
            this.rows = rows;
            this.nextSkip = nextSkip;
            this.nextCursor = nextCursor;
            this.content = content;
            this.digest = digest;
        }
    }

    /**
     * Carries one visible record and its normalized projection.
     *
     * <p>The original timestamp and nested provider fields stay in the payload.
     */
    static final class Record {
        final String id;
        final String cursor;
        final String data;

        Record(String id, String cursor, String data) {
            this.id = id;
            this.cursor = cursor;
            this.data = data;
        }
    }

    /**
     * Carries a fixed job-facing error independent of raw provider data.
     *
     * <p>The reader preserves this type across the asynchronous request boundary.
     */
    static final class Failure extends IOException {
        private static final long serialVersionUID = 1L;

        Failure(String reason) {
            super(reason);
        }
    }
}
