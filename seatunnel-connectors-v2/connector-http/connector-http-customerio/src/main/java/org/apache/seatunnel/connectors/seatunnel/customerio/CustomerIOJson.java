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

package org.apache.seatunnel.connectors.seatunnel.customerio;

import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonParser;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.StreamReadConstraints;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.StreamReadFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.List;

/**
 * Validates one complete Customer.io response before any record is eligible to publish.
 *
 * <p>Native records retain their shape, order, optional fields and numeric precision.
 */
final class CustomerIOJson {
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

    private CustomerIOJson() {}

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

    static final int MAX_ROWS = 100000;
    static final int MAX_CURSOR_LENGTH = 4096;

    static List<JsonNode> records(JsonNode root, CustomerIOResource resource) throws Failure {
        JsonNode value = root.path(resource.collection);
        if (resource == CustomerIOResource.SEGMENT_USAGE && value.isObject()) {
            return List.of(value);
        }
        if (resource == CustomerIOResource.ESP_SUPPRESSIONS && value.isNull()) {
            return List.of();
        }
        return array(value, resource.collection, MAX_ROWS);
    }

    static List<JsonNode> array(JsonNode value, String field, int max) throws Failure {
        if (!value.isArray()) {
            throw failure(field + " must be an array");
        }
        if (value.size() > max) {
            throw failure(field + " exceeds the row limit");
        }
        List<JsonNode> output = new ArrayList<>(value.size());
        for (JsonNode item : value) {
            if (!item.isObject()) {
                throw failure(field + " entries must be objects");
            }
            output.add(item);
        }
        return output;
    }

    static String next(JsonNode root) throws Failure {
        JsonNode node = root.path("next");
        if (node.isNull() || node.isMissingNode() || "".equals(node.textValue())) {
            return null;
        }
        if (!node.isTextual()
                || node.textValue().length() > MAX_CURSOR_LENGTH
                || !StandardCharsets.UTF_8.newEncoder().canEncode(node.textValue())
                || node.textValue().chars().anyMatch(Character::isISOControl)) {
            throw failure("invalid continuation token");
        }
        return node.textValue();
    }

    static String identifier(JsonNode value) throws Failure {
        if (value.isTextual()
                && !value.textValue().isBlank()
                && value.textValue().length() <= 1024
                && StandardCharsets.UTF_8.newEncoder().canEncode(value.textValue())
                && value.textValue().chars().noneMatch(Character::isISOControl)) {
            return value.textValue();
        }
        if (value.isIntegralNumber() && value.canConvertToLong() && value.longValue() >= 0) {
            return value.asText();
        }
        throw failure("missing or invalid entity identifier");
    }

    static String peopleKey(JsonNode item) throws Failure {
        JsonNode id = item.path("customer").path("identifiers").path("cio_id");
        if (id.isMissingNode() || id.isNull()) {
            id = item.path("customer").path("attributes").path("cio_id");
        }
        if (id.isMissingNode() || id.isNull()) {
            id = item.path("identifiers").path("cio_id");
        }
        if (id.isMissingNode() || id.isNull()) {
            id = item.path("attributes").path("cio_id");
        }
        if (id.isMissingNode() || id.isNull()) {
            id = item.path("cio_id");
        }
        return cioId(id);
    }

    static String cioId(JsonNode value) throws Failure {
        if (!value.isTextual()) {
            throw failure("missing or invalid cio_id");
        }
        String id = identifier(value);
        if (id.startsWith("cio_")) {
            id = id.substring(4);
        }
        if (id.isEmpty()) {
            throw failure("missing or invalid cio_id");
        }
        return id;
    }

    static long timestamp(JsonNode value) throws Failure {
        if (value.isIntegralNumber()
                && value.canConvertToLong()
                && value.longValue() >= 0
                && value.longValue() <= 253402300799L) {
            return value.longValue();
        }
        throw failure("invalid epoch-second cursor");
    }

    /**
     * Projects scope and timestamp separately from the native record. Only known credential-bearing
     * webhook URL components are removed.
     */
    static Item project(CustomerIOResource resource, JsonNode row, String parent) throws Failure {
        String key;
        if (resource == CustomerIOResource.PEOPLE) {
            key = peopleKey(row);
        } else if (resource == CustomerIOResource.SEGMENT_MEMBERSHIPS) {
            key = cioId(row.path(resource.key));
        } else if (resource == CustomerIOResource.SEGMENT_USAGE) {
            key = parent;
        } else {
            key = identifier(row.path(resource.key));
        }
        if (resource == CustomerIOResource.SEGMENT_USAGE
                && row.hasNonNull("segment_id")
                && !key.equals(identifier(row.path("segment_id")))) {
            throw failure("segment usage response identifies a different segment");
        }
        Long time =
                resource.cursor == null
                                || row.path(resource.cursor).isNull()
                                || row.path(resource.cursor).isMissingNode()
                        ? null
                        : timestamp(row.path(resource.cursor));
        if (resource == CustomerIOResource.REPORTING_WEBHOOKS && row.hasNonNull("endpoint")) {
            row = webhook((ObjectNode) row);
        }
        return new Item(key, parent, time, row.toString());
    }

    private static ObjectNode webhook(ObjectNode row) throws Failure {
        ObjectNode result = row.deepCopy();
        if (!row.path("endpoint").isTextual()) {
            throw failure("invalid reporting webhook endpoint");
        }
        try {
            URI url = new URI(row.path("endpoint").textValue());
            if (url.getHost() == null
                    || !("https".equalsIgnoreCase(url.getScheme())
                            || "http".equalsIgnoreCase(url.getScheme()))) {
                throw failure("invalid reporting webhook endpoint");
            }
            String host = url.getHost();
            String port = url.getPort() == -1 ? "" : ":" + url.getPort();
            result.put("endpoint", url.getScheme() + "://" + host + port + url.getRawPath());
            return result;
        } catch (URISyntaxException ignored) {
            throw failure("invalid reporting webhook endpoint");
        }
    }

    static byte[] body(ObjectNode node) {
        return node.toString().getBytes(StandardCharsets.UTF_8);
    }

    /**
     * Serializes one Track batch entry without allocating an unbounded encoded record.
     *
     * <p>The byte limit is checked while emitting JSON, before adding the row to a batch.
     */
    static byte[] sinkEntity(ObjectNode node, int limit) throws Failure {
        LimitedOutput output = new LimitedOutput(limit);
        try {
            JSON.writeValue(output, node);
            return output.out.toByteArray();
        } catch (IOException | RuntimeException ignored) {
            if (output.exceeded) {
                throw failure("Track entity exceeds the 32000 UTF-8 byte limit");
            }
            throw failure("could not encode the Track entity as JSON");
        }
    }

    /**
     * Limits encoded UTF-8 output before accepting any bytes beyond the native request cap.
     *
     * <p>The writer can distinguish a local size failure from a transport outcome.
     */
    private static final class LimitedOutput extends OutputStream {
        final ByteArrayOutputStream out = new ByteArrayOutputStream();
        final int limit;
        boolean exceeded;

        LimitedOutput(int limit) {
            this.limit = limit;
        }

        @Override
        public void write(int value) throws IOException {
            check(1);
            out.write(value);
        }

        @Override
        public void write(byte[] buffer, int offset, int length) throws IOException {
            check(length);
            out.write(buffer, offset, length);
        }

        private void check(int length) throws IOException {
            if (length > limit - out.size()) {
                exceeded = true;
                throw failure("Track entity is too large");
            }
        }
    }

    static ObjectNode object() {
        return JSON.createObjectNode();
    }

    static String hash(String... values) {
        MessageDigest digest = sha256();
        for (String value : values) {
            update(digest, value);
        }
        return hex(digest.digest());
    }

    static String pageHash(String next, List<JsonNode> rows) {
        MessageDigest digest = sha256();
        update(digest, next);
        for (JsonNode row : rows) {
            update(digest, row.toString());
        }
        return hex(digest.digest());
    }

    private static MessageDigest sha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException("SHA-256 is unavailable");
        }
    }

    private static void update(MessageDigest digest, String value) {
        if (value == null) {
            digest.update((byte) 0);
            return;
        }
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        digest.update((byte) 1);
        for (int shift = 24; shift >= 0; shift -= 8) {
            digest.update((byte) (bytes.length >>> shift));
        }
        digest.update(bytes);
    }

    private static String hex(byte[] bytes) {
        char[] digits = "0123456789abcdef".toCharArray();
        char[] result = new char[bytes.length * 2];
        for (int i = 0; i < bytes.length; i++) {
            int value = bytes[i] & 255;
            result[2 * i] = digits[value >>> 4];
            result[2 * i + 1] = digits[value & 15];
        }
        return new String(result);
    }

    static Failure failure(String detail) {
        return new Failure(detail);
    }

    /**
     * Sanitized I/O failure suitable for job logs.
     *
     * <p>Messages are formed locally without copying credential or provider payload content.
     */
    static final class Failure extends IOException {
        Failure(String detail) {
            super(detail);
        }
    }

    /**
     * One validated resource output together with its source scope and native record.
     *
     * <p>The scope columns remain separate so native properties cannot overwrite them.
     */
    static final class Item {
        final String id;
        final String parent;
        final Long timestamp;
        final String data;

        Item(String id, String parent, Long timestamp, String data) {
            this.id = id;
            this.parent = parent;
            this.timestamp = timestamp;
            this.data = data;
        }
    }
}
