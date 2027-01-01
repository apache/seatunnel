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

package org.apache.seatunnel.connectors.seatunnel.clickup;

import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.StreamReadConstraints;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.StreamReadFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;

import java.io.IOException;
import java.io.Serializable;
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
 * Validates ClickUp response envelopes and projects raw provider records.
 *
 * <p>Numeric precision and dynamic fields stay in the JSON payload. Comment pagination reads only
 * the two native cursor fields.
 */
final class ClickUpJson {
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

    private ClickUpJson() {}

    /**
     * Parses a complete UTF-8 JSON object without logging any provider fields.
     *
     * @param bytes the decoded response under the transport limit
     * @return a validated JSON object
     * @throws Failure if the content is malformed or has duplicate properties
     */
    static JsonNode parse(byte[] bytes) throws Failure {
        JsonNode root;
        try {
            StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(bytes));
            root = JSON.readTree(bytes);
        } catch (CharacterCodingException ignored) {
            throw failure("response is not valid UTF-8 JSON");
        } catch (IOException | RuntimeException ignored) {
            throw failure("invalid JSON response");
        }
        if (root == null || !root.isObject()) {
            throw failure("response must be a JSON object");
        }
        return root;
    }

    /**
     * Validates one resource-specific response and its cursor before publication.
     *
     * <p>Only the authorized user response contains a single object. Lists that return no rows
     * still contain the documented array.
     */
    static Page page(
            JsonNode root, ClickUpResource resource, CommentCursor current, boolean selected)
            throws Failure {
        JsonNode data = root.path(resource.key);
        List<JsonNode> rows;
        if (resource == ClickUpResource.USER) {
            if (!data.isObject()) {
                throw failure("missing authorized user object");
            }
            rows = List.of(data);
        } else {
            if (!data.isArray() || resource.pageLimit > 0 && data.size() > resource.pageLimit) {
                throw failure("invalid array for the selected resource");
            }
            rows = new ArrayList<>(data.size());
            for (JsonNode row : data) {
                rows.add(row);
            }
        }
        List<String> ids = new ArrayList<>(rows.size());
        List<String> records = selected ? new ArrayList<>(rows.size()) : List.of();
        for (JsonNode row : rows) {
            ids.add(identifier(resource, row));
            if (selected) {
                records.add(row.toString());
            }
        }
        boolean next = false;
        CommentCursor comment = null;
        if (resource == ClickUpResource.TASK) {
            JsonNode last = root.path("last_page");
            if (!last.isMissingNode() && !last.isBoolean()) {
                throw failure("invalid last_page flag in task response");
            }
            next = last.isMissingNode() ? rows.size() == resource.pageLimit : !last.booleanValue();
        } else if (resource == ClickUpResource.LIST_COMMENTS) {
            CommentCursor tail = checkComments(rows, current);
            next = rows.size() == resource.pageLimit;
            comment = next ? tail : null;
        }
        String content = fingerprint(List.of(data.toString()));
        String digest =
                fingerprint(
                        List.of(
                                content,
                                Boolean.toString(next),
                                comment == null ? "" : comment.key()));
        return new Page(ids, records, next, comment, content, digest);
    }

    private static CommentCursor checkComments(List<JsonNode> rows, CommentCursor current)
            throws Failure {
        CommentCursor previous = current;
        Set<String> ids = new HashSet<>();
        if (current != null) {
            ids.add(current.id);
        }
        for (JsonNode row : rows) {
            String id = identifier(ClickUpResource.LIST_COMMENTS, row);
            long date = commentDate(row.path("date"));
            if (!ids.add(id) || previous != null && date > previous.date) {
                throw failure("repeated or unordered List comment cursor");
            }
            previous = new CommentCursor(date, id);
        }
        return previous;
    }

    private static long commentDate(JsonNode node) throws Failure {
        String value = node.isTextual() || node.isIntegralNumber() ? node.asText() : "";
        try {
            if (value.matches("[0-9]{1,19}")) {
                return Long.parseLong(value);
            }
        } catch (NumberFormatException ignored) {
            // The diagnostic must not include a provider field.
        }
        throw failure("missing or invalid Unix millisecond date in List comment");
    }

    static String identifier(ClickUpResource resource, JsonNode row) throws Failure {
        if (!row.isObject()) {
            throw failure("expected a resource object");
        }
        if (resource == ClickUpResource.TIME_TRACKING) {
            return id(row.path("user").path("id"), true);
        }
        if (resource == ClickUpResource.SPACE_TAGS
                || resource == ClickUpResource.TIME_TRACKING_TAGS) {
            return id(row.path("name"), true);
        }
        return id(row.path("id"), false);
    }

    private static String id(JsonNode node, boolean optional) throws Failure {
        if (optional && (node.isNull() || node.isMissingNode())) {
            return null;
        }
        String value = node.isTextual() || node.isIntegralNumber() ? node.asText() : null;
        if (!validId(value)) {
            throw failure("invalid provider record identity");
        }
        return value;
    }

    static boolean validId(String value) {
        return value != null
                && !value.isBlank()
                && value.length() <= 512
                && !".".equals(value)
                && !"..".equals(value)
                && value.codePoints().noneMatch(Character::isISOControl)
                && StandardCharsets.UTF_8.newEncoder().canEncode(value);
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
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is unavailable", e);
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

    static Failure failure(String message) {
        return new Failure(message);
    }

    /**
     * Holds ordered data and its continuation independently of checkpoint payloads.
     *
     * <p>The separate content digest detects repeated pages across outbound positions. Hidden
     * parents discard provider payloads after hashing and keep only the ordered identities.
     */
    static final class Page {
        final List<String> ids;
        final List<String> data;
        final boolean next;
        final CommentCursor comment;
        final String content;
        final String digest;

        Page(
                List<String> ids,
                List<String> data,
                boolean next,
                CommentCursor comment,
                String content,
                String digest) {
            this.ids = ids;
            this.data = data;
            this.next = next;
            this.comment = comment;
            this.content = content;
            this.digest = digest;
        }
    }

    /**
     * Identifies a List comment boundary by its Unix millisecond date and native ID.
     *
     * <p>Comments with the same timestamp remain distinct.
     */
    static final class CommentCursor implements Serializable {
        private static final long serialVersionUID = 1L;
        final long date;
        final String id;

        CommentCursor(long date, String id) {
            this.date = date;
            this.id = id;
        }

        String key() {
            return fingerprint(List.of(Long.toString(date), id));
        }
    }

    /**
     * Carries a fixed safe error that excludes secrets, opaque IDs and raw response data.
     *
     * <p>Transport workers preserve this type while unwrapping asynchronous results.
     */
    static final class Failure extends IOException {
        private static final long serialVersionUID = 1L;

        Failure(String message) {
            super("ClickUp source: " + message);
        }
    }
}
