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

package org.apache.seatunnel.connectors.seatunnel.cursor;

import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonParser;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.StreamReadConstraints;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.StreamReadFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.connectors.seatunnel.cursor.CursorConfig.Resource;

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
 * Validates one complete Cursor team response before any record is eligible to publish.
 *
 * <p>Native records retain their shape, order, optional fields and numeric precision.
 */
final class CursorJson {
    private static final int MAX_TOKENS = 2_000_000;
    private static final Pattern EPOCH = Pattern.compile("[0-9]{1,15}");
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

    private CursorJson() {}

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
     * Formats a native read request once so retries reuse its precise body.
     *
     * <p>Member retrieval is the only GET and has no request body.
     */
    static byte[] body(CursorConfig config, int page, long start, long end) {
        if (config.resource == Resource.MEMBERS) {
            return null;
        }
        ObjectNode body =
                JSON.createObjectNode().put("page", page).put("pageSize", config.pageSize);
        if (config.resource.dated()) {
            body.put("startDate", start).put("endDate", end);
        }
        return body.toString().getBytes(StandardCharsets.UTF_8);
    }

    /**
     * Validates the selected native collection and its continuation before publication.
     *
     * <p>Daily pages count users, so their record bound allows multiple UTC days per user.
     */
    static Page page(JsonNode root, CursorConfig config, int page, long start, long end)
            throws Failure {
        Resource resource = config.resource;
        JsonNode rows = root.path(resource.collection);
        if (!rows.isArray()) {
            throw failure("response must contain the " + resource.collection + " array");
        }
        if (rows.size() > config.maxRows()) {
            throw failure("response exceeds the resource row limit");
        }
        if (resource.dated() && root.has("period")) {
            JsonNode period = root.path("period");
            if (epoch(period.path("startDate"), "period.startDate", false) != start
                    || epoch(period.path("endDate"), "period.endDate", false) != end) {
                throw failure("response period does not match the requested window");
            }
        }

        Long cycle =
                resource == Resource.SPEND
                        ? epoch(
                                root.path("subscriptionCycleStart"),
                                "subscriptionCycleStart",
                                false)
                        : null;
        boolean next = hasNext(root, resource, page, config.pageSize);
        List<Item> items = new ArrayList<>(rows.size());
        MessageDigest digest = sha256();
        update(digest, Boolean.toString(next));
        update(digest, cycle == null ? "" : Long.toString(cycle));
        for (JsonNode row : rows) {
            Item item = item(row, resource, start, end);
            items.add(item);
            update(digest, item.data);
        }
        return new Page(items, hex(digest.digest()), next, cycle);
    }

    private static boolean hasNext(JsonNode root, Resource resource, int page, int size)
            throws Failure {
        if (resource == Resource.MEMBERS) {
            return false;
        }
        if (resource == Resource.SPEND) {
            int total = count(root.path("totalPages"), "totalPages");
            validateOptionalCount(root, "totalMembers");
            if (page > Math.max(1, total)) {
                throw failure("spend page exceeds reported totalPages");
            }
            return page < total;
        }

        boolean daily = resource == Resource.DAILY_USAGE;
        JsonNode metadata = root.path("pagination");
        int actual = count(metadata.path(daily ? "page" : "currentPage"), "pagination page");
        int pages =
                count(metadata.path(daily ? "totalPages" : "numPages"), "pagination page count");
        int actualSize = count(metadata.path("pageSize"), "pagination pageSize");
        JsonNode next = metadata.path("hasNextPage");
        validateOptionalCount(
                daily ? metadata : root, daily ? "totalUsers" : "totalUsageEventsCount");
        if (actual != page
                || actualSize < 1
                || actualSize > size
                || page > Math.max(1, pages)
                || !next.isBoolean()
                || next.booleanValue() != (page < pages)) {
            throw failure("response pagination does not match the requested page");
        }
        return next.booleanValue();
    }

    private static void validateOptionalCount(JsonNode parent, String field) throws Failure {
        if (parent.has(field) && !parent.get(field).isNull()) {
            JsonNode value = parent.get(field);
            if (!value.isIntegralNumber() || !value.canConvertToLong() || value.longValue() < 0) {
                throw failure("response has an invalid " + field);
            }
        }
    }

    private static int count(JsonNode value, String field) throws Failure {
        if (!value.isIntegralNumber() || !value.canConvertToInt() || value.intValue() < 0) {
            throw failure("response has an invalid " + field);
        }
        return value.intValue();
    }

    private static Item item(JsonNode row, Resource resource, long start, long end) throws Failure {
        if (!row.isObject()) {
            throw failure("response rows must be JSON objects");
        }
        String id = null;
        Long timestamp = null;
        String email =
                text(
                        row.path(resource == Resource.USAGE_EVENTS ? "userEmail" : "email"),
                        "user email",
                        false);
        switch (resource) {
            case MEMBERS:
                id = text(row.path("id"), "id", true);
                break;
            case SPEND:
                id = text(row.path("userId"), "userId", true);
                break;
            case DAILY_USAGE:
                JsonNode userId = row.path("userId");
                if (!userId.isIntegralNumber()) {
                    throw failure("daily usage row has an invalid numeric userId");
                }
                id = userId.bigIntegerValue().toString();
                timestamp = epoch(row.path("date"), "date", false);
                break;
            case USAGE_EVENTS:
                timestamp = epoch(row.path("timestamp"), "timestamp", true);
                break;
            default:
                throw failure("unsupported resource");
        }
        if (timestamp != null && (timestamp < start || timestamp > end)) {
            throw failure("row timestamp is outside the requested window");
        }
        return new Item(id, email, timestamp, row.toString());
    }

    private static long epoch(JsonNode node, String field, boolean allowText) throws Failure {
        long value;
        if (node.isIntegralNumber() && node.canConvertToLong()) {
            value = node.longValue();
        } else if (allowText && node.isTextual() && EPOCH.matcher(node.textValue()).matches()) {
            value = Long.parseLong(node.textValue());
        } else {
            throw failure("response has an invalid millisecond " + field);
        }
        if (value < 0 || value > CursorConfig.MAX_TIME_MS) {
            throw failure("response has an invalid millisecond " + field);
        }
        return value;
    }

    private static String text(JsonNode node, String field, boolean required) throws Failure {
        if (!required && (node.isMissingNode() || node.isNull())) {
            return null;
        }
        String value = node.textValue();
        if (value == null
                || value.isBlank()
                || value.length() > 1024
                || value.codePoints().anyMatch(Character::isISOControl)
                || !StandardCharsets.UTF_8.newEncoder().canEncode(value)) {
            throw failure("response row has an invalid " + field);
        }
        return value;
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
     * Holds the fully validated native rows and continuation information.
     *
     * <p>Its digest covers row order and continuation without retaining response bodies in state.
     */
    static final class Page {
        final List<Item> rows;
        final String digest;
        final boolean next;
        final Long cycle;

        Page(List<Item> rows, String digest, boolean next, Long cycle) {
            this.rows = rows;
            this.digest = digest;
            this.next = next;
            this.cycle = cycle;
        }
    }

    /**
     * Projects documented metadata while retaining the complete native record.
     *
     * <p>Events without a stable record ID keep a null identity and are never synthesized.
     */
    static final class Item {
        final String id;
        final String email;
        final Long timestamp;
        final String data;

        Item(String id, String email, Long timestamp, String data) {
            this.id = id;
            this.email = email;
            this.timestamp = timestamp;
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
