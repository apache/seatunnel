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

package org.apache.seatunnel.connectors.seatunnel.discord;

import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonParser;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.StreamReadConstraints;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.StreamReadFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;

import org.apache.seatunnel.connectors.seatunnel.discord.DiscordFrame.Kind;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.DateTimeException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Validates one bounded Discord API response before any record is eligible to publish.
 *
 * <p>Native records retain their shape, order, optional fields and numeric precision.
 */
final class DiscordJson {
    private static final Pattern SNOWFLAKE = Pattern.compile("[1-9][0-9]*");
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

    private DiscordJson() {}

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
        if (root == null || !(root.isObject() || root.isArray())) {
            throw failure("response must be a JSON object or array");
        }
        return root;
    }

    /**
     * Validates a full page, request scope and continuation before publication.
     *
     * <p>Inventory digests track routing fields while output digests track native JSON fields.
     */
    static Page page(JsonNode root, DiscordFrame frame, int limit, boolean inventory)
            throws Failure {
        if (root == null) {
            if (frame.digest != null || !frame.boundary.isEmpty()) {
                throw failure("checkpointed or overlapping page disappeared");
            }
            return new Page(List.of(), null, List.of(), fingerprint(List.of()), true);
        }
        JsonNode rows = frame.kind.threadResponse() ? root.path("threads") : root;
        if (!rows.isArray() || rows.size() > limit) {
            throw failure("malformed or oversized response collection");
        }
        JsonNode hasMore = root.path("has_more");
        if (frame.kind.archive() && !hasMore.isBoolean()) {
            throw failure("archive response has an invalid has_more");
        }
        MessageDigest digest = sha256();
        List<Item> items = new ArrayList<>(rows.size());
        Set<String> seen = new HashSet<>();
        Set<String> missing = new HashSet<>(frame.boundary);
        Instant overlap =
                frame.kind.archive() && frame.cursor != null ? timestamp(frame.cursor) : null;
        String cursor = null;
        Instant oldest = null;
        List<String> boundary = new ArrayList<>();
        for (JsonNode row : rows) {
            Item item = item(row, frame, inventory);
            if (!seen.add(item.id)) {
                throw failure("response contains duplicate entity IDs");
            }
            if (frame.kind.usesSnowflake()) {
                cursor = snowflakeCursor(frame, item.id, cursor);
            }
            boolean repeated = false;
            if (frame.kind.archive()) {
                Instant time = item.archiveTime;
                if ((oldest != null && time.isAfter(oldest))
                        || (overlap != null && time.isAfter(overlap))) {
                    throw failure("archive timestamps do not follow the requested boundary");
                }
                repeated = overlap != null && time.equals(overlap) && missing.remove(item.id);
                if (!time.equals(oldest)) {
                    oldest = time;
                    boundary.clear();
                }
                boundary.add(item.id);
            }
            digestPart(digest, item.id);
            digestPart(digest, inventory ? routeDigest(item) : item.data);
            items.add(repeated ? null : item);
        }
        if (!missing.isEmpty()) {
            throw failure("archive overlap lost a previously observed boundary thread");
        }
        String next = null;
        if (frame.kind.archive() && hasMore.booleanValue()) {
            if (oldest == null || (overlap != null && !oldest.isBefore(overlap))) {
                throw failure(
                        "archive timestamp group exceeds the provider page or did not advance");
            }
            next = oldest.toString();
        } else if (frame.kind.usesSnowflake() && rows.size() == limit) {
            next = cursor;
        }
        List<String> nextBoundary =
                frame.kind.archive() && next != null ? List.copyOf(boundary) : List.of();
        digestPart(digest, next == null ? "" : next);
        nextBoundary.forEach(id -> digestPart(digest, id));
        return new Page(items, next, nextBoundary, hex(digest.digest()), false);
    }

    private static String snowflakeCursor(DiscordFrame frame, String id, String current)
            throws Failure {
        boolean descending = frame.kind == Kind.MESSAGES;
        if (frame.cursor != null) {
            int compare = compareId(id, frame.cursor);
            if (descending ? compare >= 0 : compare <= 0) {
                throw failure("snowflake did not advance beyond the requested cursor");
            }
        }
        if (current == null) {
            return id;
        }
        int compare = compareId(id, current);
        return (descending ? compare < 0 : compare > 0) ? id : current;
    }

    private static Item item(JsonNode row, DiscordFrame frame, boolean inventory) throws Failure {
        if (!row.isObject()) {
            throw failure("response records must be JSON objects");
        }
        Kind kind = frame.kind;
        String id = id(kind == Kind.MEMBERS ? row.path("user").path("id") : row.path("id"));
        JsonNode guild = row.path("guild_id");
        if (frame.guild != null
                && !guild.isMissingNode()
                && !guild.isNull()
                && !frame.guild.equals(id(guild))) {
            throw failure("response record belongs to a different guild");
        }
        String parent = null;
        Instant archiveTime = null;
        int type = -1;
        if (kind.threadResponse() || kind == Kind.CHANNELS || kind == Kind.MESSAGE_CHANNELS) {
            JsonNode field = row.path("type");
            if (!field.isIntegralNumber() || !field.canConvertToInt() || field.intValue() < 0) {
                throw failure("channel or thread is missing its numeric type");
            }
            type = field.intValue();
        }
        if (kind.threadResponse() && row.hasNonNull("parent_id")) {
            parent = id(row.get("parent_id"));
            if (kind.archive() && !frame.channel.equals(parent)) {
                throw failure("thread belongs to a different channel");
            }
        }
        if (kind.archive()) {
            JsonNode time = row.path("thread_metadata").path("archive_timestamp");
            if (!time.isTextual()) {
                throw failure("archive thread lacks archive_timestamp");
            }
            archiveTime = timestamp(time.textValue());
        }
        if (kind == Kind.MESSAGES && !frame.channel.equals(id(row.path("channel_id")))) {
            throw failure("message belongs to a different channel");
        }
        return new Item(id, parent, type, archiveTime, inventory ? null : row.toString());
    }

    private static String routeDigest(Item item) {
        return item.type + "/" + item.parent + "/" + item.archiveTime;
    }

    private static String id(JsonNode node) throws Failure {
        if (!node.isTextual() || !isId(node.textValue())) {
            throw failure("response has an invalid Discord snowflake");
        }
        return node.textValue();
    }

    static boolean isId(String value) {
        return value != null
                && value.length() <= 20
                && SNOWFLAKE.matcher(value).matches()
                && compareId(value, "18446744073709551615") <= 0;
    }

    private static int compareId(String left, String right) {
        int length = Integer.compare(left.length(), right.length());
        return length == 0 ? left.compareTo(right) : length;
    }

    static Instant timestamp(String value) throws Failure {
        try {
            if (value.length() <= 40) {
                Instant time = Instant.parse(value);
                if (time.getEpochSecond() >= 0 && time.getEpochSecond() < 253402300799L) {
                    return time;
                }
            }
        } catch (DateTimeException ignored) {
            // Report the fixed error without the supplied timestamp.
        }
        throw failure("archive thread has an invalid ISO-8601 timestamp");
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
     * Carries validated items and the next provider cursor.
     *
     * <p>Null entries preserve offsets for thread IDs already read at the overlapping boundary.
     */
    static final class Page {
        final List<Item> items;
        final String next;
        final List<String> boundary;
        final String digest;
        final boolean skipped;

        Page(List<Item> items, String next, List<String> boundary, String digest, boolean skipped) {
            this.items = items;
            this.next = next;
            this.boundary = boundary;
            this.digest = digest;
            this.skipped = skipped;
        }
    }

    /**
     * Holds one native row or a parent routing identity.
     *
     * <p>Parent inventory can retain just the routing fields and discard its JSON body.
     */
    static final class Item {
        final String id;
        final String parent;
        final int type;
        final Instant archiveTime;
        final String data;

        Item(String id, String parent, int type, Instant archiveTime, String data) {
            this.id = id;
            this.parent = parent;
            this.type = type;
            this.archiveTime = archiveTime;
            this.data = data;
        }
    }

    /**
     * Reports sanitized network or response errors.
     *
     * <p>Causes and received payloads are kept out of thrown messages.
     */
    static final class Failure extends IOException {
        Failure(String reason) {
            super(reason);
        }
    }
}
