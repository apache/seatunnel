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

package org.apache.seatunnel.connectors.seatunnel.devinai;

import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonParser;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.StreamReadConstraints;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.StreamReadFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.connectors.seatunnel.devinai.DevinAIConfig.Resource;
import org.apache.seatunnel.connectors.seatunnel.devinai.DevinAISource.Position;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.List;

/**
 * Validates one bounded Devin v3 API response before any record is eligible to publish.
 *
 * <p>Native records retain their shape, order, optional fields and numeric precision.
 */
final class DevinAIJson {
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

    private DevinAIJson() {}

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
     * Validates a page fully before it can advance checkpointed progress.
     *
     * <p>Parent inventory digests cover the routing identities and selection times. Output page
     * digests cover all projected records, including rejected-by-date positions.
     */
    static Page page(
            JsonNode root,
            DevinAIConfig config,
            Position position,
            boolean inventory,
            String parent)
            throws Failure {
        Resource resource = inventory ? Resource.SESSIONS : config.resource;
        JsonNode rows = root.path("items");
        if (!rows.isArray() || rows.size() > config.pageSize) {
            throw failure("response items are missing or exceed page_size");
        }
        JsonNode next = root.get("has_next_page");
        JsonNode cursor = root.get("end_cursor");
        if (next != null && !next.isBoolean()) {
            throw failure("response has an invalid has_next_page");
        }
        String after = null;
        if (next != null && next.booleanValue()) {
            if (cursor == null || !cursor.isTextual() || !validCursor(cursor.textValue(), config)) {
                throw failure("continuation is missing or invalid");
            }
            after = cursor.textValue();
            if (position.seen(after)) {
                throw failure("pagination cursor repeated");
            }
        } else if (next == null && cursor != null && !cursor.isNull()) {
            throw failure("continuation is missing has_next_page");
        }
        MessageDigest pageDigest = sha256();
        digestPart(pageDigest, after == null ? "" : after);
        List<Item> items = new ArrayList<>(rows.size());
        for (JsonNode row : rows) {
            if (!row.isObject()) {
                throw failure("response items must be JSON objects");
            }
            JsonNode key = row.path(resource.key);
            if (!key.isTextual()
                    || key.textValue().isBlank()
                    || key.textValue().length() > 256
                    || !key.textValue().chars().noneMatch(Character::isISOControl)
                    || !StandardCharsets.UTF_8.newEncoder().canEncode(key.textValue())) {
                throw failure("response item has an invalid resource identity");
            }
            String id = key.textValue();
            long created = created(row.path("created_at"));
            boolean eligible = config.first == null || parent != null || created >= config.first;
            String data =
                    inventory
                            ? null
                            : (resource == Resource.SECRETS ? secretMetadata(row) : row).toString();
            if (inventory) {
                if (!id.matches("(?:devin-)?[A-Za-z0-9_-]+") || id.equals("devin-")) {
                    throw failure("response has an invalid session ID for messages");
                }
                digestPart(pageDigest, id);
                digestPart(pageDigest, Long.toString(created));
            } else {
                digestPart(pageDigest, data);
            }
            items.add(eligible ? new Item(id, created, data) : null);
        }
        return new Page(items, after, hex(pageDigest.digest()));
    }

    static boolean validCursor(String value, DevinAIConfig config) {
        return value != null
                && !value.isBlank()
                && value.length() <= 2048
                && !value.contains(config.token)
                && value.chars().noneMatch(Character::isISOControl)
                && StandardCharsets.UTF_8.newEncoder().canEncode(value);
    }

    private static long created(JsonNode value) throws Failure {
        if (!value.isIntegralNumber()
                || !value.canConvertToLong()
                || value.longValue() < 0
                || value.longValue() > 253402300799L) {
            throw failure("response item has an invalid epoch-second created_at");
        }
        return value.longValue();
    }

    /**
     * Retains only the published secret metadata schema, with scalar type checks.
     *
     * <p>This excludes extensions and rejects structured values even under a permitted field name.
     */
    private static ObjectNode secretMetadata(JsonNode row) throws Failure {
        ObjectNode metadata = JSON.createObjectNode();
        for (String field :
                List.of(
                        "secret_id",
                        "key",
                        "note",
                        "is_sensitive",
                        "created_by",
                        "created_at",
                        "secret_type",
                        "access_type",
                        "updated_at",
                        "updated_by")) {
            JsonNode value = row.get(field);
            if (value == null) {
                continue;
            }
            boolean valid;
            switch (field) {
                case "is_sensitive":
                    valid = value.isBoolean();
                    break;
                case "created_at":
                    created(value);
                    valid = true;
                    break;
                case "updated_at":
                    if (!value.isNull()) {
                        created(value);
                    }
                    valid = true;
                    break;
                default:
                    valid =
                            value.isTextual()
                                    || (field.equals("key")
                                                    || field.equals("note")
                                                    || field.equals("updated_by"))
                                            && value.isNull();
                    break;
            }
            if (!valid) {
                throw failure("response has invalid secret metadata");
            }
            metadata.set(field, value);
        }
        return metadata;
    }

    static String fingerprint(List<String> values) {
        MessageDigest digest = sha256();
        values.forEach(value -> digestPart(digest, value));
        return hex(digest.digest());
    }

    static String fingerprint(String value) {
        return fingerprint(List.of(value));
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
     * Carries the validated records and cursor transition for a single request.
     *
     * <p>Null list entries keep raw offsets for session records before the lower bound.
     */
    static final class Page {
        final List<Item> items;
        final String after;
        final String digest;

        Page(List<Item> items, String after, String digest) {
            this.items = items;
            this.after = after;
            this.digest = digest;
        }
    }

    /**
     * Holds one native row or one inventory identity.
     *
     * <p>Inventory identities have no serialized record body.
     */
    static final class Item {
        final String id;
        final long created;
        final String data;

        Item(String id, long created, String data) {
            this.id = id;
            this.created = created;
            this.data = data;
        }
    }

    /**
     * Fetch or validation failure safe to report without provider payloads.
     *
     * <p>Construct messages from fixed text, without received fields, tokens or URLs.
     */
    static final class Failure extends IOException {
        Failure(String reason) {
            super(reason);
        }
    }
}
