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

package org.apache.seatunnel.connectors.seatunnel.dust;

import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonParser;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.StreamReadConstraints;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.StreamReadFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.connectors.seatunnel.dust.DustConfig.Resource;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.List;

/**
 * Validates one bounded Dust export before any record is eligible to publish.
 *
 * <p>Native records retain their shape, order, optional fields and numeric precision.
 */
final class DustJson {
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

    private DustJson() {}

    /**
     * Parses one bounded UTF-8 response array.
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
     * Validates the whole response and records the ordered native rows before any output.
     *
     * <p>User snapshots add the requested date. Agents aggregate the whole interval and have no
     * daily coordinate.
     */
    static Export export(JsonNode root, DustConfig config, long day) throws Failure {
        if (root.size() > config.maxRows) {
            throw failure("response exceeds max_rows_per_export");
        }
        String expected = LocalDate.ofEpochDay(day).toString();
        MessageDigest digest = sha256();
        List<Item> items = new ArrayList<>(root.size());
        for (JsonNode row : root) {
            if (!row.isObject()) {
                throw failure("export contains a non-object row");
            }
            String id = row.path(config.resource.identity).textValue();
            if (id == null
                    || id.isBlank()
                    || id.length() > 4096
                    || id.chars().anyMatch(Character::isISOControl)
                    || !StandardCharsets.UTF_8.newEncoder().canEncode(id)) {
                throw failure("export row has an invalid resource identity");
            }
            String date = expected;
            switch (config.resource) {
                case AGENTS:
                    date = null;
                    break;
                case USERS:
                    if (row.has("snapshot_date")
                            && !expected.equals(row.path("snapshot_date").textValue())) {
                        throw failure("user row conflicts with its snapshot date");
                    }
                    ((ObjectNode) row).put("snapshot_date", expected);
                    break;
                case MESSAGES:
                    date = messageDay(row.path("createdAt").textValue());
                    break;
                default:
                    date = row.path("date").textValue();
            }
            if (config.resource != Resource.AGENTS && !expected.equals(date)) {
                throw failure("export row does not belong to the requested UTC day");
            }
            String data = row.toString();
            digestPart(digest, data);
            items.add(new Item(id, date, data));
        }
        return new Export(items, hex(digest.digest()));
    }

    private static String messageDay(String value) throws Failure {
        if (value != null && value.length() >= 10 && value.length() <= 40) {
            try {
                if (value.length() == 10) {
                    return DustConfig.day(value).toString();
                }
                if (value.length() < 16) {
                    throw failure("message row has an invalid createdAt timestamp");
                }
                String timestamp =
                        value.charAt(10) == ' '
                                ? value.substring(0, 10) + 'T' + value.substring(11)
                                : value;
                if (timestamp.endsWith("Z")
                        || timestamp.indexOf('+', 16) >= 0
                        || timestamp.indexOf('-', 16) >= 0) {
                    return OffsetDateTime.parse(timestamp, DateTimeFormatter.ISO_OFFSET_DATE_TIME)
                            .withOffsetSameInstant(ZoneOffset.UTC)
                            .toLocalDate()
                            .toString();
                }
                return LocalDateTime.parse(timestamp, DateTimeFormatter.ISO_LOCAL_DATE_TIME)
                        .toLocalDate()
                        .toString();
            } catch (DateTimeParseException ignored) {
                // Report only the field shape, since the record may contain user data.
            }
        }
        throw failure("message row has an invalid createdAt timestamp");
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
     * Holds validated list items with an ordered digest.
     *
     * <p>Null slots preserve the offsets of otherwise valid records outside the time range.
     */
    static final class Export {
        final List<Item> items;
        final String digest;

        Export(List<Item> items, String digest) {
            this.items = items;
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
        final String date;
        final String data;

        Item(String id, String date, String data) {
            this.id = id;
            this.date = date;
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
