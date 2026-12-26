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

package org.apache.seatunnel.connectors.seatunnel.httpserver;

import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonParser;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.StreamReadConstraints;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.StreamReadFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;

import org.apache.seatunnel.connectors.seatunnel.httpserver.HttpServerConfig.Format;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.StringReader;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.List;

/**
 * Validates complete request payloads before exposing any records.
 *
 * <p>Digests bind a client request identity to the original decoded bytes and projected metadata.
 */
final class HttpServerPayload {
    private static final int MAX_TOKENS = 100_000;
    private static final ObjectMapper JSON =
            new ObjectMapper(
                            JsonFactory.builder()
                                    .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
                                    .streamReadConstraints(
                                            StreamReadConstraints.builder()
                                                    .maxNestingDepth(64)
                                                    .maxNumberLength(256)
                                                    .maxStringLength(8 * 1024 * 1024)
                                                    .build())
                                    .build())
                    .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                    .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
                    .setNodeFactory(JsonNodeFactory.withExactBigDecimals(true));

    private HttpServerPayload() {}

    /**
     * Produces bounded text or binary records from one completely received message.
     *
     * <p>Empty text bodies and JSON arrays have zero rows but still participate in acknowledgement.
     */
    static List<Object> decode(Format format, byte[] body) throws InvalidPayload {
        if (format == Format.BINARY) {
            return List.of(body);
        }
        String text;
        try {
            text = StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(body)).toString();
        } catch (CharacterCodingException ignored) {
            throw new InvalidPayload(400);
        }
        List<Object> rows = new ArrayList<>();
        try {
            if (format == Format.JSON) {
                count(text, 0);
                JsonNode node = JSON.readTree(text);
                if (node != null && node.isArray()) {
                    for (JsonNode child : node) {
                        add(rows, record(child));
                    }
                } else {
                    add(rows, record(node));
                }
            } else {
                int tokens = 0;
                try (BufferedReader reader = new BufferedReader(new StringReader(text))) {
                    for (String line; (line = reader.readLine()) != null; ) {
                        if (format == Format.TEXT) {
                            add(rows, line);
                        } else if (!line.isBlank()) {
                            tokens = count(line, tokens);
                            add(rows, record(JSON.readTree(line)));
                        }
                    }
                }
            }
        } catch (InvalidPayload error) {
            throw error;
        } catch (IOException | RuntimeException ignored) {
            throw new InvalidPayload(400);
        }
        return rows;
    }

    private static int count(String input, int previous) throws IOException {
        int count = previous;
        try (JsonParser parser = JSON.getFactory().createParser(input)) {
            while (parser.nextToken() != null) {
                if (++count > MAX_TOKENS) {
                    throw new InvalidPayload(413);
                }
            }
        }
        return count;
    }

    private static String record(JsonNode value) throws InvalidPayload {
        if (value == null || !value.isObject()) {
            throw new InvalidPayload(400);
        }
        return value.toString();
    }

    private static void add(List<Object> rows, String value) throws InvalidPayload {
        if (rows.size() == HttpServerConfig.MAX_ROWS) {
            throw new InvalidPayload(413);
        }
        rows.add(value);
    }

    static int weight(List<Object> rows) {
        long bytes = 512;
        for (Object row : rows) {
            bytes +=
                    128L
                            + (row instanceof String
                                    ? 2L * ((String) row).length()
                                    : ((byte[]) row).length);
        }
        return Math.toIntExact(bytes);
    }

    static String requestDigest(String method, String path, String media, byte[] body) {
        MessageDigest digest = sha256();
        update(digest, method);
        update(digest, path);
        update(digest, media == null ? "" : media);
        digest.update(body);
        return hex(digest.digest());
    }

    static String fingerprint(List<String> values) {
        MessageDigest digest = sha256();
        for (String value : values) {
            update(digest, value);
        }
        return hex(digest.digest());
    }

    static byte[] tokenDigest(String token) {
        return sha256().digest(token.getBytes(StandardCharsets.US_ASCII));
    }

    private static void update(MessageDigest digest, String value) {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(bytes.length).array());
        digest.update(bytes);
    }

    private static MessageDigest sha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException error) {
            throw new IllegalStateException("SHA-256 is unavailable", error);
        }
    }

    private static String hex(byte[] bytes) {
        StringBuilder value = new StringBuilder(bytes.length * 2);
        for (byte digit : bytes) {
            value.append(Character.forDigit((digit >>> 4) & 15, 16));
            value.append(Character.forDigit(digit & 15, 16));
        }
        return value.toString();
    }

    /**
     * Carries a fixed client-facing request status without content or credentials.
     *
     * <p>Handler errors never include request values in a response message.
     */
    static final class InvalidPayload extends IOException {
        private static final long serialVersionUID = 1L;
        final int status;

        InvalidPayload(int status) {
            this.status = status;
        }
    }
}
