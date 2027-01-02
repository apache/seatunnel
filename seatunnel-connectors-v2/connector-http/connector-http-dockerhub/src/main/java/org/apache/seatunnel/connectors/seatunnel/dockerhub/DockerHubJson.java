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

package org.apache.seatunnel.connectors.seatunnel.dockerhub;

import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonParser;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.StreamReadConstraints;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.StreamReadFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;

import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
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
 * Validates one bounded public Docker Hub response before any record is eligible to publish.
 *
 * <p>Native records retain their shape, order, optional fields and numeric precision.
 */
final class DockerHubJson {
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

    private DockerHubJson() {}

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
     * Validates the provider's complete page before exposing any rows.
     *
     * <p>The response contributes a validated next page number. The reader constructs the next
     * network target on the fixed origin.
     */
    static Page page(JsonNode root, DockerHubConfig config, int number) throws Failure {
        JsonNode rows = root.path("results");
        if (!rows.isArray() || rows.size() > config.pageSize) {
            throw failure("repository results are missing or exceed page_size");
        }
        JsonNode count = root.path("count");
        if (!count.isMissingNode()
                && !count.isNull()
                && (!count.isIntegralNumber() || count.bigIntegerValue().signum() < 0)) {
            throw failure("repository response has an invalid count");
        }
        boolean next = next(root.path("next"), config, number);
        MessageDigest digest = sha256();
        digestPart(digest, Boolean.toString(next));
        List<Item> items = new ArrayList<>(rows.size());
        Set<String> names = new HashSet<>();
        for (JsonNode row : rows) {
            JsonNode name = row.path("name");
            if (!row.isObject() || !name.isTextual() || !validName(name.textValue())) {
                throw failure("repository item has an invalid name");
            }
            if (!names.add(name.textValue())) {
                throw failure("response has repeated repository names");
            }
            JsonNode namespace = row.path("namespace");
            if (!namespace.isMissingNode()
                    && !namespace.isNull()
                    && (!namespace.isTextual()
                            || !config.namespace.equals(namespace.textValue()))) {
                throw failure("response repository belongs to a different namespace");
            }
            JsonNode privacy = row.path("is_private");
            if (!privacy.isMissingNode()
                    && !privacy.isNull()
                    && (!privacy.isBoolean() || privacy.booleanValue())) {
                throw failure("response repository is not public");
            }
            Item item = new Item(name.textValue(), row.toString());
            digestPart(digest, item.data);
            items.add(item);
        }
        return new Page(items, next, hex(digest.digest()));
    }

    private static boolean validName(String value) {
        return !value.isBlank()
                && value.length() <= 255
                && value.indexOf('/') < 0
                && value.chars().noneMatch(Character::isISOControl)
                && StandardCharsets.UTF_8.newEncoder().canEncode(value);
    }

    private static boolean next(JsonNode node, DockerHubConfig config, int number) throws Failure {
        if (node.isNull()) {
            return false;
        }
        if (!node.isTextual() || node.textValue().isBlank() || node.textValue().length() > 2048) {
            throw failure("repository response has an invalid next page");
        }
        URI uri;
        try {
            uri = new URI(node.textValue());
        } catch (URISyntaxException ignored) {
            throw failure("repository response has an invalid next page");
        }
        if (uri.isOpaque()
                || uri.getRawFragment() != null
                || uri.getRawUserInfo() != null
                || uri.getRawQuery() == null
                || !validLocation(uri, config)) {
            throw failure("continuation leaves the configured Docker Hub namespace");
        }
        Set<String> names = new HashSet<>();
        for (String parameter : uri.getRawQuery().split("&", -1)) {
            String[] pair = parameter.split("=", -1);
            if (pair.length != 2
                    || !names.add(pair[0])
                    || !validParameter(pair[0], pair[1], config, number)) {
                throw failure("continuation has incompatible pagination or ordering");
            }
        }
        if (!names.contains("page")) {
            throw failure("continuation is missing the next page number");
        }
        return true;
    }

    private static boolean validLocation(URI uri, DockerHubConfig config) {
        if (!uri.isAbsolute() && uri.getRawAuthority() == null) {
            return uri.getRawPath().isEmpty() || config.path.equals(uri.getRawPath());
        }
        return uri.isAbsolute()
                && "https".equalsIgnoreCase(uri.getScheme())
                && config.host.equalsIgnoreCase(uri.getHost())
                && (uri.getPort() == -1 || uri.getPort() == 443)
                && config.path.equals(uri.getRawPath());
    }

    private static boolean validParameter(
            String key, String value, DockerHubConfig config, int number) {
        switch (key) {
            case "page":
                return Integer.toString(number + 1).equals(value);
            case "page_size":
                return Integer.toString(config.pageSize).equals(value);
            case "ordering":
                return "name".equals(value);
            default:
                return false;
        }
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
     * Holds verified repositories from one provider page.
     *
     * <p>Only data and normalized continuation participate in the replay digest.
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
        final String name;
        final String data;

        Item(String name, String data) {
            this.name = name;
            this.data = data;
        }
    }

    /**
     * Carries a fixed, safe error message for the job log.
     *
     * <p>Provider response bodies and continuation values are excluded.
     */
    static final class Failure extends IOException {
        Failure(String reason) {
            super(reason);
        }
    }
}
