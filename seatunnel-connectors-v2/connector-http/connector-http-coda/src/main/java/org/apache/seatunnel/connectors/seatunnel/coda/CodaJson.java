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

package org.apache.seatunnel.connectors.seatunnel.coda;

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
import java.net.URLDecoder;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.List;

/**
 * Validates complete Coda pages before any of their rows become eligible for publication.
 *
 * <p>The payload preserves provider order, typed cells and repeated content items. Page links are
 * validated as continuation metadata and never used directly as request targets.
 */
final class CodaJson {
    private static final int MAX_TOKENS = 500000;
    static final int MAX_PAGE_ROWS = 10000;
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

    private CodaJson() {}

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
     * Validates the complete ordered page, including the continuation within the same collection.
     *
     * <p>Hidden parent pages retain only IDs while hashing every raw record for reliable restore.
     */
    static Page page(JsonNode root, CodaResource resource, String path, boolean selected)
            throws Failure {
        JsonNode items = root.path("items");
        if (!items.isArray() || items.size() > MAX_PAGE_ROWS) {
            throw failure("invalid items array or provider page exceeds the row limit");
        }
        String token = optionalText(root.path("nextPageToken"), "nextPageToken", 4096);
        String link = optionalText(root.path("nextPageLink"), "nextPageLink", 32768);
        if (resource == CodaResource.CATEGORIES && (token != null || link != null)) {
            throw failure("unexpected continuation for categories");
        }
        if (link != null) {
            String fromLink = linkToken(link, path);
            if (token != null && !token.equals(fromLink)) {
                throw failure("nextPageToken disagrees with nextPageLink");
            }
            token = fromLink;
        }
        if (token != null && !validToken(token)) {
            throw failure("invalid nextPageToken");
        }
        MessageDigest digest = sha256();
        List<Item> records = new ArrayList<>(items.size());
        for (JsonNode row : items) {
            String id = identifier(row, resource);
            String data = row.toString();
            update(digest, data);
            records.add(new Item(id, selected ? data : null));
        }
        update(digest, token == null ? "" : token);
        return new Page(records, token, hex(digest.digest()));
    }

    private static String identifier(JsonNode row, CodaResource resource) throws Failure {
        if (!row.isObject()) {
            throw failure("record must be an object");
        }
        String field = resource == CodaResource.CATEGORIES ? "name" : "id";
        JsonNode node = row.path(field);
        if (resource == CodaResource.CONTENT && (node.isMissingNode() || node.isNull())) {
            return null;
        }
        String text = node.textValue();
        if (text == null
                || text.isBlank()
                || text.length() > 512
                || text.codePoints().anyMatch(Character::isISOControl)
                || !StandardCharsets.UTF_8.newEncoder().canEncode(text)) {
            throw failure("record has an invalid " + field);
        }
        if (resource != CodaResource.CATEGORIES
                && (text.equals(".")
                        || text.equals("..")
                        || text.indexOf('/') >= 0
                        || text.indexOf('\\') >= 0
                        || text.indexOf('%') >= 0)) {
            throw failure("record id is not a safe path segment");
        }
        return text;
    }

    private static String optionalText(JsonNode node, String field, int max) throws Failure {
        if (node.isMissingNode() || node.isNull()) {
            return null;
        }
        String value = node.textValue();
        if (value == null || value.length() > max) {
            throw failure("invalid " + field);
        }
        return value.isEmpty() ? null : value;
    }

    /**
     * Interprets only the token in an API-provided link whose wire path matches this scope.
     *
     * <p>Origin, authority and exact path are validated before extracting the single token. Other
     * query fields from the link do not travel to the service.
     */
    private static String linkToken(String link, String path) throws Failure {
        try {
            URI target = URI.create(link);
            boolean fixedOrigin =
                    "https".equalsIgnoreCase(target.getScheme())
                            && "coda.io".equalsIgnoreCase(target.getHost())
                            && (target.getPort() == -1 || target.getPort() == 443);
            boolean relative = target.getScheme() == null && target.getRawAuthority() == null;
            if ((!fixedOrigin && !relative)
                    || target.getRawUserInfo() != null
                    || target.getRawFragment() != null
                    || !path.equals(target.getRawPath())
                    || target.getRawQuery() == null) {
                throw failure("nextPageLink leaves the current API collection");
            }
            String token = null;
            for (String parameter : target.getRawQuery().split("&", -1)) {
                int equals = parameter.indexOf('=');
                String key = decode(equals < 0 ? parameter : parameter.substring(0, equals));
                if ("pageToken".equals(key)) {
                    if (token != null || equals < 0) {
                        throw failure("nextPageLink must contain exactly one pageToken");
                    }
                    token = decode(parameter.substring(equals + 1));
                }
            }
            if (!validToken(token)) {
                throw failure("nextPageLink has no valid pageToken");
            }
            return token;
        } catch (IllegalArgumentException ignored) {
            throw failure("malformed nextPageLink");
        }
    }

    private static String decode(String value) {
        // Query tokens are URI components, so an unescaped '+' remains a literal plus.
        return URLDecoder.decode(value.replace("+", "%2B"), StandardCharsets.UTF_8);
    }

    static boolean validToken(String value) {
        return value != null
                && !value.isEmpty()
                && value.length() <= 4096
                && value.chars().allMatch(ch -> ch >= 33 && ch <= 126);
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
     * Holds one validated provider list page and its continuation.
     *
     * <p>The digest covers every raw item in provider order, even hidden parent inventory.
     */
    static final class Page {
        final List<Item> items;
        final String token;
        final String digest;

        Page(List<Item> items, String token, String digest) {
            this.items = items;
            this.token = token;
            this.digest = digest;
        }
    }

    /**
     * Carries a provider identity and, for emitted records, the intact JSON object.
     *
     * <p>An anonymous content line retains its occurrence and has a null identity.
     */
    static final class Item {
        final String id;
        final String data;

        Item(String id, String data) {
            this.id = id;
            this.data = data;
        }
    }

    /**
     * Carries a fixed job-facing failure independent of provider input.
     *
     * <p>Reader and transport workers preserve this error across asynchronous boundaries.
     */
    static final class Failure extends IOException {
        private static final long serialVersionUID = 1L;

        Failure(String reason) {
            super(reason);
        }
    }
}
