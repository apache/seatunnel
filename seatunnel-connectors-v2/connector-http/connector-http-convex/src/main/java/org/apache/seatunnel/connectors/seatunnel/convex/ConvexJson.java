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
package org.apache.seatunnel.connectors.seatunnel.convex;

import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonParser;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.StreamReadConstraints;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Iterator;
import java.util.Set;
import java.util.TreeSet;

/**
 * Strict precision-preserving parsing and page fingerprinting for Convex.
 *
 * <p>Failures carry only the operation name because provider responses can contain sensitive data.
 */
final class ConvexJson {
    private static final ObjectMapper JSON =
            new ObjectMapper(
                            JsonFactory.builder()
                                    .streamReadConstraints(
                                            StreamReadConstraints.builder()
                                                    .maxNestingDepth(80)
                                                    .maxNumberLength(256)
                                                    .build())
                                    .build())
                    .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
                    .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                    .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
                    .setNodeFactory(JsonNodeFactory.withExactBigDecimals(true));

    private ConvexJson() {}

    static JsonNode decode(byte[] response, String operation) throws ConvexReadException {
        try {
            String decoded =
                    StandardCharsets.UTF_8
                            .newDecoder()
                            .decode(ByteBuffer.wrap(response))
                            .toString();
            JsonNode root = JSON.readTree(decoded);
            if (root != null && !root.isMissingNode()) {
                return root;
            }
        } catch (IOException | RuntimeException invalid) {
            throw new ConvexReadException(operation, "invalid UTF-8 JSON response");
        }
        throw new ConvexReadException(operation, "expected a JSON response");
    }

    static String encode(JsonNode value, String operation) throws ConvexReadException {
        try {
            return JSON.writeValueAsString(value);
        } catch (IOException | RuntimeException invalid) {
            throw new ConvexReadException(operation, "could not encode JSON");
        }
    }

    static ObjectNode object() {
        return JSON.createObjectNode();
    }

    static ArrayNode array() {
        return JSON.createArrayNode();
    }

    /**
     * Fingerprints exact array order and values while ignoring object field serialization order.
     *
     * <p>Array order and original numeric values remain part of the replay comparison.
     */
    static String fingerprint(JsonNode root, String operation) throws ConvexReadException {
        return ConvexConnection.digest(encode(canonical(root), operation));
    }

    private static JsonNode canonical(JsonNode node) {
        if (node.isArray()) {
            ArrayNode sorted = JSON.createArrayNode();
            for (JsonNode item : node) {
                sorted.add(canonical(item));
            }
            return sorted;
        }
        if (node.isObject()) {
            ObjectNode sorted = JSON.createObjectNode();
            Set<String> names = new TreeSet<>();
            for (Iterator<String> fields = node.fieldNames(); fields.hasNext(); ) {
                names.add(fields.next());
            }
            for (String name : names) {
                sorted.set(name, canonical(node.get(name)));
            }
            return sorted;
        }
        return node;
    }
}
