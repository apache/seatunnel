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
package org.apache.seatunnel.connectors.seatunnel.codefresh;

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
 * Strict precision-preserving parsing and page fingerprinting for Codefresh.
 *
 * <p>Failures carry only the operation name because provider responses can contain sensitive data.
 */
final class CodefreshJson {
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

    private CodefreshJson() {}

    static JsonNode root(byte[] response, CodefreshResource resource)
            throws CodefreshReadException {
        try {
            String decoded =
                    StandardCharsets.UTF_8
                            .newDecoder()
                            .decode(ByteBuffer.wrap(response))
                            .toString();
            JsonNode root = JSON.readTree(decoded);
            if (root != null && (root.isObject() || root.isArray())) {
                return root;
            }
        } catch (IOException | RuntimeException invalid) {
            throw resource.failure("invalid UTF-8 JSON response");
        }
        throw resource.failure("expected a JSON response object or array");
    }

    static String record(JsonNode value, CodefreshResource resource) throws CodefreshReadException {
        try {
            return JSON.writeValueAsString(value);
        } catch (IOException | RuntimeException invalid) {
            throw resource.failure("could not preserve the provider record");
        }
    }

    /**
     * Fingerprints exact array order and values while ignoring object field serialization order.
     *
     * <p>Each fresh build cursor has a different session ID. The echoed ID is the only response
     * field skipped for that cursor's replay comparison.
     */
    static String fingerprint(JsonNode root, CodefreshResource resource)
            throws CodefreshReadException {
        JsonNode canonical = canonical(root);
        JsonNode pagination = canonical.path("pagination");
        if (resource == CodefreshResource.BUILDS && pagination.isObject()) {
            ((ObjectNode) pagination).remove("sessionId");
        }
        return CodefreshConfig.digest(record(canonical, resource));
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
