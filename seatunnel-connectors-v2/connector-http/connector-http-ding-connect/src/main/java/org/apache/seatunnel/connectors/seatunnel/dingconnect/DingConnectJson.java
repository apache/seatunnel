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
package org.apache.seatunnel.connectors.seatunnel.dingconnect;

import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonGenerator;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonParser;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.StreamReadConstraints;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.DigestOutputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Iterator;
import java.util.Set;
import java.util.TreeSet;

/**
 * Strict precision-preserving parsing and page fingerprinting for DingConnect.
 *
 * <p>Failures carry only the operation name because provider responses can contain sensitive data.
 */
final class DingConnectJson {
    private static final ObjectMapper JSON =
            new ObjectMapper(
                            JsonFactory.builder()
                                    .streamReadConstraints(
                                            StreamReadConstraints.builder()
                                                    .maxNestingDepth(80)
                                                    .maxNumberLength(256)
                                                    .maxStringLength(8 * 1024 * 1024)
                                                    .build())
                                    .build())
                    .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
                    .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                    .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
                    .setNodeFactory(JsonNodeFactory.withExactBigDecimals(true));

    private DingConnectJson() {}

    static JsonNode root(byte[] response, DingConnectResource resource)
            throws DingConnectReadException {
        try {
            String decoded =
                    StandardCharsets.UTF_8
                            .newDecoder()
                            .decode(ByteBuffer.wrap(response))
                            .toString();
            JsonNode root = JSON.readTree(decoded);
            if (root != null && root.isObject()) {
                return root;
            }
        } catch (IOException | RuntimeException invalid) {
            throw resource.failure("invalid UTF-8 JSON response");
        }
        throw resource.failure("expected a JSON response object");
    }

    static String record(JsonNode value, DingConnectResource resource)
            throws DingConnectReadException {
        try {
            return JSON.writeValueAsString(value);
        } catch (IOException | RuntimeException invalid) {
            throw resource.failure("could not preserve the provider record");
        }
    }

    /**
     * Fingerprints exact array order and values while ignoring object field serialization order.
     *
     * <p>Array order and original numeric values remain part of the replay comparison.
     */
    static String fingerprint(JsonNode root, DingConnectResource resource)
            throws DingConnectReadException {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            try (JsonGenerator output =
                    JSON.getFactory()
                            .createGenerator(
                                    new DigestOutputStream(
                                            OutputStream.nullOutputStream(), digest))) {
                writeCanonical(output, root);
            }
            return DingConnectConfig.hex(digest.digest());
        } catch (IOException | NoSuchAlgorithmException | RuntimeException invalid) {
            throw resource.failure("could not fingerprint provider Items");
        }
    }

    static String tuple(String first, String second, DingConnectResource resource)
            throws DingConnectReadException {
        return record(JSON.createArrayNode().add(first).add(second), resource);
    }

    private static void writeCanonical(JsonGenerator output, JsonNode node) throws IOException {
        if (node.isArray()) {
            output.writeStartArray();
            for (JsonNode item : node) {
                writeCanonical(output, item);
            }
            output.writeEndArray();
        } else if (node.isObject()) {
            output.writeStartObject();
            Set<String> names = new TreeSet<>();
            for (Iterator<String> fields = node.fieldNames(); fields.hasNext(); ) {
                names.add(fields.next());
            }
            for (String name : names) {
                output.writeFieldName(name);
                writeCanonical(output, node.get(name));
            }
            output.writeEndObject();
        } else {
            output.writeTree(node);
        }
    }
}
