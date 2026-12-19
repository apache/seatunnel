/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.seatunnel.connectors.seatunnel.openai;

import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonParser;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;

import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;

import java.io.IOException;

/** One parsed list page: the emitted rows, and the validated continuation state. */
final class OpenAIPage {
    private static final ObjectMapper MAPPER =
            new ObjectMapper()
                    .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
                    .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

    final java.util.List<SeaTunnelRow> rows;
    /** next-page cursor (the page's last_id) when has_more, else null. */
    final String after;

    private OpenAIPage(java.util.List<SeaTunnelRow> rows, String after) {
        this.rows = rows;
        this.after = after;
    }

    /**
     * Parses the shared list envelope {data, first_id, last_id, has_more}. A success response
     * without data, or with has_more but no last_id, is malformed and fails before any row is
     * emitted; the API answers an empty listing with "data":[]. A record whose columns cannot be
     * mapped (e.g. a non-numeric value in a numeric column) fails the page the same way, with the
     * resource and column named, instead of escaping as a raw runtime exception.
     */
    static OpenAIPage parse(byte[] body, OpenAIResource resource, SeaTunnelRowType rowType)
            throws IOException {
        JsonNode root;
        try {
            root = MAPPER.readTree(body);
        } catch (IOException | RuntimeException e) {
            throw failure("invalid JSON in the " + resource.getName() + " response");
        }
        if (root == null || !root.isObject()) {
            throw failure("the " + resource.getName() + " response must be a JSON object");
        }
        JsonNode data = root.get("data");
        if (data == null || data.isNull()) {
            throw failure(
                    "the "
                            + resource.getName()
                            + " response omitted data; a valid empty listing is \"data\":[]");
        }
        if (!data.isArray()) {
            throw failure("the " + resource.getName() + " response data must be an array");
        }
        JsonNode hasMore = root.get("has_more");
        if (hasMore == null || !hasMore.isBoolean()) {
            throw failure("the " + resource.getName() + " response has_more must be a boolean");
        }
        JsonNode lastId = root.get("last_id");
        String after = null;
        if (hasMore.booleanValue()) {
            if (lastId == null || !lastId.isTextual() || lastId.textValue().isEmpty()) {
                throw failure(
                        "the "
                                + resource.getName()
                                + " response has_more=true without a usable last_id cursor");
            }
            after = lastId.textValue();
        }
        java.util.List<SeaTunnelRow> rows = new java.util.ArrayList<>(data.size());
        int width = rowType.getTotalFields();
        for (JsonNode record : data) {
            if (!record.isObject()) {
                throw failure(
                        "every "
                                + resource.getName()
                                + " record must be an object, got: "
                                + record.getNodeType());
            }
            try {
                rows.add(OpenAIResource.rowOf(resource, resource.extract(record, width)));
            } catch (RuntimeException e) {
                throw failure(
                        "the "
                                + resource.getName()
                                + " response contains a record with "
                                + e.getMessage());
            }
        }
        return new OpenAIPage(rows, after);
    }

    /**
     * The API reports failures as {"error":{"message":...,"type":...,"code":...}}. Only the
     * machine-readable type and code are surfaced, and each value is bounded before it is copied
     * into a job diagnostic: capped at 32 characters and reduced to an allowlisted identifier
     * alphabet, with anything outside it replaced by a stable marker. Provider-controlled free text
     * - even when the field is nominally a code or type - therefore never reaches job diagnostics
     * in unbounded or arbitrary form.
     */
    static String errorSummary(byte[] body) {
        try {
            JsonNode root = MAPPER.readTree(body);
            if (root != null && root.isObject()) {
                JsonNode error = root.path("error");
                String type = boundedIdentifier(error.path("type"));
                String code = boundedIdentifier(error.path("code"));
                if (type != null && code != null) {
                    return "provider error type " + type + " (code " + code + ")";
                }
                if (type != null) {
                    return "provider error type " + type;
                }
                if (code != null) {
                    return "provider error code " + code;
                }
            }
        } catch (IOException | RuntimeException ignored) {
            // Fall through to the default marker.
        }
        return "no provider error type in the response body";
    }

    /**
     * Reduces one provider-controlled field to a bounded identifier: null for absent, at most 32
     * characters, only [A-Za-z0-9_.-]; anything longer, empty or containing other characters
     * (newlines, control bytes, non-identifier text) is dropped to a stable placeholder.
     */
    static String boundedIdentifier(JsonNode node) {
        if (!node.isTextual() || node.textValue().isEmpty()) {
            return null;
        }
        String value = node.textValue();
        if (value.length() > 32) {
            return "unexpected-field";
        }
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            if (!(c >= 'a' && c <= 'z')
                    && !(c >= 'A' && c <= 'Z')
                    && !(c >= '0' && c <= '9')
                    && c != '_'
                    && c != '.'
                    && c != '-') {
                return "unexpected-field";
            }
        }
        return value;
    }

    static IOException failure(String message) {
        return new IOException("OpenAI " + message);
    }
}
