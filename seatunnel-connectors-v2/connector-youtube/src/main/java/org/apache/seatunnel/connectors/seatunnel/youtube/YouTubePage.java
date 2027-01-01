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

package org.apache.seatunnel.connectors.seatunnel.youtube;

import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonParser;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;

import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

/**
 * One parsed list page: the emitted rows and the server-issued nextPageToken when another page
 * follows. An absent or empty token ends the listing.
 */
final class YouTubePage {
    private static final ObjectMapper MAPPER =
            new ObjectMapper()
                    .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
                    .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

    final List<SeaTunnelRow> rows;
    /** The nextPageToken the server issued for this page, or null when this page is the last. */
    final String nextPageToken;

    private YouTubePage(List<SeaTunnelRow> rows, String nextPageToken) {
        this.rows = rows;
        this.nextPageToken = nextPageToken;
    }

    static YouTubePage parse(byte[] body, YouTubeResource resource, SeaTunnelRowType rowType)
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
        JsonNode items = root.get("items");
        if (items == null || items.isNull()) {
            // The API documents items as an array and answers an empty listing with "items":[]; a
            // success envelope without it is a malformed response, not a legitimate empty export.
            throw failure(
                    "the "
                            + resource.getName()
                            + " response omitted items; a valid empty listing is \"items\":[]");
        }
        if (!items.isArray()) {
            throw failure("the " + resource.getName() + " response items must be an array");
        }
        List<SeaTunnelRow> rows = new ArrayList<>(items.size());
        int width = rowType.getTotalFields();
        for (JsonNode record : items) {
            if (!record.isObject()) {
                throw failure("every " + resource.getName() + " record must be an object");
            }
            SeaTunnelRow row = new SeaTunnelRow(resource.extract(record, width));
            row.setTableId(tableId(resource));
            rows.add(row);
        }
        return new YouTubePage(rows, validatedNextToken(root.get("nextPageToken"), resource));
    }

    /**
     * nextPageToken is transport data: it is accepted only when the server actually issued it, as a
     * non-empty string. The reader never constructs a token, and a repeated token fails the read
     * instead of looping.
     */
    private static String validatedNextToken(JsonNode raw, YouTubeResource resource)
            throws IOException {
        if (raw == null || raw.isNull()) {
            return null;
        }
        if (!raw.isTextual()) {
            throw failure("nextPageToken must be a string when present");
        }
        String value = raw.textValue();
        if (value.isEmpty()) {
            throw failure(
                    "nextPageToken must not be empty; the API omits the field on the last page");
        }
        return value;
    }

    /**
     * The API reports failures as {"error":{"code":...,"status":...,"message":...}}. Only the
     * numeric code and the short machine-readable status are surfaced, and the status is bounded
     * before it is copied into a job diagnostic: capped at 32 characters and reduced to an
     * allowlisted identifier alphabet, with anything outside it replaced by a stable marker. The
     * server-controlled message may copy request material or credentials, so remote body text never
     * reaches job diagnostics. Unknown body shapes degrade to a stable marker instead of losing the
     * failure.
     */
    static String errorSummary(byte[] body) {
        try {
            JsonNode root = MAPPER.readTree(body);
            if (root != null && root.isObject()) {
                JsonNode error = root.path("error");
                JsonNode code = error.path("code");
                JsonNode status = error.path("status");
                String codeText = code.isNumber() ? Integer.toString(code.asInt()) : null;
                String statusText = status.isTextual() ? boundedIdentifier(status) : null;
                if (codeText != null && statusText != null) {
                    return "provider error code " + codeText + " (" + statusText + ")";
                }
                if (codeText != null) {
                    return "provider error code " + codeText;
                }
                if (statusText != null) {
                    return "provider error " + statusText;
                }
            }
        } catch (IOException | RuntimeException ignored) {
            // Fall through to the default marker.
        }
        return "no provider error code in the response body";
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

    static String tableId(YouTubeResource resource) {
        return "youtube." + resource.getName();
    }

    static IOException failure(String message) {
        return new IOException("YouTube " + message);
    }
}
