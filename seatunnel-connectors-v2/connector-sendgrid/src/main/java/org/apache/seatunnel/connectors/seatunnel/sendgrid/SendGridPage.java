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

package org.apache.seatunnel.connectors.seatunnel.sendgrid;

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
 * One parsed list page. The suppression endpoints answer with a top-level JSON array (no cursor, no
 * page metadata); a page shorter than page_size is the documented way the list ends.
 */
final class SendGridPage {
    private static final ObjectMapper MAPPER =
            new ObjectMapper()
                    .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
                    .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

    final List<SeaTunnelRow> rows;

    private SendGridPage(List<SeaTunnelRow> rows) {
        this.rows = rows;
    }

    static SendGridPage parse(byte[] body, SendGridResource resource, SeaTunnelRowType rowType)
            throws IOException {
        JsonNode root;
        try {
            root = MAPPER.readTree(body);
        } catch (IOException | RuntimeException e) {
            throw failure("invalid JSON in the " + resource.getName() + " response");
        }
        if (root == null || !root.isArray()) {
            throw failure("the " + resource.getName() + " response must be a top-level JSON array");
        }
        List<SeaTunnelRow> rows = new ArrayList<>(root.size());
        int width = rowType.getTotalFields();
        for (JsonNode record : root) {
            if (!record.isObject()) {
                throw failure("every " + resource.getName() + " record must be an object");
            }
            SeaTunnelRow row = new SeaTunnelRow(resource.extract(record, width));
            row.setTableId(tableId(resource));
            rows.add(row);
        }
        return new SendGridPage(rows);
    }

    /**
     * The API reports failures as {"errors":[{"message":...,"field":...}]}. Only the error count
     * and, when present, the first field name are surfaced, and that field is bounded before it is
     * copied into a job diagnostic: capped at 32 characters and reduced to an allowlisted
     * identifier alphabet, with anything outside it replaced by a stable marker. The
     * server-controlled messages may copy request material or personal data, so remote body text
     * never reaches job diagnostics. Unknown body shapes degrade to a stable marker instead of
     * losing the failure.
     */
    static String errorSummary(byte[] body) {
        try {
            JsonNode root = MAPPER.readTree(body);
            if (root != null && root.isObject() && root.path("errors").isArray()) {
                int reported = 0;
                String firstField = null;
                for (JsonNode error : root.get("errors")) {
                    if (firstField == null && error.path("field").isTextual()) {
                        firstField = boundedIdentifier(error.path("field"));
                    }
                    reported++;
                }
                if (reported > 0) {
                    return firstField != null
                            ? "provider reported "
                                    + reported
                                    + " error(s), first on field "
                                    + firstField
                            : "provider reported " + reported + " error(s)";
                }
            }
        } catch (IOException | RuntimeException ignored) {
            // Fall through to the default marker.
        }
        return "no provider error count in the response body";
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

    static String tableId(SendGridResource resource) {
        return "sendgrid." + resource.getName();
    }

    static IOException failure(String message) {
        return new IOException("SendGrid " + message);
    }
}
