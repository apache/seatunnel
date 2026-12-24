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

package org.apache.seatunnel.connectors.seatunnel.slack.source;

import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonParser;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;

import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import java.util.ArrayList;
import java.util.List;

final class SlackPage {
    private static final ObjectMapper MAPPER =
            new ObjectMapper()
                    .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                    .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
                    .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION);

    final List<SeaTunnelRow> rows;
    final String nextCursor;

    SlackPage(byte[] body, SlackSourceConfig.Resource resource, boolean includeRawJson) {
        JsonNode root;
        try {
            root = MAPPER.readTree(body);
        } catch (Exception e) {
            throw SlackSourceClient.failure("Invalid JSON response from Slack API (body withheld)");
        }
        if (root == null || !root.isObject()) {
            throw SlackSourceClient.failure("Expected a JSON object from Slack API");
        }
        JsonNode okNode = root.get("ok");
        if (okNode == null || !okNode.isBoolean()) {
            throw SlackSourceClient.failure("Slack API response missing boolean 'ok' field");
        }
        if (!okNode.asBoolean()) {
            String error = text(root, "error");
            String errorCode = error != null ? error : "unknown_error";
            if ("missing_scope".equals(errorCode)) {
                String needed = text(root, "needed");
                String provided = text(root, "provided");
                throw SlackSourceClient.failure(
                        "Slack API error 'missing_scope'"
                                + (needed != null ? " (needed=" + needed + ")" : "")
                                + (provided != null ? " (provided=" + provided + ")" : ""));
            }
            throw SlackSourceClient.failure("Slack API error: " + errorCode);
        }

        String rawCursor = text(root.path("response_metadata"), "next_cursor");
        if (rawCursor != null && rawCursor.trim().length() > 4096) {
            throw SlackSourceClient.failure("Slack API returned oversized pagination cursor");
        }
        this.nextCursor =
                (rawCursor != null && !rawCursor.trim().isEmpty()) ? rawCursor.trim() : null;

        String arrayField =
                resource == SlackSourceConfig.Resource.CONVERSATIONS ? "channels" : "members";
        JsonNode items = root.get(arrayField);
        if (items == null || !items.isArray()) {
            throw SlackSourceClient.failure(
                    "Slack API response missing array '" + arrayField + "'");
        }

        List<SeaTunnelRow> parsed = new ArrayList<>(items.size());
        for (JsonNode item : items) {
            if (!item.isObject()) {
                throw SlackSourceClient.failure(
                        "Expected JSON object in Slack '" + arrayField + "' array");
            }
            parsed.add(
                    resource == SlackSourceConfig.Resource.CONVERSATIONS
                            ? parseConversation(item, includeRawJson)
                            : parseUser(item, includeRawJson));
        }
        this.rows = parsed;
    }

    private static SeaTunnelRow parseConversation(JsonNode item, boolean includeRawJson) {
        String id = text(item, "id");
        if (id == null || id.isEmpty()) {
            throw SlackSourceClient.failure("Slack channel object missing non-empty 'id'");
        }
        Object[] fields = new Object[includeRawJson ? 15 : 14];
        fields[0] = id;
        fields[1] = text(item, "name");
        fields[2] = bool(item, "is_channel");
        fields[3] = bool(item, "is_group");
        fields[4] = bool(item, "is_im");
        fields[5] = bool(item, "is_mpim");
        fields[6] = bool(item, "is_private");
        fields[7] = bool(item, "is_archived");
        fields[8] = longVal(item, "created");
        fields[9] = longVal(item, "updated");
        fields[10] = text(item, "creator");
        fields[11] = intVal(item, "num_members");
        fields[12] = text(item.path("topic"), "value");
        fields[13] = text(item.path("purpose"), "value");
        if (includeRawJson) {
            fields[14] = rawJson(item);
        }
        return new SeaTunnelRow(fields);
    }

    private static SeaTunnelRow parseUser(JsonNode item, boolean includeRawJson) {
        String id = text(item, "id");
        if (id == null || id.isEmpty()) {
            throw SlackSourceClient.failure("Slack user object missing non-empty 'id'");
        }
        JsonNode profile = item.path("profile");
        Object[] fields = new Object[includeRawJson ? 13 : 12];
        fields[0] = id;
        fields[1] = text(item, "team_id");
        fields[2] = text(item, "name");
        fields[3] = text(item, "real_name");
        fields[4] = text(profile, "display_name");
        fields[5] = text(profile, "email");
        fields[6] = bool(item, "is_admin");
        fields[7] = bool(item, "is_owner");
        fields[8] = bool(item, "is_bot");
        fields[9] = bool(item, "deleted");
        fields[10] = text(item, "tz");
        fields[11] = longVal(item, "updated");
        if (includeRawJson) {
            fields[12] = rawJson(item);
        }
        return new SeaTunnelRow(fields);
    }

    private static String text(JsonNode node, String field) {
        if (node == null || node.isMissingNode() || node.isNull()) {
            return null;
        }
        JsonNode child = node.get(field);
        if (child == null || child.isNull()) {
            return null;
        }
        return child.isTextual() ? child.asText() : child.toString();
    }

    private static Boolean bool(JsonNode node, String field) {
        if (node == null || node.isMissingNode() || node.isNull()) {
            return null;
        }
        JsonNode child = node.get(field);
        if (child == null || child.isNull() || !child.isBoolean()) {
            return null;
        }
        return child.asBoolean();
    }

    private static Long longVal(JsonNode node, String field) {
        if (node == null || node.isMissingNode() || node.isNull()) {
            return null;
        }
        JsonNode child = node.get(field);
        if (child == null || child.isNull() || !child.isNumber()) {
            return null;
        }
        return child.asLong();
    }

    private static Integer intVal(JsonNode node, String field) {
        if (node == null || node.isMissingNode() || node.isNull()) {
            return null;
        }
        JsonNode child = node.get(field);
        if (child == null || child.isNull() || !child.isNumber()) {
            return null;
        }
        return child.asInt();
    }

    private static String rawJson(JsonNode item) {
        try {
            return MAPPER.writeValueAsString(item);
        } catch (Exception e) {
            throw SlackSourceClient.failure("Failed to serialize Slack record JSON");
        }
    }
}
