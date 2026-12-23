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

    SlackPage(byte[] body, SlackSourceConfig.Resource resource) {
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
        this.nextCursor = (rawCursor != null && !rawCursor.trim().isEmpty()) ? rawCursor.trim() : null;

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
                            ? parseConversation(item)
                            : parseUser(item));
        }
        this.rows = parsed;
    }

    private static SeaTunnelRow parseConversation(JsonNode item) {
        String id = text(item, "id");
        if (id == null || id.isEmpty()) {
            throw SlackSourceClient.failure("Slack channel object missing non-empty 'id'");
        }
        return new SeaTunnelRow(
                new Object[] {
                    id,
                    text(item, "name"),
                    bool(item, "is_channel"),
                    bool(item, "is_group"),
                    bool(item, "is_im"),
                    bool(item, "is_mpim"),
                    bool(item, "is_private"),
                    bool(item, "is_archived"),
                    longVal(item, "created"),
                    longVal(item, "updated"),
                    text(item, "creator"),
                    intVal(item, "num_members"),
                    text(item.path("topic"), "value"),
                    text(item.path("purpose"), "value"),
                    rawJson(item)
                });
    }

    private static SeaTunnelRow parseUser(JsonNode item) {
        String id = text(item, "id");
        if (id == null || id.isEmpty()) {
            throw SlackSourceClient.failure("Slack user object missing non-empty 'id'");
        }
        JsonNode profile = item.path("profile");
        return new SeaTunnelRow(
                new Object[] {
                    id,
                    text(item, "team_id"),
                    text(item, "name"),
                    text(item, "real_name"),
                    text(profile, "display_name"),
                    text(profile, "email"),
                    bool(item, "is_admin"),
                    bool(item, "is_owner"),
                    bool(item, "is_bot"),
                    bool(item, "deleted"),
                    text(item, "tz"),
                    longVal(item, "updated"),
                    rawJson(item)
                });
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
