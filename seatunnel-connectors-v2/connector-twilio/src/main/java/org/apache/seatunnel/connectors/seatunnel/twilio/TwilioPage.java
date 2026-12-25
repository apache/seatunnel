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

package org.apache.seatunnel.connectors.seatunnel.twilio;

import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonParser;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;

import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;

import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.util.ArrayList;
import java.util.List;

/** One parsed list page: the emitted rows, and the validated nextPageUri when one follows. */
final class TwilioPage {
    private static final ObjectMapper MAPPER =
            new ObjectMapper()
                    .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
                    .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

    final List<SeaTunnelRow> rows;
    /** The validated relative next_page_uri, or null when this page is the last one. */
    final String nextPageUri;

    private TwilioPage(List<SeaTunnelRow> rows, String nextPageUri) {
        this.rows = rows;
        this.nextPageUri = nextPageUri;
    }

    static TwilioPage parse(
            byte[] body, TwilioResource resource, SeaTunnelRowType rowType, String accountSid)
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
        JsonNode items = root.get(resource.getName());
        if (items == null || items.isNull()) {
            // The API documents the list field as always present and answers an empty listing with
            // an empty array; a success envelope without it is malformed, not an empty export.
            throw failure(
                    "the "
                            + resource.getName()
                            + " response omitted its list field; a valid empty listing is \""
                            + resource.getName()
                            + "\":[]");
        }
        if (!items.isArray()) {
            throw failure("the " + resource.getName() + " response field must be an array");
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
        return new TwilioPage(
                rows, validatedNextUri(root.get("next_page_uri"), resource, accountSid));
    }

    /**
     * The next_page_uri is server-supplied transport data, so it is validated before any request is
     * built from it: it must be a relative URI (no scheme, host or userinfo) whose path is the list
     * path of the same account and the same resource. A null or missing field ends the read.
     */
    private static String validatedNextUri(JsonNode raw, TwilioResource resource, String accountSid)
            throws IOException {
        if (raw == null || raw.isNull()) {
            return null;
        }
        if (!raw.isTextual()) {
            throw failure("next_page_uri must be a string when present");
        }
        String value = raw.textValue();
        URI uri;
        try {
            uri = new URI(value);
        } catch (URISyntaxException e) {
            throw failure("next_page_uri is not a valid URI (cursor rejected before any request)");
        }
        if (uri.isAbsolute()
                || uri.getAuthority() != null
                || uri.getSchemeSpecificPart().startsWith("//")) {
            throw failure("next_page_uri must be relative (absolute URL cursors are rejected)");
        }
        if (uri.getFragment() != null) {
            throw failure("next_page_uri must not contain a fragment");
        }
        String path = uri.getPath();
        String expected = resource.getExpectedPathPrefix(accountSid);
        if (!expected.equals(path)) {
            throw failure(
                    "next_page_uri must address the same account and "
                            + resource.getName()
                            + " list (cursor rejected before any request)");
        }
        return value;
    }

    static String tableId(TwilioResource resource) {
        return "twilio." + resource.getName();
    }

    static IOException failure(String message) {
        return new IOException("Twilio " + message);
    }
}
