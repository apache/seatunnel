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

package org.apache.seatunnel.connectors.seatunnel.google.searchconsole;

import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonParser;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

final class GoogleSearchConsoleReport {
    private static final ObjectMapper MAPPER =
            new ObjectMapper()
                    .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
                    .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    private static final List<String> AGGREGATION_TYPES =
            new ArrayList<>(java.util.Arrays.asList("auto", "byPage", "byProperty"));

    private final GoogleSearchConsoleConfig config;
    private List<String> previousKeys;
    private Double lastClicks;

    GoogleSearchConsoleReport(GoogleSearchConsoleConfig config) {
        this.config = config;
    }

    byte[] request(GoogleSearchConsoleConfig.Window window, long startRow) throws IOException {
        ObjectNode request = MAPPER.createObjectNode();
        request.put("startDate", window.start);
        request.put("endDate", window.end);
        if (!config.getDimensions().isEmpty()) {
            ArrayNode dimensions = request.putArray("dimensions");
            config.getDimensions().forEach(dimensions::add);
        }
        request.put("type", config.getSearchType());
        request.put("dataState", config.getDataState());
        request.put("rowLimit", config.getRowLimit());
        request.put("startRow", startRow);
        return MAPPER.writeValueAsBytes(request);
    }

    Page parse(byte[] bytes, long startRow) throws IOException {
        JsonNode response;
        try {
            response = MAPPER.readTree(bytes);
        } catch (IOException | RuntimeException e) {
            throw failure("invalid JSON response");
        }
        if (response == null || !response.isObject() || response.has("error")) {
            throw failure("invalid report response");
        }
        JsonNode aggregation = response.get("responseAggregationType");
        if (aggregation != null
                && (!aggregation.isTextual()
                        || !AGGREGATION_TYPES.contains(aggregation.textValue()))) {
            throw failure("invalid responseAggregationType");
        }
        JsonNode rows = response.path("rows");
        if (rows.isMissingNode()) {
            rows = MAPPER.createArrayNode();
        }
        if (!rows.isArray()) {
            throw failure("rows must be an array");
        }
        if (rows.size() > config.getRowLimit()) {
            throw failure("page returned more rows than row_limit");
        }
        if (config.getDimensions().isEmpty() && rows.size() > 1) {
            throw failure("a report without dimensions must contain at most one row");
        }
        int dateAt = config.getDimensions().indexOf("date");
        List<SeaTunnelRow> result = new ArrayList<>(rows.size());
        for (JsonNode node : rows) {
            JsonNode keys = node.path("keys");
            if (!keys.isArray() || keys.size() != config.getDimensions().size()) {
                throw failure("row width does not match configured dimensions");
            }
            if (node.path("clicks").isMissingNode()
                    || node.path("impressions").isMissingNode()
                    || node.path("ctr").isMissingNode()
                    || node.path("position").isMissingNode()) {
                throw failure("row is missing required metrics");
            }
            List<String> key = new ArrayList<>(keys.size());
            Object[] fields = new Object[config.getDimensions().size() + 4];
            int field = 0;
            for (JsonNode raw : keys) {
                if (!raw.isTextual()) {
                    throw failure("dimension value must be text");
                }
                String value = raw.textValue();
                key.add(value);
                fields[field++] = value;
            }
            double clicks = metric(node, "clicks");
            double impressions = metric(node, "impressions");
            double ctr = metric(node, "ctr");
            double position = metric(node, "position");
            requireNumber(clicks, impressions, ctr, position);
            fields[field++] = clicks;
            fields[field++] = impressions;
            fields[field++] = ctr;
            fields[field++] = position;
            assertOrder(key, clicks, dateAt);
            SeaTunnelRow output = new SeaTunnelRow(fields);
            output.setTableId(config.getTable().getTableId().toTablePath().toString());
            result.add(output);
        }
        // A short or empty page terminates this window: the API returns a successful
        // empty response once startRow is beyond the available rows.
        boolean finished = result.size() < config.getRowLimit();
        return new Page(result, finished);
    }

    private void assertOrder(List<String> key, double clicks, int dateAt) throws IOException {
        if (dateAt >= 0) {
            // Grouped by date: the API sorts by date ascending; ties are arbitrary.
            if (previousKeys != null && key.get(dateAt).compareTo(previousKeys.get(dateAt)) < 0) {
                throw failure("date order regressed across pages; the report may have changed");
            }
        } else {
            // Not grouped by date: the API sorts by clicks descending; ties are arbitrary.
            if (lastClicks != null && clicks > lastClicks) {
                throw failure("clicks order regressed across pages; the report may have changed");
            }
            lastClicks = clicks;
        }
        previousKeys = key;
    }

    private static double metric(JsonNode row, String name) throws IOException {
        JsonNode value = row.get(name);
        if (value == null || !value.isNumber()) {
            throw failure(name + " must be a number");
        }
        return value.doubleValue();
    }

    private static void requireNumber(
            double clicks, double impressions, double ctr, double position) throws IOException {
        if (!Double.isFinite(clicks)
                || !Double.isFinite(impressions)
                || !Double.isFinite(ctr)
                || !Double.isFinite(position)
                || clicks < 0
                || impressions < 0
                || position < 0) {
            throw failure("metric value is invalid or negative");
        }
        if (ctr < 0 || ctr > 1) {
            throw failure("ctr must be between 0 and 1");
        }
    }

    static IOException failure(String message) {
        // Never attach an HTTP/JSON/auth exception: it may contain credentials or report data.
        return new IOException("GoogleSearchConsole: " + message);
    }

    static final class Page {
        final List<SeaTunnelRow> rows;
        final boolean finished;

        Page(List<SeaTunnelRow> rows, boolean finished) {
            this.rows = rows;
            this.finished = finished;
        }
    }
}
