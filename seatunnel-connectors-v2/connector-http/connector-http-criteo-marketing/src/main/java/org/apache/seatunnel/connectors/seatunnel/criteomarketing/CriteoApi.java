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
package org.apache.seatunnel.connectors.seatunnel.criteomarketing;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.time.format.ResolverStyle;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.TimeUnit;

/**
 * Applies the Criteo OAuth grant and the two read-only Marketing Solutions requests.
 *
 * <p>Only validated native rows reach the reader. The report date is normalized separately from the
 * unprojected provider record.
 */
final class CriteoApi {
    private static final Logger LOG = LoggerFactory.getLogger(CriteoApi.class);
    private static final JsonNodeFactory JSON = JsonNodeFactory.instance;
    private static final DateTimeFormatter SLASH_DAY =
            DateTimeFormatter.ofPattern("uuuu/M/d", Locale.ROOT)
                    .withResolverStyle(ResolverStyle.STRICT);
    private static final List<String> DIMENSIONS =
            List.of("Day", "AdvertiserId", "CampaignId", "AdsetId");
    private static final String TOKEN_PATH = "/oauth2/token";

    private final CriteoConfig config;
    private final CriteoHttp http;
    private String token;
    private long renewAt;

    CriteoApi(CriteoConfig config, CriteoHttp http) {
        this.config = config;
        this.http = http;
    }

    /**
     * Reads one complete response without changing the checkpoint position.
     *
     * <p>Rate or TLS failures are distinct from a valid empty response.
     */
    Page read(CriteoResource resource, LocalDate from, LocalDate through, long deadline)
            throws InterruptedException {
        ObjectNode body =
                resource == CriteoResource.REPORT ? reportBody(from, through) : adsetBody();
        JsonNode root =
                authenticated(resource, body.toString().getBytes(StandardCharsets.UTF_8), deadline);
        rejectErrors(root, "errors", resource);
        rejectErrors(root, "Errors", resource);
        reportWarnings(root, resource);
        boolean report = resource == CriteoResource.REPORT;
        JsonNode records = root.path(report ? "Rows" : "data");
        if (!records.isArray()) {
            throw new CriteoException("expected array for " + resource.key);
        }
        if (report && records.size() >= config.rowLimit) {
            return Page.saturated();
        }
        if (records.size() > config.rowLimit) {
            throw new CriteoException("adsets exceeds max_rows_per_response; narrow the filters");
        }
        List<Row> rows = new ArrayList<>(records.size());
        for (JsonNode record : records) {
            http.remaining(deadline);
            if (!record.isObject()) {
                throw new CriteoException("invalid record for " + resource.key);
            }
            rows.add(report ? reportRow(record, from, through) : adsetRow(record));
        }
        return new Page(rows, CriteoConfig.hash(records.toString()));
    }

    private JsonNode authenticated(CriteoResource resource, byte[] body, long deadline)
            throws InterruptedException {
        if (token == null || renewAt - System.nanoTime() <= 0) {
            authorize(deadline);
        }
        try {
            return http.request(resource.path, token, body, deadline);
        } catch (CriteoException ex) {
            if (ex.status != 401) {
                throw ex;
            }
        }
        authorize(deadline);
        return http.request(resource.path, token, body, deadline);
    }

    /**
     * Exchanges an OAuth application credential and derives a conservative monotonic expiry.
     *
     * <p>The client credentials are form-encoded and sent only to the token endpoint.
     */
    private void authorize(long deadline) throws InterruptedException {
        long requestedAt = System.nanoTime();
        String form =
                "client_id="
                        + encode(config.clientId)
                        + "&client_secret="
                        + encode(config.clientSecret)
                        + "&grant_type=client_credentials";
        JsonNode reply =
                http.request(TOKEN_PATH, null, form.getBytes(StandardCharsets.UTF_8), deadline);
        JsonNode access = reply.path("access_token");
        JsonNode lifetime = reply.path("expires_in");
        if (!access.isTextual()
                || access.textValue().length() > 8192
                || !access.textValue().matches("[A-Za-z0-9._~+/\\-]+=*")
                || !"Bearer".equalsIgnoreCase(reply.path("token_type").asText())
                || !lifetime.isIntegralNumber()
                || !lifetime.canConvertToInt()
                || lifetime.intValue() < 1
                || lifetime.intValue() > 86400) {
            throw new CriteoException("invalid OAuth token response");
        }
        long duration = TimeUnit.SECONDS.toNanos(lifetime.intValue());
        // Refresh early without making a short-lived but valid credential unusable.
        renewAt = requestedAt + duration - Math.min(TimeUnit.SECONDS.toNanos(30), duration / 10);
        token = access.textValue();
    }

    private static String encode(String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8);
    }

    private ObjectNode reportBody(LocalDate from, LocalDate through) {
        ObjectNode body =
                JSON.objectNode()
                        .put("format", "json")
                        .put("timezone", "UTC")
                        .put("currency", config.currency)
                        .put("advertiserIds", String.join(",", config.advertiserIds))
                        .put("startDate", from + "T00:00:00Z")
                        .put("endDate", through + "T00:00:00Z");
        ArrayNode dimensions = body.putArray("dimensions");
        DIMENSIONS.forEach(dimensions::add);
        body.putArray("metrics").add("AdvertiserCost");
        addIds(body, "adSetIds", config.adsetIds);
        return body;
    }

    private ObjectNode adsetBody() {
        ObjectNode body = JSON.objectNode();
        ObjectNode filters = body.putObject("filters");
        addIds(filters, "advertiserIds", config.advertiserIds);
        addIds(filters, "adSetIds", config.adsetIds);
        return body;
    }

    private static void addIds(ObjectNode node, String key, List<String> identifiers) {
        if (!identifiers.isEmpty()) {
            ArrayNode values = node.putArray(key);
            identifiers.forEach(values::add);
        }
    }

    private Row adsetRow(JsonNode record) {
        JsonNode id = record.path("id");
        if (!id.isTextual() || !CriteoConfig.validId(id.textValue())) {
            throw new CriteoException("invalid adset id");
        }
        String advertiser = record.path("attributes").path("advertiserId").asText(null);
        requireInScope(advertiser, id.textValue());
        return new Row(id.textValue(), null, record);
    }

    private Row reportRow(JsonNode record, LocalDate from, LocalDate through) {
        LocalDate day = reportDay(record.path("Day"));
        if (day.isBefore(from) || day.isAfter(through)) {
            throw new CriteoException("report day falls outside the requested window");
        }
        String advertiser = identifier(record.path("AdvertiserId"), false);
        String campaign = identifier(record.path("CampaignId"), true);
        String adset = identifier(record.path("AdsetId"), true);
        requireInScope(advertiser, adset);
        JsonNode cost = record.get("AdvertiserCost");
        if (cost != null && !(cost.isNull() || cost.isTextual() || cost.isNumber())) {
            throw new CriteoException("invalid report AdvertiserCost");
        }
        ArrayNode key =
                JSON.arrayNode().add(advertiser).add(campaign).add(adset).add(day.toString());
        return new Row(key.toString(), day.toString(), record);
    }

    private void requireInScope(String advertiser, String adset) {
        if (!config.advertiserIds.isEmpty()
                && (advertiser == null || !config.advertiserIds.contains(advertiser))) {
            throw new CriteoException("report or adset advertiser differs from advertiser_ids");
        }
        if (!config.adsetIds.isEmpty() && (adset == null || !config.adsetIds.contains(adset))) {
            throw new CriteoException("report or adset differs from adset_ids");
        }
    }

    private static String identifier(JsonNode field, boolean unknownAllowed) {
        if (unknownAllowed && field.isNull()) {
            return null;
        }
        if (field.isTextual() || field.isIntegralNumber()) {
            String value = field.asText();
            if (CriteoConfig.validId(value)
                    || unknownAllowed && ("-1".equals(value) || value.isEmpty())) {
                return value;
            }
        }
        throw new CriteoException("invalid report dimension identity");
    }

    private static LocalDate reportDay(JsonNode field) {
        if (field.isTextual()) {
            String raw = field.textValue();
            try {
                if (raw.matches("[0-9]{4}-[0-9]{2}-[0-9]{2}")) {
                    return LocalDate.parse(raw);
                }
                if (raw.matches("[0-9]{4}/[0-9]{1,2}/[0-9]{1,2}")) {
                    return LocalDate.parse(raw, SLASH_DAY);
                }
            } catch (DateTimeParseException ex) {
                throw new CriteoException("invalid report Day");
            }
        }
        throw new CriteoException("invalid report Day");
    }

    private static void rejectErrors(JsonNode root, String key, CriteoResource resource) {
        JsonNode errors = root.get(key);
        if (errors != null && !errors.isNull() && (!errors.isArray() || !errors.isEmpty())) {
            throw new CriteoException("provider reported errors for " + resource.key);
        }
    }

    private static void reportWarnings(JsonNode root, CriteoResource resource) {
        JsonNode warnings = root.path("warnings");
        if (warnings.isArray() && !warnings.isEmpty()) {
            LOG.warn("Criteo Marketing returned {} warnings for {}", warnings.size(), resource.key);
        }
    }

    /**
     * Contains a single validated provider result or a signal to shrink an overflowing report.
     *
     * <p>The rows and digest describe the same complete response sequence.
     */
    static final class Page {
        final List<Row> rows;
        final String digest;

        Page(List<Row> rows, String digest) {
            this.rows = rows;
            this.digest = digest;
        }

        static Page saturated() {
            return new Page(List.of(), null);
        }
    }

    /**
     * Couples native record data with its normalized source keys.
     *
     * <p>The provider fields remain available in the original record object.
     */
    static final class Row {
        final String id;
        final String reportDate;
        final JsonNode record;

        Row(String id, String reportDate, JsonNode record) {
            this.id = id;
            this.reportDate = reportDate;
            this.record = record;
        }
    }
}
