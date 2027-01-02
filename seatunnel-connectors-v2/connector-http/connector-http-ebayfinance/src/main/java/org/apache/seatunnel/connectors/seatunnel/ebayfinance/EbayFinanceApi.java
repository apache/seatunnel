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
package org.apache.seatunnel.connectors.seatunnel.ebayfinance;

import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonGenerator;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;

import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import java.io.IOException;
import java.io.OutputStream;
import java.net.URI;
import java.net.URLDecoder;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.security.DigestOutputStream;
import java.security.MessageDigest;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * Reads and validates an entire native seller-finance page before publication.
 *
 * <p>Closed millisecond provider filters represent disjoint half-open source slices.
 */
final class EbayFinanceApi {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final DateTimeFormatter MILLIS =
            new DateTimeFormatterBuilder().appendInstant(3).toFormatter(Locale.ROOT);
    private final EbayFinanceConfig config;
    private final EbayFinanceHttp http;

    EbayFinanceApi(EbayFinanceConfig config, EbayFinanceHttp http) {
        this.config = config;
        this.http = http;
    }

    static String filter(EbayFinanceResource resource, Instant start, Instant end) {
        return resource.date
                + ":["
                + MILLIS.format(start)
                + ".."
                + MILLIS.format(end.minusMillis(1))
                + "]";
    }

    static String target(EbayFinanceResource resource, String filter, int limit, int offset) {
        return resource.path
                + "?filter="
                + URLEncoder.encode(filter, StandardCharsets.UTF_8)
                + "&limit="
                + limit
                + "&offset="
                + offset;
    }

    /**
     * Loads raw results, scope-checked pagination and a canonical complete-page digest.
     *
     * <p>Transaction identifiers can be absent; native JSON and transaction type remain available.
     */
    Page read(EbayFinanceSplit split, long deadline) throws InterruptedException {
        EbayFinanceResource resource = config.resources.get(split.resourceIndex);
        if (split.pageCount >= config.maxPages)
            throw resource.failure("exceeded max_pages_per_resource");
        int limit = Math.min(config.pageSize, resource.maxPage);
        Instant upper = split.sliceEnd(config);
        String filter = filter(resource, split.sliceStart, upper);
        JsonNode response =
                http.request(resource, target(resource, filter, limit, split.offset), deadline);
        if (response == EbayFinanceHttp.NO_CONTENT)
            return new Page(List.of(), -1, digest(JSON.createObjectNode(), deadline));
        if (!response.isObject() || response.hasNonNull("errors") || response.hasNonNull("error"))
            throw resource.failure("invalid finance response or provider error");
        JsonNode records = response.path(resource.key);
        boolean explicitEmpty =
                records.isMissingNode()
                        && response.path("total").isIntegralNumber()
                        && response.path("total").canConvertToInt()
                        && response.path("total").intValue() == 0;
        if ((!records.isArray() && !explicitEmpty) || records.size() > limit) {
            throw resource.failure("invalid native result array or page size");
        }
        checkedNumber(response, "offset", split.offset, resource);
        checkedNumber(response, "limit", limit, resource);
        JsonNode total = response.path("total");
        if (!total.isMissingNode()
                && (!total.isIntegralNumber() || !total.canConvertToInt() || total.intValue() < 0))
            throw resource.failure("invalid total");
        int next = next(resource, response.path("next"), filter, limit, split.offset);
        List<SeaTunnelRow> rows = new ArrayList<>(records.size());
        for (JsonNode record : records) {
            http.remaining(deadline);
            if (!record.isObject()) throw resource.failure("non-object record");
            String id =
                    text(
                            record,
                            resource == EbayFinanceResource.PAYOUTS ? "payoutId" : "transactionId",
                            resource == EbayFinanceResource.PAYOUTS,
                            resource);
            String type =
                    resource == EbayFinanceResource.TRANSACTIONS
                            ? text(record, "transactionType", false, resource)
                            : null;
            JsonNode date = record.path(resource.date);
            Instant created;
            try {
                if (!date.isTextual() || date.textValue().length() > 64)
                    throw resource.failure("invalid " + resource.date);
                created = OffsetDateTime.parse(date.textValue()).toInstant();
            } catch (DateTimeParseException invalid) {
                throw resource.failure("invalid " + resource.date);
            }
            if (!created.isBefore(split.sliceStart) && created.isBefore(upper)) {
                SeaTunnelRow row =
                        new SeaTunnelRow(
                                new Object[] {
                                    resource.key, id, type, created.toString(), record.toString()
                                });
                row.setTableId(TablePath.DEFAULT.getFullName());
                rows.add(row);
            }
        }
        return new Page(List.copyOf(rows), next, digest(response, deadline));
    }

    private static void checkedNumber(
            JsonNode response, String field, int expected, EbayFinanceResource resource) {
        JsonNode value = response.path(field);
        if (!value.isMissingNode()
                && (!value.isIntegralNumber()
                        || !value.canConvertToInt()
                        || value.intValue() != expected))
            throw resource.failure("response changes " + field);
    }

    private static String text(
            JsonNode record, String field, boolean required, EbayFinanceResource resource) {
        JsonNode value = record.path(field);
        if (!required && (value.isNull() || value.isMissingNode())) return null;
        if (!value.isTextual() || value.textValue().isBlank() || value.textValue().length() > 2048)
            throw resource.failure("invalid " + field);
        return value.textValue();
    }

    private int next(
            EbayFinanceResource resource, JsonNode value, String filter, int limit, int offset) {
        if (value.isMissingNode() || value.isNull()) return -1;
        if (!value.isTextual() || value.textValue().isBlank() || value.textValue().length() > 8192)
            throw resource.failure("invalid next URI");
        try {
            URI base = URI.create("https://" + config.host + resource.path);
            String raw = value.textValue();
            URI uri = raw.startsWith("?") ? URI.create(base + raw) : base.resolve(raw);
            if (!"https".equalsIgnoreCase(uri.getScheme())
                    || !config.host.equalsIgnoreCase(uri.getHost())
                    || uri.getPort() != -1 && uri.getPort() != 443
                    || uri.getRawUserInfo() != null
                    || uri.getRawFragment() != null
                    || !resource.path.equals(uri.getRawPath()))
                throw resource.failure("next changes origin or resource");
            Map<String, String> query = new HashMap<>();
            if (uri.getRawQuery() == null) throw resource.failure("next has no pagination query");
            for (String part : uri.getRawQuery().split("&", -1)) {
                int at = part.indexOf('=');
                if (at <= 0) throw resource.failure("invalid next query");
                String key = URLDecoder.decode(part.substring(0, at), StandardCharsets.UTF_8);
                String decoded = URLDecoder.decode(part.substring(at + 1), StandardCharsets.UTF_8);
                if (query.putIfAbsent(key, decoded) != null)
                    throw resource.failure("duplicate next parameter");
            }
            if (!query.keySet().equals(Set.of("filter", "limit", "offset"))
                    || !filter.equals(query.get("filter"))
                    || !Integer.toString(limit).equals(query.get("limit")))
                throw resource.failure("next changes window or limit");
            String encodedOffset = query.get("offset");
            if (!encodedOffset.matches("[0-9]{1,10}"))
                throw resource.failure("invalid next offset");
            int next = Integer.parseInt(encodedOffset);
            if (next <= offset) throw resource.failure("next offset did not advance");
            return next;
        } catch (IllegalArgumentException invalid) {
            throw resource.failure("invalid next URI");
        }
    }

    private String digest(JsonNode root, long deadline) throws InterruptedException {
        MessageDigest hash = EbayFinanceConfig.newDigest();
        try (JsonGenerator generator =
                JSON.getFactory()
                        .createGenerator(
                                new DigestOutputStream(OutputStream.nullOutputStream(), hash))) {
            canonical(generator, root, deadline);
        } catch (IOException failure) {
            throw new EbayFinanceException("cannot fingerprint response");
        }
        return EbayFinanceConfig.encodeDigest(hash.digest());
    }

    private void canonical(JsonGenerator generator, JsonNode node, long deadline)
            throws IOException, InterruptedException {
        http.remaining(deadline);
        if (node.isObject()) {
            List<String> keys = new ArrayList<>(node.size());
            node.fieldNames().forEachRemaining(keys::add);
            keys.sort(Comparator.naturalOrder());
            generator.writeStartObject();
            for (String key : keys) {
                generator.writeFieldName(key);
                canonical(generator, node.get(key), deadline);
            }
            generator.writeEndObject();
        } else if (node.isArray()) {
            generator.writeStartArray();
            for (JsonNode child : node) canonical(generator, child, deadline);
            generator.writeEndArray();
        } else generator.writeTree(node);
    }

    /**
     * Holds a completely validated bounded response until output publication finishes.
     *
     * <p>A negative next offset terminates only the current date slice.
     */
    static final class Page {
        final List<SeaTunnelRow> rows;
        final int next;
        final String digest;

        Page(List<SeaTunnelRow> rows, int next, String digest) {
            this.rows = rows;
            this.next = next;
            this.digest = digest;
        }
    }
}
