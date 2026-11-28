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
package org.apache.seatunnel.connectors.seatunnel.ebayfulfillment;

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
 * Validates complete native order pages under the requested modification-time predicate.
 *
 * <p>Full records and pagination are fingerprinted before any publication chunk can be emitted.
 */
final class EbayFulfillmentApi {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String PATH = "/sell/fulfillment/v1/order";
    private static final DateTimeFormatter MILLIS =
            new DateTimeFormatterBuilder().appendInstant(3).toFormatter(Locale.ROOT);
    private final EbayFulfillmentConfig config;
    private final EbayFulfillmentHttp http;

    EbayFulfillmentApi(EbayFulfillmentConfig config, EbayFulfillmentHttp http) {
        this.config = config;
        this.http = http;
    }

    static String filter(Instant start, Instant end) {
        return "lastmodifieddate:[" + MILLIS.format(start) + ".." + MILLIS.format(end) + "]";
    }

    static String target(String filter, int limit, int offset) {
        return PATH
                + "?filter="
                + URLEncoder.encode(filter, StandardCharsets.UTF_8)
                + "&limit="
                + limit
                + "&offset="
                + offset;
    }

    /**
     * Loads an inclusive native filter and applies the frozen half-open modification window.
     *
     * <p>Including the native upper boundary avoids discarding finer fractional timestamps; local
     * filtering excludes that exact upper instant before output.
     */
    Page read(EbayFulfillmentSplit split, long deadline) throws InterruptedException {
        if (split.pageCount >= config.maxPages) throw failure("exceeded max_pages");
        String filter = filter(config.start, split.end);
        JsonNode root = http.request(target(filter, config.pageSize, split.offset), deadline);
        if (!root.isObject() || root.hasNonNull("errors") || root.hasNonNull("error"))
            throw failure("invalid order response or provider error");
        JsonNode records = root.path("orders"), total = root.path("total");
        if (!total.isMissingNode()
                && (!total.isIntegralNumber() || !total.canConvertToInt() || total.intValue() < 0))
            throw failure("invalid total");
        boolean explicitEmpty =
                records.isMissingNode() && total.isIntegralNumber() && total.intValue() == 0;
        if ((!records.isArray() && !explicitEmpty) || records.size() > config.pageSize)
            throw failure("invalid orders array or page size");
        checkedNumber(root, "limit", config.pageSize);
        checkedNumber(root, "offset", split.offset);
        int next = next(root.path("next"), filter, split.offset);
        if (next < 0
                && total.isIntegralNumber()
                && (long) split.offset + records.size() < total.intValue())
            throw failure("response omits continuation for its remaining total");
        List<SeaTunnelRow> rows = new ArrayList<>(records.size());
        for (JsonNode record : records) {
            http.remaining(deadline);
            JsonNode id = record.path("orderId"), date = record.path("lastModifiedDate");
            if (!record.isObject()
                    || !id.isTextual()
                    || id.textValue().isBlank()
                    || id.textValue().length() > 2048) throw failure("invalid orderId");
            if (!date.isTextual() || date.textValue().length() > 64)
                throw failure("invalid lastModifiedDate");
            Instant modified;
            try {
                modified = OffsetDateTime.parse(date.textValue()).toInstant();
            } catch (DateTimeParseException invalid) {
                throw failure("invalid lastModifiedDate");
            }
            if (!modified.isBefore(config.start) && modified.isBefore(split.end)) {
                SeaTunnelRow row =
                        new SeaTunnelRow(
                                new Object[] {
                                    id.textValue(), modified.toString(), record.toString()
                                });
                row.setTableId(TablePath.DEFAULT.getFullName());
                rows.add(row);
            }
        }
        return new Page(List.copyOf(rows), next, digest(root, deadline));
    }

    private static void checkedNumber(JsonNode root, String field, int expected) {
        JsonNode value = root.path(field);
        if (!value.isMissingNode()
                && (!value.isIntegralNumber()
                        || !value.canConvertToInt()
                        || value.intValue() != expected))
            throw failure("response changes " + field);
    }

    private int next(JsonNode value, String filter, int offset) {
        if (value.isMissingNode() || value.isNull()) return -1;
        if (!value.isTextual() || value.textValue().isBlank() || value.textValue().length() > 8192)
            throw failure("invalid next URI");
        try {
            URI base = URI.create("https://" + config.host + PATH);
            String raw = value.textValue();
            URI uri = raw.startsWith("?") ? URI.create(base + raw) : base.resolve(raw);
            if (!"https".equalsIgnoreCase(uri.getScheme())
                    || !config.host.equalsIgnoreCase(uri.getHost())
                    || uri.getPort() != -1 && uri.getPort() != 443
                    || uri.getRawUserInfo() != null
                    || uri.getRawFragment() != null
                    || !PATH.equals(uri.getRawPath()))
                throw failure("next changes origin or order endpoint");
            Map<String, String> query = new HashMap<>();
            if (uri.getRawQuery() == null) throw failure("missing next pagination query");
            for (String part : uri.getRawQuery().split("&", -1)) {
                int at = part.indexOf('=');
                if (at <= 0) throw failure("invalid next query");
                String key = URLDecoder.decode(part.substring(0, at), StandardCharsets.UTF_8),
                        decoded = URLDecoder.decode(part.substring(at + 1), StandardCharsets.UTF_8);
                if (query.putIfAbsent(key, decoded) != null)
                    throw failure("duplicate next parameter");
            }
            if (!query.keySet().equals(Set.of("filter", "limit", "offset"))
                    || !filter.equals(query.get("filter"))
                    || !Integer.toString(config.pageSize).equals(query.get("limit")))
                throw failure("next changes modification window or page limit");
            if (!query.get("offset").matches("[0-9]{1,10}")) throw failure("invalid next offset");
            int next = Integer.parseInt(query.get("offset"));
            if (next <= offset) throw failure("next offset did not advance");
            return next;
        } catch (IllegalArgumentException invalid) {
            throw failure("invalid next URI");
        }
    }

    private static EbayFulfillmentException failure(String reason) {
        return new EbayFulfillmentException(reason);
    }

    private String digest(JsonNode root, long deadline) throws InterruptedException {
        MessageDigest hash = EbayFulfillmentConfig.newDigest();
        try (JsonGenerator generator =
                JSON.getFactory()
                        .createGenerator(
                                new DigestOutputStream(OutputStream.nullOutputStream(), hash))) {
            canonical(generator, root, deadline);
        } catch (IOException failure) {
            throw new EbayFulfillmentException("cannot fingerprint response");
        }
        return EbayFulfillmentConfig.encodeDigest(hash.digest());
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
     * <p>A negative next offset terminates the bounded order scan.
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
