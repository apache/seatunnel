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
package org.apache.seatunnel.connectors.seatunnel.eventzilla;

import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonGenerator;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;

import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import java.io.IOException;
import java.io.OutputStream;
import java.security.DigestOutputStream;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;

/**
 * Separates declared paging from full-array reads and discovers actual event parents once.
 *
 * <p>Native pagination, ownership and complete records are validated before any page publication.
 */
final class EventzillaApi {
    private static final ObjectMapper JSON = new ObjectMapper();
    private final EventzillaConfig config;
    private final EventzillaHttp http;

    EventzillaApi(EventzillaConfig config, EventzillaHttp http) {
        this.config = config;
        this.http = http;
    }

    static String target(EventzillaConfig config, EventzillaSplit split) {
        EventzillaResource resource = config.scanResources.get(split.resourceIndex);
        String path =
                "/api/v2/"
                        + (resource.child ? "events/" + split.event(config) + "/" : "")
                        + resource.key;
        return path
                + (resource.paged ? "?offset=" + split.offset + "&limit=" + config.pageSize : "");
    }

    Page read(EventzillaSplit split, long deadline) throws InterruptedException {
        EventzillaResource resource = config.scanResources.get(split.resourceIndex);
        if (split.pageCount >= config.maxPages)
            throw resource.failure("exceeded max_pages_per_resource");
        JsonNode root = http.request(resource, target(config, split), deadline);
        if (!root.isObject()
                || root.hasNonNull("error")
                || root.hasNonNull("errors")
                || root.hasNonNull("error_code"))
            throw resource.failure("invalid native response envelope");
        JsonNode values = root.path(resource.key);
        if (!values.isArray()) throw resource.failure("invalid native collection array");
        int count = values.size();
        if (count > config.maxRows || resource.paged && count > config.pageSize)
            throw resource.failure("raw response exceeds row or page limit");
        boolean more = continuation(resource, root.path("pagination"), count, split);
        if (more && split.pageCount + 1 >= config.maxPages)
            throw resource.failure("exceeded max_pages_per_resource before required continuation");
        LinkedHashSet<String> events = new LinkedHashSet<>(split.events);
        List<SeaTunnelRow> rows = new ArrayList<>(count);
        String event = split.event(config);
        for (JsonNode record : values) {
            http.remaining(deadline);
            if (!record.isObject()) throw resource.failure("non-object native record");
            JsonNode value = record.path(resource.idField);
            if (resource == EventzillaResource.TRANSACTIONS && value.isMissingNode()) {
                value = record.path("refno");
            }
            String id;
            if (resource.numeric) {
                if (!value.isNumber()) throw resource.failure("invalid numeric id");
                try {
                    id = EventzillaConfig.numericId(value.decimalValue());
                } catch (IllegalArgumentException | ArithmeticException bad) {
                    throw resource.failure("invalid numeric id or identity limit");
                }
            } else {
                if (!value.isTextual() || value.textValue().length() > 4096)
                    throw resource.failure("invalid " + resource.idField);
                id = value.textValue();
            }
            String context = event;
            if (resource == EventzillaResource.EVENTS) {
                try {
                    EventzillaConfig.parentId(id);
                } catch (IllegalArgumentException bad) {
                    throw resource.failure("invalid native event id");
                }
                events.add(id);
                context = id;
                if (events.size() > config.maxEvents) throw resource.failure("exceeded max_events");
            }
            if (resource.child && record.hasNonNull("event_id")) {
                JsonNode owner = record.get("event_id");
                if (!owner.isNumber()) throw resource.failure("invalid event_id ownership");
                String actual;
                try {
                    actual =
                            EventzillaConfig.parentId(
                                    EventzillaConfig.numericId(owner.decimalValue()));
                } catch (IllegalArgumentException | ArithmeticException bad) {
                    throw resource.failure("invalid event_id ownership");
                }
                if (!actual.equals(event)) throw resource.failure("changed event_id ownership");
            }
            if (config.resources.contains(resource)) {
                SeaTunnelRow row =
                        new SeaTunnelRow(
                                new Object[] {resource.key, context, id, record.toString()});
                row.setTableId(TablePath.DEFAULT.getFullName());
                rows.add(row);
            }
        }
        return new Page(
                List.copyOf(rows),
                more,
                split.offset + count,
                digest(root, deadline),
                List.copyOf(events));
    }

    private boolean continuation(
            EventzillaResource resource, JsonNode value, int count, EventzillaSplit split) {
        if (value.isMissingNode() || value.isNull() || value.isArray() && value.isEmpty())
            return resource.paged && count == config.pageSize;
        if (!value.isArray() || value.size() != 1 || !value.get(0).isObject())
            throw resource.failure("invalid pagination array");
        JsonNode metadata = value.get(0);
        for (String key : List.of("offset", "limit", "total")) {
            JsonNode number = metadata.path(key);
            if (!number.isIntegralNumber() || !number.canConvertToLong() || number.longValue() < 0)
                throw resource.failure("invalid pagination metadata");
        }
        long offset = metadata.path("offset").longValue(),
                limit = metadata.path("limit").longValue(),
                total = metadata.path("total").longValue();
        if (offset != split.offset
                || limit < 1
                || resource.paged && limit > config.pageSize
                || count > limit
                || offset > total
                || count > total - offset)
            throw resource.failure("inconsistent pagination metadata");
        boolean more = count < total - offset;
        if (!resource.paged && more)
            throw resource.failure("unexpected incomplete unpaged response");
        if (more && count == 0) throw resource.failure("empty page before pagination total");
        return more;
    }

    private String digest(JsonNode root, long deadline) throws InterruptedException {
        MessageDigest hash = EventzillaConfig.newDigest();
        try (JsonGenerator generator =
                JSON.getFactory()
                        .createGenerator(
                                new DigestOutputStream(OutputStream.nullOutputStream(), hash))) {
            canonical(generator, root, deadline);
        } catch (IOException failure) {
            throw new EventzillaException("cannot fingerprint response");
        }
        return EventzillaConfig.encodeDigest(hash.digest());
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
     * Carries validated page rows, its exact next offset and the discovered event set.
     *
     * <p>Discovery and navigation commit only after the final selected row is published.
     */
    static final class Page {
        final List<SeaTunnelRow> rows;
        final boolean more;
        final long nextOffset;
        final String digest;
        final List<String> events;

        Page(
                List<SeaTunnelRow> rows,
                boolean more,
                long nextOffset,
                String digest,
                List<String> events) {
            this.rows = rows;
            this.more = more;
            this.nextOffset = nextOffset;
            this.digest = digest;
            this.events = events;
        }
    }
}
