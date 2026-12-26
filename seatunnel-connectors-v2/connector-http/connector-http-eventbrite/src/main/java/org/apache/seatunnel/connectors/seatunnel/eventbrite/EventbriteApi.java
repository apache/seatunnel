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
package org.apache.seatunnel.connectors.seatunnel.eventbrite;

import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonGenerator;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;

import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import java.io.IOException;
import java.io.OutputStream;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.security.DigestOutputStream;
import java.security.MessageDigest;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/**
 * Separates full ownership discovery from output windows and native continuation traversal.
 *
 * <p>Metadata, discovered IDs and all raw records are validated before page publication.
 */
final class EventbriteApi {
    private static final ObjectMapper JSON = new ObjectMapper();
    private final EventbriteConfig config;
    private final EventbriteHttp http;

    EventbriteApi(EventbriteConfig config, EventbriteHttp http) {
        this.config = config;
        this.http = http;
    }

    static String target(EventbriteConfig config, EventbriteSplit split) {
        EventbriteResource resource = config.scanResources.get(split.resourceIndex);
        String path =
                "/v3/"
                        + (resource.level == 0
                                ? ""
                                : resource.level == 1
                                        ? "organizations/" + split.organization(config) + "/"
                                        : "events/" + split.event(config) + "/")
                        + resource.path;
        List<String> query = new ArrayList<>();
        if (resource == EventbriteResource.EVENTS) query.add("page_size=" + config.pageSize);
        if (resource == EventbriteResource.ATTENDEES || resource == EventbriteResource.ORDERS)
            query.add("changed_since=" + encoded(config.start.toString()));
        if (resource == EventbriteResource.DEFAULT_QUESTIONS) query.add("include_all=true");
        if (split.cursor != null) query.add("continuation=" + encoded(split.cursor));
        return query.isEmpty() ? path : path + "?" + String.join("&", query);
    }

    private static String encoded(String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8);
    }
    /**
     * Reads one complete native response and keeps old parents available for newer child changes.
     *
     * <p>Only selected dated output is filtered; discovery never inherits that output predicate.
     */
    Page read(EventbriteSplit split, long deadline) throws InterruptedException {
        EventbriteResource resource = config.scanResources.get(split.resourceIndex);
        if (split.pageCount >= config.maxPages)
            throw resource.failure("exceeded max_pages_per_resource");
        JsonNode root = http.request(resource, target(config, split), deadline);
        if (!root.isObject() || root.hasNonNull("error") || root.hasNonNull("errors"))
            throw resource.failure("invalid native response envelope");
        boolean singleton = resource.field == null;
        JsonNode values = singleton ? null : root.path(resource.field);
        if (!singleton && !values.isArray())
            throw resource.failure("invalid native collection array");
        int count = singleton ? 1 : values.size();
        if (count > config.maxRows) throw resource.failure("exceeded max_rows_per_response");
        String next =
                singleton ? null : continuation(resource, root.path("pagination"), count, split);
        Set<String> orgs = new LinkedHashSet<>(split.organizations),
                events = new LinkedHashSet<>(split.events);
        List<SeaTunnelRow> rows = new ArrayList<>(count);
        Iterable<JsonNode> records = singleton ? List.of(root) : values;
        String org = split.organization(config), event = split.event(config);
        boolean selected = config.resources.contains(resource),
                empty = !split.end.isAfter(config.start);
        for (JsonNode record : records) {
            http.remaining(deadline);
            if (!record.isObject()) throw resource.failure("non-object native record");
            String id = identity(resource, record), rowOrg = org, rowEvent = event;
            if (resource == EventbriteResource.ORGANIZATIONS) {
                orgs.add(parent(resource, id));
                rowOrg = id;
            }
            if (resource == EventbriteResource.EVENTS) {
                parent(resource, id);
                checkRelation(resource, record, "organization_id", org);
                events.add(org + "/" + id);
                rowEvent = id;
            }
            if (resource.level == 2) checkRelation(resource, record, "event_id", event);
            if (resource == EventbriteResource.ORDERS) {
                checkRelation(resource, record, "organization_id", org);
                JsonNode value = record.path("event_id");
                if (!value.isMissingNode() && !value.isNull()) {
                    if (!value.isTextual()) throw resource.failure("invalid event_id");
                    rowEvent = parent(resource, value.textValue());
                }
            }
            if (orgs.size() > config.maxSubjects - events.size())
                throw resource.failure("exceeded max_subjects");
            Instant time = null;
            if (selected && resource.dated() && !empty)
                time = date(resource, record.path(resource.dateField));
            if (selected
                    && (!resource.dated()
                            || !empty
                                    && !time.isBefore(config.start)
                                    && time.isBefore(split.end))) {
                SeaTunnelRow row =
                        new SeaTunnelRow(
                                new Object[] {
                                    resource.key,
                                    rowOrg,
                                    rowEvent,
                                    id,
                                    time == null ? null : time.toString(),
                                    record.toString()
                                });
                row.setTableId(TablePath.DEFAULT.getFullName());
                rows.add(row);
            }
        }
        return new Page(
                List.copyOf(rows),
                next,
                digest(root, deadline),
                List.copyOf(orgs),
                List.copyOf(events));
    }

    private static String parent(EventbriteResource resource, String id) {
        try {
            return EventbriteConfig.parentId(id);
        } catch (IllegalArgumentException bad) {
            throw resource.failure("invalid native parent id");
        }
    }

    private static String identity(EventbriteResource resource, JsonNode record) {
        if (resource.idField == null) return null;
        JsonNode id = record.path(resource.idField);
        if (!resource.requiredId
                && (id.isMissingNode()
                        || id.isNull()
                        || id.isTextual() && id.textValue().isBlank())) return null;
        if (!id.isTextual() || id.textValue().isBlank() || id.textValue().length() > 4096)
            throw resource.failure("invalid " + resource.idField);
        return id.textValue();
    }

    private static void checkRelation(
            EventbriteResource resource, JsonNode record, String key, String expected) {
        JsonNode value = record.path(key);
        if (!value.isMissingNode()
                && !value.isNull()
                && (!value.isTextual() || !value.textValue().equals(expected)))
            throw resource.failure("changed native " + key + " ownership");
    }

    private static Instant date(EventbriteResource resource, JsonNode value) {
        if (!value.isTextual() || value.textValue().length() > 64)
            throw resource.failure("invalid " + resource.dateField);
        String text = value.textValue();
        try {
            return OffsetDateTime.parse(text).toInstant();
        } catch (DateTimeParseException offset) {
            if (resource == EventbriteResource.ORGANIZATIONS)
                try {
                    return LocalDateTime.parse(text).toInstant(ZoneOffset.UTC);
                } catch (DateTimeParseException local) {
                    throw resource.failure("invalid " + resource.dateField);
                }
            throw resource.failure("invalid " + resource.dateField);
        }
    }

    private String continuation(
            EventbriteResource resource, JsonNode pagination, int rows, EventbriteSplit split) {
        if (!pagination.isObject() || !pagination.path("has_more_items").isBoolean())
            throw resource.failure("missing pagination.has_more_items");
        for (String key : List.of("object_count", "page_count", "page_number", "page_size"))
            if (pagination.hasNonNull(key)) {
                JsonNode value = pagination.get(key);
                if (!value.isIntegralNumber()
                        || !value.canConvertToLong()
                        || value.longValue() < 0
                        || key.equals("page_number") && value.longValue() < 1
                        || key.equals("page_size")
                                && (value.longValue() < 1 || value.longValue() < rows)
                        || key.equals("object_count") && value.longValue() < rows)
                    throw resource.failure("invalid pagination metadata");
            }
        if (!pagination.path("has_more_items").booleanValue()) return null;
        JsonNode value = pagination.path("continuation");
        if (!value.isTextual() || !EventbriteConfig.validCursor(value.textValue()))
            throw resource.failure("invalid pagination continuation");
        String next = value.textValue();
        if (split.seen.contains(EventbriteConfig.cursorHash(next)))
            throw resource.failure("pagination continuation cycle");
        if (split.pageCount + 1 >= config.maxPages)
            throw resource.failure("exceeded max_pages_per_resource before required continuation");
        return next;
    }

    private String digest(JsonNode root, long deadline) throws InterruptedException {
        MessageDigest hash = EventbriteConfig.newDigest();
        try (JsonGenerator generator =
                JSON.getFactory()
                        .createGenerator(
                                new DigestOutputStream(OutputStream.nullOutputStream(), hash))) {
            canonical(generator, root, deadline);
        } catch (IOException failure) {
            throw new EventbriteException("cannot fingerprint response");
        }
        return EventbriteConfig.encodeDigest(hash.digest());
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
     * Carries validated rows, an optional next cursor and the discovery set to commit afterward.
     *
     * <p>Partial publication keeps the preceding discovery/cursor state until the final row.
     */
    static final class Page {
        final List<SeaTunnelRow> rows;
        final String next, digest;
        final List<String> organizations, events;

        Page(
                List<SeaTunnelRow> rows,
                String next,
                String digest,
                List<String> organizations,
                List<String> events) {
            this.rows = rows;
            this.next = next;
            this.digest = digest;
            this.organizations = organizations;
            this.events = events;
        }
    }
}
