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
package org.apache.seatunnel.connectors.seatunnel.elasticemail;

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
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

/**
 * Validates complete native arrays or the statistics report before emitting any record.
 *
 * <p>Continuation uses raw array size, preserving filtered event-page pagination and duplicates.
 */
final class ElasticEmailApi {
    private static final ObjectMapper JSON = new ObjectMapper();
    private final ElasticEmailConfig config;
    private final ElasticEmailHttp http;

    ElasticEmailApi(ElasticEmailConfig config, ElasticEmailHttp http) {
        this.config = config;
        this.http = http;
    }

    static String target(
            ElasticEmailConfig config, ElasticEmailResource resource, int offset, Instant end) {
        String target = "/v4/" + resource.key;
        List<String> query = new ArrayList<>();
        if (resource.paged) {
            query.add("limit=" + config.pageSize);
            query.add("offset=" + offset);
        }
        if (resource == ElasticEmailResource.EVENTS) {
            query.add("from=" + encoded(config.start));
            query.add("to=" + encoded(end));
        }
        if (resource == ElasticEmailResource.STATISTICS) {
            query.add("from=" + encoded(config.statisticsFrom));
            query.add("to=" + encoded(end));
        }
        if (resource == ElasticEmailResource.TEMPLATES) query.add("scopeType=" + config.scopeType);
        return query.isEmpty() ? target : target + "?" + String.join("&", query);
    }

    private static String encoded(Instant value) {
        return URLEncoder.encode(value.toString(), StandardCharsets.UTF_8);
    }

    /**
     * Reads a bounded native collection with atomic record and response-shape validation.
     *
     * <p>Event dates alone filter output; full directories and the complete report retain their
     * native read meaning regardless of those event bounds.
     */
    Page read(ElasticEmailSplit split, long deadline) throws InterruptedException {
        ElasticEmailResource resource = config.resources.get(split.resourceIndex);
        if (split.pageCount >= config.maxPages)
            throw resource.failure("exceeded max_pages_per_resource");
        JsonNode root =
                http.request(resource, target(config, resource, split.offset, split.end), deadline);
        boolean report = resource == ElasticEmailResource.STATISTICS;
        if (report
                ? !root.isObject()
                        || root.hasNonNull("Error")
                        || root.hasNonNull("error")
                        || root.hasNonNull("errors")
                : !root.isArray())
            throw resource.failure("invalid native response shape or provider error");
        int rawCount = report ? 1 : root.size();
        if (rawCount > config.maxRows || resource.paged && rawCount > config.pageSize)
            throw resource.failure("raw response exceeds its row or page limit");
        List<SeaTunnelRow> rows = new ArrayList<>(rawCount);
        Iterable<JsonNode> records = report ? List.of(root) : root;
        for (JsonNode record : records) {
            http.remaining(deadline);
            if (!record.isObject()) throw resource.failure("non-object native record");
            String id = identity(resource, record);
            Instant time = null;
            if (resource == ElasticEmailResource.EVENTS) {
                JsonNode date = record.path("EventDate");
                if (!date.isTextual() || date.textValue().length() > 64)
                    throw resource.failure("invalid EventDate");
                try {
                    time = OffsetDateTime.parse(date.textValue()).toInstant();
                } catch (DateTimeParseException invalid) {
                    throw resource.failure("invalid EventDate");
                }
            }
            if (time == null || !time.isBefore(config.start) && time.isBefore(split.end)) {
                SeaTunnelRow row =
                        new SeaTunnelRow(
                                new Object[] {
                                    resource.key,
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
                resource.paged && rawCount == config.pageSize,
                digest(root, deadline));
    }

    private static String identity(ElasticEmailResource resource, JsonNode record) {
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

    private String digest(JsonNode root, long deadline) throws InterruptedException {
        MessageDigest hash = ElasticEmailConfig.newDigest();
        try (JsonGenerator generator =
                JSON.getFactory()
                        .createGenerator(
                                new DigestOutputStream(OutputStream.nullOutputStream(), hash))) {
            canonical(generator, root, deadline);
        } catch (IOException failure) {
            throw new ElasticEmailException("cannot fingerprint response");
        }
        return ElasticEmailConfig.encodeDigest(hash.digest());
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
     * Holds all validated rows and raw-size-based continuation for one response.
     *
     * <p>A fully filtered event page can still require the next native offset.
     */
    static final class Page {
        final List<SeaTunnelRow> rows;
        final boolean more;
        final String digest;

        Page(List<SeaTunnelRow> rows, boolean more, String digest) {
            this.rows = rows;
            this.more = more;
            this.digest = digest;
        }
    }
}
