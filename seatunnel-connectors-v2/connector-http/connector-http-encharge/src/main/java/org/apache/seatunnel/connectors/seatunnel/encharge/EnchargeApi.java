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
package org.apache.seatunnel.connectors.seatunnel.encharge;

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
import java.util.Set;

/**
 * Reads native collection shapes and discovers segment membership parents without data projection.
 *
 * <p>Full raw pages determine offset continuation and complete-page fingerprints protect replay.
 */
final class EnchargeApi {
    private static final ObjectMapper JSON = new ObjectMapper();
    private final EnchargeConfig config;
    private final EnchargeHttp http;

    EnchargeApi(EnchargeConfig config, EnchargeHttp http) {
        this.config = config;
        this.http = http;
    }

    static String target(EnchargeConfig config, EnchargeSplit split) {
        EnchargeResource resource = config.scanResources.get(split.resourceIndex);
        String path =
                resource == EnchargeResource.SEGMENT_PEOPLE
                        ? "segments/" + split.segments.get(split.parentIndex) + "/people"
                        : resource == EnchargeResource.ACCOUNTS
                                        && config.accountView.equals("legacy")
                                ? "accounts"
                                : resource.path;
        return "/v1/"
                + path
                + (resource.paged ? "?limit=" + config.pageSize + "&offset=" + split.offset : "");
    }
    /**
     * Validates the complete response and discovery bounds before any page row is published.
     *
     * <p>Unselected segment metadata discovers children without emitting extra output records.
     */
    Page read(EnchargeSplit split, long deadline) throws InterruptedException {
        EnchargeResource resource = config.scanResources.get(split.resourceIndex);
        if (split.pageCount >= config.maxPages)
            throw resource.failure("exceeded max_pages_per_resource");
        JsonNode root = http.request(resource, target(config, split), deadline);
        if (!root.isObject() || root.hasNonNull("error") || root.hasNonNull("errors"))
            throw resource.failure("invalid native response envelope");
        JsonNode values = resource.field == null ? null : root.path(resource.field);
        if (values != null && !values.isArray())
            throw resource.failure("invalid native collection array");
        int count = values == null ? 1 : values.size();
        if (count > config.maxRows || resource.paged && count > config.pageSize)
            throw resource.failure("raw response exceeds row or page limit");
        boolean more = resource.paged && count == config.pageSize;
        if (more && split.pageCount + 1 >= config.maxPages)
            throw resource.failure("exceeded max_pages_per_resource before required continuation");
        Set<String> segments = new LinkedHashSet<>(split.segments);
        List<SeaTunnelRow> rows = new ArrayList<>(count);
        Iterable<JsonNode> records = values == null ? List.of(root) : values;
        for (JsonNode record : records) {
            http.remaining(deadline);
            if (!record.isObject()) throw resource.failure("non-object native record");
            JsonNode value = record.path(resource.idField);
            String id = resource.numeric ? numeric(resource, value) : text(resource, value);
            String segment =
                    resource == EnchargeResource.SEGMENTS
                            ? id
                            : resource == EnchargeResource.SEGMENT_PEOPLE
                                    ? split.segments.get(split.parentIndex)
                                    : null;
            if (resource == EnchargeResource.SEGMENTS) {
                segments.add(id);
                if (segments.size() > config.maxSegments)
                    throw resource.failure("exceeded max_segments");
            }
            if (config.resources.contains(resource)) {
                SeaTunnelRow row =
                        new SeaTunnelRow(
                                new Object[] {resource.key, id, segment, record.toString()});
                row.setTableId(TablePath.DEFAULT.getFullName());
                rows.add(row);
            }
        }
        return new Page(List.copyOf(rows), more, digest(root, deadline), List.copyOf(segments));
    }

    private static String text(EnchargeResource resource, JsonNode value) {
        if (!value.isTextual() || value.textValue().isBlank() || value.textValue().length() > 4096)
            throw resource.failure("invalid " + resource.idField);
        return value.textValue();
    }

    private static String numeric(EnchargeResource resource, JsonNode value) {
        if (!value.isNumber()) throw resource.failure("invalid " + resource.idField);
        try {
            return EnchargeConfig.numericId(value.decimalValue());
        } catch (IllegalArgumentException | ArithmeticException invalid) {
            throw resource.failure("invalid " + resource.idField + " or numeric identity limit");
        }
    }

    private String digest(JsonNode root, long deadline) throws InterruptedException {
        MessageDigest hash = EnchargeConfig.newDigest();
        try (JsonGenerator generator =
                JSON.getFactory()
                        .createGenerator(
                                new DigestOutputStream(OutputStream.nullOutputStream(), hash))) {
            canonical(generator, root, deadline);
        } catch (IOException failure) {
            throw new EnchargeException("cannot fingerprint response");
        }
        return EnchargeConfig.encodeDigest(hash.digest());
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
     * Contains validated publication rows and the next complete discovery set.
     *
     * <p>Only the reader's completed page transition commits discovered segment IDs.
     */
    static final class Page {
        final List<SeaTunnelRow> rows;
        final boolean more;
        final String digest;
        final List<String> segments;

        Page(List<SeaTunnelRow> rows, boolean more, String digest, List<String> segments) {
            this.rows = rows;
            this.more = more;
            this.digest = digest;
            this.segments = segments;
        }
    }
}
