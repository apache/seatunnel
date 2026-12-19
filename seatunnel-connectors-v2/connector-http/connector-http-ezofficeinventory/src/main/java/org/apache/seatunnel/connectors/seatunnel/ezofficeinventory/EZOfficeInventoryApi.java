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
package org.apache.seatunnel.connectors.seatunnel.ezofficeinventory;

import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonGenerator;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;

import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import java.io.IOException;
import java.io.OutputStream;
import java.security.DigestOutputStream;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;

/**
 * Reads native envelope pages and three sequence-owned histories without mutating provider data.
 *
 * <p>History filtering scans every page rather than assuming the provider returns sorted dates.
 */
final class EZOfficeInventoryApi {
    private static final ObjectMapper JSON = new ObjectMapper();
    private final EZOfficeInventoryConfig config;
    private final EZOfficeInventoryHttp http;

    EZOfficeInventoryApi(EZOfficeInventoryConfig config, EZOfficeInventoryHttp http) {
        this.config = config;
        this.http = http;
    }

    static String target(EZOfficeInventoryConfig config, EZOfficeInventorySplit split) {
        EZOfficeInventoryResource r = config.scanResources.get(split.resourceIndex);
        String path = r.path;
        if (r.history()) path = path.replace("{parent}", split.parent(config));
        List<String> query = new ArrayList<>();
        query.add("page=" + (split.pageCount + 1));
        if (r == EZOfficeInventoryResource.INVENTORIES
                || r == EZOfficeInventoryResource.ASSETS
                || r == EZOfficeInventoryResource.CHECKED_OUT_ASSETS
                || r == EZOfficeInventoryResource.ASSET_STOCKS) {
            query.add("show_image_urls=true");
            query.add("show_document_urls=true");
            query.add("include_custom_fields=true");
            query.add("show_document_details=true");
        }
        if (r == EZOfficeInventoryResource.CHECKED_OUT_ASSETS) query.add("status=checked_out");
        if (r == EZOfficeInventoryResource.MEMBERS
                || r == EZOfficeInventoryResource.LOCATIONS
                || r == EZOfficeInventoryResource.VENDORS) query.add("include_custom_fields=true");
        if (r == EZOfficeInventoryResource.LOCATIONS) query.add("status=all");
        if (r == EZOfficeInventoryResource.GROUPS) query.add("show_document_details=true");
        return path + "?" + String.join("&", query);
    }

    /**
     * Validates a complete native page before its rows or discovered parents can be committed.
     *
     * <p>History filtering keeps the native page-count decision independent of selected rows.
     */
    Page read(EZOfficeInventorySplit split, long deadline) throws InterruptedException {
        EZOfficeInventoryResource r = config.scanResources.get(split.resourceIndex);
        if (split.pageCount >= config.maxPages) throw r.failure("exceeded max_pages_per_resource");
        JsonNode root = http.request(r, target(config, split), deadline);
        if (!root.isObject()
                || root.hasNonNull("error")
                || root.hasNonNull("errors")
                        && (!root.path("errors").isArray() || root.path("errors").size() != 0)
                || root.hasNonNull("success")
                        && (!root.path("success").isBoolean()
                                || !root.path("success").booleanValue()))
            throw r.failure("invalid or unsuccessful native response");
        JsonNode array = root.path(r.field);
        if (!array.isArray()) throw r.failure("missing or invalid native array");
        int count = array.size();
        if (count > config.maxRows || count > r.pageSize())
            throw r.failure("raw response exceeds row or native page limit");
        boolean more = count == r.pageSize();
        if (more && split.pageCount + 1 >= config.maxPages)
            throw r.failure("exceeded max_pages_per_resource before continuation");
        Map<String, List<String>> parents = split.copyParents();
        LinkedHashSet<String> discovered =
                new LinkedHashSet<>(parents.getOrDefault(r.key, List.of()));
        List<SeaTunnelRow> rows = new ArrayList<>(count);
        String parent = split.parent(config);
        for (JsonNode envelope : array) {
            http.remaining(deadline);
            if (!envelope.isObject()) throw r.failure("non-object native record");
            JsonNode record = r.wrapper == null ? envelope : envelope.path(r.wrapper);
            if (!record.isObject()) throw r.failure("invalid native wrapped record");
            String identity = null;
            if (r.identity != null) {
                JsonNode id = record.path(r.identity);
                if (r.identity.equals("identifier")) {
                    if (!id.isTextual() || id.textValue().length() > 4096)
                        throw r.failure("invalid native identifier");
                    identity = id.textValue();
                } else {
                    if (!id.isNumber()) throw r.failure("invalid numeric id");
                    try {
                        identity = EZOfficeInventoryConfig.numericId(id.decimalValue());
                    } catch (IllegalArgumentException | ArithmeticException bad) {
                        throw r.failure("invalid numeric identity limit");
                    }
                }
            }
            if (config.discovers(r)) {
                JsonNode seq = record.path("sequence_num");
                if (!seq.isNumber()) throw r.failure("missing numeric parent sequence_num");
                try {
                    discovered.add(
                            EZOfficeInventoryConfig.sequence(
                                    EZOfficeInventoryConfig.numericId(seq.decimalValue())));
                } catch (IllegalArgumentException | ArithmeticException bad) {
                    throw r.failure("invalid parent sequence_num");
                }
            }
            boolean selected = true;
            if (r.history()) {
                JsonNode timestamp = record.path("updated_at");
                if (!timestamp.isTextual()) throw r.failure("invalid history updated_at");
                Instant time;
                try {
                    time = config.historyTime(timestamp.textValue());
                } catch (IllegalArgumentException bad) {
                    throw r.failure("invalid or ambiguous history updated_at");
                }
                selected = !time.isBefore(config.start) && time.isBefore(split.upper);
            }
            if (selected && config.resources.contains(r)) {
                SeaTunnelRow row =
                        new SeaTunnelRow(new Object[] {r.key, parent, identity, record.toString()});
                row.setTableId(TablePath.DEFAULT.getFullName());
                rows.add(row);
            }
        }
        if (config.discovers(r)) parents.put(r.key, List.copyOf(discovered));
        long parentCount = parents.values().stream().mapToLong(List::size).sum();
        if (parentCount > config.maxParents) throw r.failure("exceeded max_parents");
        return new Page(List.copyOf(rows), more, digest(root, deadline), parents);
    }

    private String digest(JsonNode root, long deadline) throws InterruptedException {
        MessageDigest hash = EZOfficeInventoryConfig.newDigest();
        try (JsonGenerator generator =
                JSON.getFactory()
                        .createGenerator(
                                new DigestOutputStream(OutputStream.nullOutputStream(), hash))) {
            canonical(generator, root, deadline);
        } catch (IOException failure) {
            throw new EZOfficeInventoryException("cannot fingerprint response");
        }
        return EZOfficeInventoryConfig.encodeDigest(hash.digest());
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
     * Carries completely validated output and independent parent lists for atomic page completion.
     *
     * <p>The full envelope digest protects both published prefixes and unpublished suffixes.
     */
    static final class Page {
        final List<SeaTunnelRow> rows;
        final boolean more;
        final String digest;
        final Map<String, List<String>> parents;

        Page(
                List<SeaTunnelRow> rows,
                boolean more,
                String digest,
                Map<String, List<String>> parents) {
            this.rows = rows;
            this.more = more;
            this.digest = digest;
            this.parents = parents;
        }
    }
}
