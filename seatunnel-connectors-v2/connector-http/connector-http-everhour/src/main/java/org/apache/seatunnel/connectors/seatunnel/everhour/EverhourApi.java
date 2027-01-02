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
package org.apache.seatunnel.connectors.seatunnel.everhour;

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
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;

/**
 * Discovers full project lists and traverses native bare arrays under explicit time bounds.
 *
 * <p>Identity, date, ownership and page/discovery budgets are checked before publication.
 */
final class EverhourApi {
    private static final ObjectMapper JSON = new ObjectMapper();
    private final EverhourConfig config;
    private final EverhourHttp http;

    EverhourApi(EverhourConfig config, EverhourHttp http) {
        this.config = config;
        this.http = http;
    }

    static String target(EverhourConfig config, EverhourSplit split) {
        EverhourResource resource = config.scanResources.get(split.resourceIndex);
        String path =
                resource.child
                        ? "/projects/"
                                + URLEncoder.encode(split.project(config), StandardCharsets.UTF_8)
                                        .replace("+", "%20")
                                + "/"
                                + resource.path
                        : "/" + resource.path;
        List<String> query = new ArrayList<>();
        if (resource.paged) {
            query.add("limit=" + config.pageSize);
            query.add("page=" + (split.pageCount + 1));
        }
        if (resource.dated) {
            query.add("from=" + config.start);
            query.add("to=" + config.end);
        }
        return path + (query.isEmpty() ? "" : "?" + String.join("&", query));
    }

    Page read(EverhourSplit split, long deadline) throws InterruptedException {
        EverhourResource resource = config.scanResources.get(split.resourceIndex);
        if (split.pageCount >= config.maxPages)
            throw resource.failure("exceeded max_pages_per_resource");
        JsonNode root = http.request(resource, target(config, split), deadline);
        if (!root.isArray()) throw resource.failure("invalid native collection array");
        int count = root.size();
        if (count > config.maxRows || resource.paged && count > config.pageSize)
            throw resource.failure("raw response exceeds row or page limit");
        boolean more = resource.paged && count == config.pageSize;
        if (more && split.pageCount + 1 >= config.maxPages)
            throw resource.failure("exceeded max_pages_per_resource before required continuation");
        LinkedHashSet<String> projects = new LinkedHashSet<>(split.projects);
        List<SeaTunnelRow> rows = new ArrayList<>(count);
        String parent = split.project(config);
        for (JsonNode record : root) {
            http.remaining(deadline);
            if (!record.isObject()) throw resource.failure("non-object native record");
            JsonNode value = record.path("id");
            String id;
            if (resource.numeric) {
                if (!value.isNumber()) throw resource.failure("invalid numeric id");
                try {
                    id = EverhourConfig.numericId(value.decimalValue());
                } catch (IllegalArgumentException | ArithmeticException bad) {
                    throw resource.failure("invalid numeric id or identity limit");
                }
            } else {
                if (!value.isTextual()
                        || value.textValue().isBlank()
                        || value.textValue().length() > 4096)
                    throw resource.failure("invalid text id");
                id = value.textValue();
            }
            String context = parent;
            if (resource == EverhourResource.PROJECTS) {
                try {
                    EverhourConfig.parentId(id);
                } catch (IllegalArgumentException bad) {
                    throw resource.failure("invalid native project id");
                }
                projects.add(id);
                context = id;
                if (projects.size() > config.maxProjects)
                    throw resource.failure("exceeded max_projects");
            }
            if (resource.child) {
                JsonNode related =
                        resource == EverhourResource.TASKS
                                ? record.path("projects")
                                : record.path("task").path("projects");
                if (!related.isMissingNode() && !related.isNull()) {
                    if (!related.isArray()) throw resource.failure("invalid project ownership");
                    boolean found = false;
                    for (JsonNode item : related) {
                        if (!item.isTextual()) throw resource.failure("invalid project ownership");
                        if (parent.equals(item.textValue())) found = true;
                    }
                    if (!found) throw resource.failure("changed project ownership");
                }
            }
            if (resource.dated) {
                JsonNode valueDate = record.path("date");
                if (!valueDate.isTextual()) throw resource.failure("invalid date");
                LocalDate date;
                try {
                    date = EverhourConfig.date(valueDate.textValue(), "date");
                } catch (IllegalArgumentException bad) {
                    throw resource.failure("invalid date");
                }
                if (date.isBefore(config.start) || date.isAfter(config.end))
                    throw resource.failure("date outside configured inclusive range");
            }
            if (config.resources.contains(resource)) {
                SeaTunnelRow row =
                        new SeaTunnelRow(
                                new Object[] {resource.key, context, id, record.toString()});
                row.setTableId(TablePath.DEFAULT.getFullName());
                rows.add(row);
            }
        }
        return new Page(List.copyOf(rows), more, digest(root, deadline), List.copyOf(projects));
    }

    private String digest(JsonNode root, long deadline) throws InterruptedException {
        MessageDigest hash = EverhourConfig.newDigest();
        try (JsonGenerator generator =
                JSON.getFactory()
                        .createGenerator(
                                new DigestOutputStream(OutputStream.nullOutputStream(), hash))) {
            canonical(generator, root, deadline);
        } catch (IOException failure) {
            throw new EverhourException("cannot fingerprint response");
        }
        return EverhourConfig.encodeDigest(hash.digest());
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
     * Carries validated page data and the discovered project list to commit after publication.
     *
     * <p>The complete raw-array fingerprint protects partial publication before suffix replay.
     */
    static final class Page {
        final List<SeaTunnelRow> rows;
        final boolean more;
        final String digest;
        final List<String> projects;

        Page(List<SeaTunnelRow> rows, boolean more, String digest, List<String> projects) {
            this.rows = rows;
            this.more = more;
            this.digest = digest;
            this.projects = projects;
        }
    }
}
