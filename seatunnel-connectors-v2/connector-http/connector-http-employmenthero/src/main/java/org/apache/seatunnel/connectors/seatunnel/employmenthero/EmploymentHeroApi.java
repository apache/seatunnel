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
package org.apache.seatunnel.connectors.seatunnel.employmenthero;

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
 * Reads native page metadata and discovers real parent relationships before dependent scans.
 *
 * <p>A complete page is validated, including discovery bounds, before any selected record is
 * emitted.
 */
final class EmploymentHeroApi {
    private static final ObjectMapper JSON = new ObjectMapper();
    private final EmploymentHeroConfig config;
    private final EmploymentHeroHttp http;

    EmploymentHeroApi(EmploymentHeroConfig config, EmploymentHeroHttp http) {
        this.config = config;
        this.http = http;
    }

    static String target(EmploymentHeroConfig config, EmploymentHeroSplit split) {
        EmploymentHeroResource resource = config.scanResources.get(split.resourceIndex);
        String path = "/api/v1/organisations";
        if (resource.level > 0) {
            path += "/" + split.organisation(config);
            if (resource.level == 2) path += "/employees/" + split.employee(config);
            path += "/" + resource.path;
        }
        return path + "?page_index=" + split.pageNumber + "&item_per_page=" + config.pageSize;
    }
    /**
     * Applies native page/parent semantics and preserves complete returned record JSON.
     *
     * <p>Unselected organisation/employee dependencies contribute only bounded identity metadata.
     */
    Page read(EmploymentHeroSplit split, long deadline) throws InterruptedException {
        EmploymentHeroResource resource = config.scanResources.get(split.resourceIndex);
        if (split.pageCount >= config.maxPages)
            throw resource.failure("exceeded max_pages_per_resource");
        JsonNode root = http.request(target(config, split), deadline),
                data = root.path("data"),
                items = data.path("items");
        if (!root.isObject()
                || !data.isObject()
                || !items.isArray()
                || root.hasNonNull("error")
                || root.hasNonNull("errors")) throw resource.failure("invalid response envelope");
        long page = number(data, "page_index"),
                size = number(data, "item_per_page"),
                total = number(data, "total_items"),
                pages = number(data, "total_pages");
        if (page != split.pageNumber
                || size != config.pageSize
                || items.size() > config.pageSize
                || pages < 0
                || total < 0
                || pages == 0 && (page != 1 || !items.isEmpty() || total != 0)
                || pages > 0 && page > pages
                || total < items.size())
            throw resource.failure("invalid native pagination metadata");
        if (pages > config.maxPages) throw resource.failure("exceeded max_pages_per_resource");
        boolean more = page < pages;
        Set<String> orgs = new LinkedHashSet<>(split.organisations),
                employees = new LinkedHashSet<>(split.employees);
        List<SeaTunnelRow> rows = new ArrayList<>(items.size());
        String organisation = split.organisation(config), employee = split.employee(config);
        for (JsonNode record : items) {
            http.remaining(deadline);
            JsonNode rawId = record.path("id");
            if (!record.isObject() || !rawId.isTextual())
                throw resource.failure("invalid native id");
            String id;
            try {
                id = EmploymentHeroConfig.identifier(rawId.textValue());
            } catch (IllegalArgumentException invalid) {
                throw resource.failure("invalid native id");
            }
            if (resource == EmploymentHeroResource.ORGANISATIONS
                    && !config.organisationIds.isEmpty()
                    && !config.organisationIds.contains(id)) continue;
            if (resource == EmploymentHeroResource.EMPLOYEES
                    && !config.employeeIds.isEmpty()
                    && !config.employeeIds.contains(id)) continue;
            String rowOrg = organisation, rowEmployee = employee;
            if (resource == EmploymentHeroResource.ORGANISATIONS) {
                orgs.add(id);
                rowOrg = id;
            }
            if (resource == EmploymentHeroResource.EMPLOYEES) {
                employees.add(organisation + "/" + id);
                rowEmployee = id;
            }
            if (orgs.size() > config.maxSubjects - employees.size())
                throw resource.failure("exceeded max_subjects");
            if (config.resources.contains(resource)) {
                SeaTunnelRow row =
                        new SeaTunnelRow(
                                new Object[] {
                                    resource.key,
                                    rowOrg,
                                    rowEmployee,
                                    rawId.textValue(),
                                    record.toString()
                                });
                row.setTableId(TablePath.DEFAULT.getFullName());
                rows.add(row);
            }
        }
        return new Page(
                List.copyOf(rows),
                more,
                digest(root, deadline),
                List.copyOf(orgs),
                List.copyOf(employees));
    }

    private static long number(JsonNode data, String key) {
        JsonNode value = data.path(key);
        if (!value.isIntegralNumber() || !value.canConvertToLong())
            throw new EmploymentHeroException("invalid native pagination metadata");
        return value.longValue();
    }

    private String digest(JsonNode root, long deadline) throws InterruptedException {
        MessageDigest hash = EmploymentHeroConfig.newDigest();
        try (JsonGenerator generator =
                JSON.getFactory()
                        .createGenerator(
                                new DigestOutputStream(OutputStream.nullOutputStream(), hash))) {
            canonical(generator, root, deadline);
        } catch (IOException failure) {
            throw new EmploymentHeroException("cannot fingerprint response");
        }
        return EmploymentHeroConfig.encodeDigest(hash.digest());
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
     * Carries validated output and the discovery lists to commit after complete page publication.
     *
     * <p>A snapshot inside this page keeps the previous discovery set and its replay fingerprint.
     */
    static final class Page {
        final List<SeaTunnelRow> rows;
        final boolean more;
        final String digest;
        final List<String> organisations, employees;

        Page(
                List<SeaTunnelRow> rows,
                boolean more,
                String digest,
                List<String> organisations,
                List<String> employees) {
            this.rows = rows;
            this.more = more;
            this.digest = digest;
            this.organisations = organisations;
            this.employees = employees;
        }
    }
}
