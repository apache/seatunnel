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
package org.apache.seatunnel.connectors.seatunnel.deputy;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Validates native Deputy pages before publishing any of their records.
 *
 * <p>Each query page is an ordered interval of IDs above the prior page's upper bound.
 */
final class DeputyApi {
    private static final ObjectMapper JSON = new ObjectMapper();
    private final DeputyConfig config;
    private final DeputyHttp http;

    DeputyApi(DeputyConfig config, DeputyHttp http) {
        this.config = config;
        this.http = http;
    }

    /**
     * Reads one collection page and fingerprints the complete response rows.
     *
     * <p>The fingerprint allows a partial-page checkpoint to reject provider changes before replay.
     */
    Page read(DeputySplit position, long deadline) throws InterruptedException {
        DeputyResource resource = config.resources.get(position.resourceIndex);
        if (resource.query && position.pageCount >= config.maxPages) {
            throw resource.failure("query exceeded max_pages_per_resource");
        }
        byte[] request = resource.query ? query(position.afterId) : null;
        JsonNode response = http.request(resource, request, deadline);
        ArrayNode records;
        if (response.isArray()) {
            records = (ArrayNode) response;
        } else if (!resource.query && response.isObject()) {
            records = JSON.createArrayNode().add(response);
        } else {
            throw resource.failure("expected a native JSON array response");
        }
        if (resource.query && records.size() > config.pageSize) {
            throw resource.failure("response exceeds page_size");
        }
        if (!resource.query && records.size() >= DeputyResource.NATIVE_LIMIT) {
            throw resource.failure("direct view reached the 500-record completeness limit");
        }

        String last = position.afterId;
        List<SeaTunnelRow> rows = new ArrayList<>(records.size());
        Set<String> ids = new HashSet<>();
        for (JsonNode record : records) {
            http.remaining(deadline);
            String id = resource.id(record);
            if (resource.query) {
                if (last != null && Long.parseLong(id) <= Long.parseLong(last)) {
                    throw resource.failure("query Id did not advance in ascending order");
                }
                last = id;
            } else if (!ids.add(id)) {
                throw resource.failure("duplicate native record identity");
            }
            SeaTunnelRow row = new SeaTunnelRow(new Object[] {resource.key, id, record.toString()});
            row.setTableId(TablePath.DEFAULT.getFullName());
            rows.add(row);
        }

        String digest =
                DeputyConfig.fingerprint(records.toString().getBytes(StandardCharsets.UTF_8));
        http.remaining(deadline);
        return new Page(rows, last, digest);
    }

    private byte[] query(String afterId) {
        ObjectNode body = JSON.createObjectNode();
        body.put("max", config.pageSize);
        body.putObject("sort").put("Id", "asc");
        if (afterId != null) {
            body.putObject("search")
                    .putObject("s1")
                    .put("field", "Id")
                    .put("data", Long.parseLong(afterId))
                    .put("type", "gt");
        }
        return body.toString().getBytes(StandardCharsets.UTF_8);
    }

    /**
     * Holds an immutable ordered page until the engine publishes its last row.
     *
     * <p>The next query starts beyond the native ID only after the entire page is collected.
     */
    static final class Page {
        final List<SeaTunnelRow> rows;
        final String lastId;
        final String digest;

        Page(List<SeaTunnelRow> rows, String lastId, String digest) {
            this.rows = List.copyOf(rows);
            this.lastId = lastId;
            this.digest = digest;
        }
    }
}
