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
package org.apache.seatunnel.connectors.seatunnel.eventee;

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
import java.util.List;

/**
 * Reads the selected content arrays once and preserves the complete raw response for recovery.
 *
 * <p>Every selected record across a group is checked before its first row can be published.
 */
final class EventeeApi {
    private static final ObjectMapper JSON = new ObjectMapper();
    private final EventeeConfig config;
    private final EventeeHttp http;

    EventeeApi(EventeeConfig config, EventeeHttp http) {
        this.config = config;
        this.http = http;
    }

    Page read(EventeeSplit split, long deadline) throws InterruptedException {
        int group = config.groups.get(split.resourceIndex);
        EventeeResource first =
                config.resources.stream()
                        .filter(r -> r.group == group)
                        .findFirst()
                        .orElseThrow(IllegalStateException::new);
        JsonNode root =
                http.request(
                        first,
                        "/public/api/v1/"
                                + (group == 0
                                        ? "content"
                                        : group == 1 ? "partners" : "participants"),
                        deadline);
        if (group == 0
                        && (!root.isObject()
                                || root.hasNonNull("error")
                                || root.hasNonNull("errors")
                                || root.hasNonNull("not_authorized"))
                || group != 0 && !root.isArray())
            throw first.failure("invalid native response envelope");
        List<SeaTunnelRow> rows = new ArrayList<>();
        int count = 0;
        for (EventeeResource resource : config.resources) {
            if (resource.group != group) continue;
            JsonNode values = group == 0 ? root.path(resource.key) : root;
            if (!values.isArray()) throw resource.failure("invalid native collection array");
            if (values.size() > config.maxRows - count)
                throw resource.failure("exceeded max_rows_per_response");
            count += values.size();
            for (JsonNode record : values) {
                http.remaining(deadline);
                if (!record.isObject()) throw resource.failure("non-object native record");
                String id;
                if (resource == EventeeResource.PARTICIPANTS) {
                    JsonNode email = record.path("email");
                    if (!email.isTextual()
                            || email.textValue().isBlank()
                            || email.textValue().length() > 4096)
                        throw resource.failure("invalid email identity");
                    id = email.textValue();
                } else {
                    JsonNode value = record.path("id");
                    if (!value.isNumber()) throw resource.failure("invalid numeric id");
                    try {
                        id = EventeeConfig.numericId(value.decimalValue());
                    } catch (IllegalArgumentException | ArithmeticException bad) {
                        throw resource.failure("invalid numeric id or identity limit");
                    }
                }
                SeaTunnelRow row =
                        new SeaTunnelRow(new Object[] {resource.key, id, record.toString()});
                row.setTableId(TablePath.DEFAULT.getFullName());
                rows.add(row);
            }
        }
        return new Page(List.copyOf(rows), digest(root, deadline));
    }

    private String digest(JsonNode root, long deadline) throws InterruptedException {
        MessageDigest hash = EventeeConfig.newDigest();
        try (JsonGenerator generator =
                JSON.getFactory()
                        .createGenerator(
                                new DigestOutputStream(OutputStream.nullOutputStream(), hash))) {
            canonical(generator, root, deadline);
        } catch (IOException failure) {
            throw new EventeeException("cannot fingerprint response");
        }
        return EventeeConfig.encodeDigest(hash.digest());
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
     * Carries all validated selected rows and a complete-response digest for one native group.
     *
     * <p>Finishing publication advances directly to the next group without an invented probe page.
     */
    static final class Page {
        final List<SeaTunnelRow> rows;
        final String digest;

        Page(List<SeaTunnelRow> rows, String digest) {
            this.rows = rows;
            this.digest = digest;
        }
    }
}
