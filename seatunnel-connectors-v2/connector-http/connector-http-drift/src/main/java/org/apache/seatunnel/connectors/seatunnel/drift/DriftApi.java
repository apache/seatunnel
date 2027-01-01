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
package org.apache.seatunnel.connectors.seatunnel.drift;

import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonGenerator;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;

import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.drift.DriftHttp.Reply;

import java.io.IOException;
import java.io.OutputStream;
import java.security.DigestOutputStream;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Validates each native Drift envelope before publishing rows or selecting message parents.
 *
 * <p>Selected resources preserve their complete provider record and native identity.
 */
final class DriftApi {
    private static final ObjectMapper JSON = new ObjectMapper();

    private final DriftConfig config;
    private final DriftHttp http;

    DriftApi(DriftConfig config, DriftHttp http) {
        this.config = config;
        this.http = http;
    }

    /**
     * Reads one resource page and binds its complete reply and continuation to a digest.
     *
     * <p>An invalid row, parent reference or continuation rejects the full page.
     */
    Page read(DriftResource resource, String cursor, int pageCount, Long parent, long deadline)
            throws InterruptedException {
        if (pageCount >= config.maxPages) {
            throw resource.failure("exceeded max_pages_per_resource");
        }
        String target = DriftPagination.target(resource, config, cursor, parent);
        Reply reply = http.request(resource, target, deadline);
        JsonNode response = reply.json;
        if (!response.isObject()
                || response.hasNonNull("error")
                || response.hasNonNull("errors") && !emptyArray(response.path("errors"))) {
            throw resource.failure("invalid list response or provider errors");
        }
        List<JsonNode> records = records(resource, response.path("data"));
        int nativeLimit = nativeLimit(resource);
        if (records.size() > Math.min(config.maxRows, nativeLimit)) {
            throw resource.failure("response exceeds its row or native page size limit");
        }
        String next = DriftPagination.next(resource, config, cursor, response, reply.links);
        List<SeaTunnelRow> rows = new ArrayList<>(records.size());
        Set<String> ids = new HashSet<>();
        for (JsonNode record : records) {
            http.remaining(deadline);
            String id = id(resource, record);
            if (!ids.add(id)) {
                throw resource.failure("duplicate ID in one page");
            }
            if (resource == DriftResource.MESSAGES
                    && record.has("conversationId")
                    && positiveId(record.path("conversationId"), "conversationId", resource)
                            != parent) {
                throw resource.failure("message conversationId does not match its parent");
            }
            SeaTunnelRow row =
                    new SeaTunnelRow(new Object[] {resource.key, id, parent, record.toString()});
            row.setTableId(TablePath.DEFAULT.getFullName());
            rows.add(row);
        }
        String digest = fingerprint(response, next, deadline);
        http.remaining(deadline);
        return new Page(rows, next, digest);
    }

    private List<JsonNode> records(DriftResource resource, JsonNode data) {
        JsonNode records = data;
        if (resource == DriftResource.ACCOUNTS) {
            records = data.path("accounts");
            JsonNode total = data.path("total");
            if (!total.isMissingNode()
                    && (!total.isIntegralNumber()
                            || !total.canConvertToLong()
                            || total.longValue() < 0)) {
                throw resource.failure("invalid total count");
            }
        } else if (resource == DriftResource.MESSAGES) {
            records = data.path("messages");
        } else if (resource == DriftResource.CONTACTS && data.isObject()) {
            return List.of(data);
        }
        if (!records.isArray()) {
            throw resource.failure("invalid data envelope");
        }
        if (records.size() > config.maxRows) {
            throw resource.failure("response exceeds max_rows_per_response");
        }
        List<JsonNode> result = new ArrayList<>(records.size());
        records.forEach(result::add);
        return result;
    }

    private int nativeLimit(DriftResource resource) {
        switch (resource) {
            case ACCOUNTS:
                return config.accountPageSize;
            case CONVERSATIONS:
                return config.conversationPageSize;
            case MESSAGES:
                return 50;
            default:
                return config.maxRows;
        }
    }

    private static boolean emptyArray(JsonNode value) {
        return value.isArray() && value.isEmpty();
    }

    private static String id(DriftResource resource, JsonNode record) {
        if (resource != DriftResource.ACCOUNTS) {
            return Long.toString(positiveId(record.path("id"), "id", resource));
        }
        JsonNode value = record.path("accountId");
        if (!value.isTextual()
                || value.textValue().isBlank()
                || value.textValue().length() > 2048) {
            throw resource.failure("invalid accountId");
        }
        return value.textValue();
    }

    private static long positiveId(JsonNode value, String name, DriftResource resource) {
        if (!value.isIntegralNumber() || !value.canConvertToLong() || value.longValue() <= 0) {
            throw resource.failure("invalid " + name);
        }
        return value.longValue();
    }

    /**
     * Hashes a deterministic JSON serialization without retaining a second response tree.
     *
     * <p>Object order can vary across requests. Array order and native values remain part of the
     * fingerprint because they affect resumed rows.
     */
    private String fingerprint(JsonNode response, String next, long deadline)
            throws InterruptedException {
        MessageDigest digest = DriftConfig.newDigest();
        try (JsonGenerator generator =
                JSON.getFactory()
                        .createGenerator(
                                new DigestOutputStream(OutputStream.nullOutputStream(), digest))) {
            generator.writeStartArray();
            writeCanonical(generator, response, deadline);
            generator.writeString(next);
            generator.writeEndArray();
        } catch (IOException ex) {
            throw new DriftException("cannot fingerprint the list response");
        }
        return DriftConfig.encodeDigest(digest.digest());
    }

    private void writeCanonical(JsonGenerator generator, JsonNode node, long deadline)
            throws IOException, InterruptedException {
        http.remaining(deadline);
        if (node.isObject()) {
            List<String> fields = new ArrayList<>(node.size());
            node.fieldNames().forEachRemaining(fields::add);
            fields.sort(Comparator.naturalOrder());
            generator.writeStartObject();
            for (String field : fields) {
                generator.writeFieldName(field);
                writeCanonical(generator, node.get(field), deadline);
            }
            generator.writeEndObject();
        } else if (node.isArray()) {
            generator.writeStartArray();
            for (JsonNode item : node) {
                writeCanonical(generator, item, deadline);
            }
            generator.writeEndArray();
        } else {
            generator.writeTree(node);
        }
    }

    /**
     * Holds validated rows and the native continuation until publication completes.
     *
     * <p>A page may contain no selected rows and still have a continuation.
     */
    static final class Page {
        final List<SeaTunnelRow> rows;
        final String next;
        final String digest;

        Page(List<SeaTunnelRow> rows, String next, String digest) {
            this.rows = List.copyOf(rows);
            this.next = next;
            this.digest = digest;
        }
    }
}
