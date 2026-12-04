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
package org.apache.seatunnel.connectors.seatunnel.docuseal;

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
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

/**
 * Validates each complete native list page before publishing any rows.
 *
 * <p>Update filtering and continuation validation serve separate purposes. IDs control enumeration,
 * while the row timestamp controls inclusion.
 */
final class DocuSealApi {
    private static final ObjectMapper JSON = new ObjectMapper();

    private final DocuSealConfig config;
    private final DocuSealHttp http;

    DocuSealApi(DocuSealConfig config, DocuSealHttp http) {
        this.config = config;
        this.http = http;
    }

    /**
     * Reads one ID page, applies the frozen date window, and fingerprints the full response.
     *
     * <p>The digest includes filtered records and native pagination metadata.
     */
    Page read(DocuSealSplit position, long deadline) throws InterruptedException {
        DocuSealResource resource = config.resources.get(position.resourceIndex);
        if (position.pageCount >= config.maxPages) {
            throw resource.failure("exceeded max_pages_per_resource");
        }
        JsonNode response = http.request(resource, position.afterId, deadline);
        if (response == null || !response.isObject() || response.hasNonNull("error")) {
            throw resource.failure("invalid list response");
        }
        JsonNode records = response.path("data");
        JsonNode pagination = response.path("pagination");
        if (!records.isArray() || !pagination.isObject()) {
            throw resource.failure("expected data array and pagination object");
        }
        if (records.size() > config.pageSize) {
            throw resource.failure("response exceeds page_size");
        }
        JsonNode count = pagination.path("count");
        if (!count.isIntegralNumber()
                || !count.canConvertToInt()
                || count.intValue() != records.size()) {
            throw resource.failure("pagination.count does not match the data array");
        }
        JsonNode cursor = pagination.get("next");
        Long next =
                cursor == null || cursor.isNull() ? null : id(cursor, "pagination.next", resource);

        Long last = position.afterId;
        int direction = position.direction;
        List<SeaTunnelRow> rows = new ArrayList<>(records.size());
        for (JsonNode record : records) {
            http.remaining(deadline);
            long id = id(record.path("id"), "id", resource);
            direction = advance(last, id, direction, resource);
            last = id;
            Instant updated = updatedAt(record, resource);
            if (!updated.isBefore(config.start) && updated.isBefore(position.end)) {
                SeaTunnelRow row =
                        new SeaTunnelRow(
                                new Object[] {
                                    resource.key, id, updated.toString(), record.toString()
                                });
                row.setTableId(TablePath.DEFAULT.getFullName());
                rows.add(row);
            }
        }
        if (next != null) {
            if (records.isEmpty()) {
                direction = advance(last, next, direction, resource);
            } else if (!next.equals(last)) {
                throw resource.failure("continuation does not match the last record ID");
            }
        }

        String digest = fingerprint(response, deadline);
        http.remaining(deadline);
        return new Page(rows, next, direction, digest);
    }

    /**
     * Hashes a deterministic JSON serialization without retaining a second response tree.
     *
     * <p>Object order can vary across requests. Array order and native values remain part of the
     * fingerprint because they affect resumed rows.
     */
    private String fingerprint(JsonNode response, long deadline) throws InterruptedException {
        MessageDigest digest = DocuSealConfig.newDigest();
        try (JsonGenerator generator =
                JSON.getFactory()
                        .createGenerator(
                                new DigestOutputStream(OutputStream.nullOutputStream(), digest))) {
            writeCanonical(generator, response, deadline);
        } catch (IOException ex) {
            throw new DocuSealException("cannot fingerprint the list response");
        }
        return DocuSealConfig.encodeDigest(digest.digest());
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

    private static long id(JsonNode value, String key, DocuSealResource resource) {
        if (!value.isIntegralNumber() || !value.canConvertToLong() || value.longValue() <= 0) {
            throw resource.failure("invalid " + key);
        }
        return value.longValue();
    }

    private static Instant updatedAt(JsonNode record, DocuSealResource resource) {
        JsonNode value = record.path("updated_at");
        if (value.isTextual() && value.textValue().length() <= 64) {
            try {
                return OffsetDateTime.parse(value.textValue()).toInstant();
            } catch (DateTimeParseException ex) {
                throw resource.failure("invalid updated_at");
            }
        }
        throw resource.failure("invalid updated_at");
    }

    private static int advance(
            Long previous, long current, int direction, DocuSealResource resource) {
        if (previous == null) {
            return direction;
        }
        int step = Long.compare(current, previous);
        if (step == 0) {
            throw resource.failure("record or cursor ID did not advance strictly");
        }
        if (direction != 0 && direction != step) {
            throw resource.failure("record or cursor ID did not advance consistently");
        }
        return step;
    }

    /**
     * Holds validated rows and the native continuation until publication completes.
     *
     * <p>A page may contain no selected rows and still have a continuation.
     */
    static final class Page {
        final List<SeaTunnelRow> rows;
        final Long next;
        final int direction;
        final String digest;

        Page(List<SeaTunnelRow> rows, Long next, int direction, String digest) {
            this.rows = List.copyOf(rows);
            this.next = next;
            this.direction = direction;
            this.digest = digest;
        }
    }
}
