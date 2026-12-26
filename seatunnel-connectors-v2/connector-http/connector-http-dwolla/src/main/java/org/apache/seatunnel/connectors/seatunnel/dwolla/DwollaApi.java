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
package org.apache.seatunnel.connectors.seatunnel.dwolla;

import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonGenerator;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;

import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.dwolla.DwollaPagination.Continuation;

import java.io.IOException;
import java.io.OutputStream;
import java.security.DigestOutputStream;
import java.security.MessageDigest;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Validates complete HAL pages before emitting rows or dispatching funding-source children.
 *
 * <p>The native creation window filters dated rows, while parent traversal remains unfiltered.
 */
final class DwollaApi {
    private static final ObjectMapper JSON = new ObjectMapper();

    private final DwollaConfig config;
    private final DwollaHttp http;

    DwollaApi(DwollaConfig config, DwollaHttp http) {
        this.config = config;
        this.http = http;
    }

    /**
     * Reads one native page, validates all records, and fingerprints its complete HAL envelope.
     *
     * <p>Hidden customers are used only for their identities. Their creation time never filters
     * which funding sources can be reached.
     */
    Page read(
            DwollaResource resource,
            long offset,
            int limit,
            int pageCount,
            String customer,
            boolean parentLookup,
            Instant end,
            long deadline)
            throws InterruptedException {
        if (pageCount >= config.maxPages) {
            throw resource.failure("exceeded max_pages_per_resource");
        }
        String path = resource.path(customer);
        String target = DwollaPagination.target(resource, config, path, offset, limit);
        JsonNode response = http.request(resource, target, deadline);
        if (!response.isObject()
                || response.hasNonNull("code")
                || response.hasNonNull("error")
                || response.hasNonNull("errors")) {
            throw resource.failure("invalid HAL response or provider error");
        }
        JsonNode total = response.path("total");
        if (!total.isMissingNode()
                && (!total.isIntegralNumber()
                        || !total.canConvertToLong()
                        || total.longValue() < 0)) {
            throw resource.failure("invalid HAL total");
        }
        JsonNode embedded = response.path("_embedded");
        JsonNode records = embedded.path(resource.embedded);
        boolean emptyWithoutEmbedding =
                records.isMissingNode()
                        && total.isIntegralNumber()
                        && total.longValue() == 0
                        && (embedded.isMissingNode() || embedded.isObject());
        if (!records.isArray() && !emptyWithoutEmbedding) {
            throw resource.failure("invalid HAL embedding for resource");
        }
        int requestedLimit = resource.pageable ? config.pageSize : limit;
        if (records.size() > config.maxRows
                || requestedLimit > 0 && records.size() > requestedLimit) {
            throw resource.failure("response exceeds its row or page size limit");
        }
        Continuation next =
                DwollaPagination.next(resource, config, path, offset, requestedLimit, response);

        List<SeaTunnelRow> rows = new ArrayList<>(records.size());
        Set<String> ids = new HashSet<>();
        for (JsonNode record : records) {
            http.remaining(deadline);
            String id = id(record, resource);
            if (!ids.add(id)) {
                throw resource.failure("duplicate ID in one page");
            }
            Instant created = resource.dated && !parentLookup ? createdAt(record, resource) : null;
            if (resource == DwollaResource.FUNDING_SOURCES) {
                DwollaPagination.verifyCustomer(config, customer, record.path("_links"));
            }
            if (created == null || !created.isBefore(config.start) && created.isBefore(end)) {
                SeaTunnelRow row =
                        new SeaTunnelRow(
                                new Object[] {
                                    resource.key,
                                    id,
                                    customer,
                                    created == null ? null : created.toString(),
                                    record.toString()
                                });
                row.setTableId(TablePath.DEFAULT.getFullName());
                rows.add(row);
            }
        }
        String digest = fingerprint(response, deadline);
        http.remaining(deadline);
        return new Page(rows, next, digest);
    }

    private static String id(JsonNode record, DwollaResource resource) {
        JsonNode value = record.path("id");
        if (!value.isTextual()
                || value.textValue().isBlank()
                || value.textValue().length() > 2048
                || resource == DwollaResource.CUSTOMERS
                        && !DwollaResource.validCustomer(value.textValue())) {
            throw resource.failure("invalid id");
        }
        return value.textValue();
    }

    private static Instant createdAt(JsonNode record, DwollaResource resource) {
        JsonNode value = record.path("created");
        if (value.isTextual() && value.textValue().length() <= 64) {
            try {
                return OffsetDateTime.parse(value.textValue()).toInstant();
            } catch (DateTimeParseException ex) {
                throw resource.failure("invalid created");
            }
        }
        throw resource.failure("invalid created");
    }

    /**
     * Hashes a deterministic JSON serialization without retaining a second response tree.
     *
     * <p>Object order can vary across requests. Array order and native values remain part of the
     * fingerprint because they affect resumed rows.
     */
    private String fingerprint(JsonNode response, long deadline) throws InterruptedException {
        MessageDigest digest = DwollaConfig.newDigest();
        try (JsonGenerator generator =
                JSON.getFactory()
                        .createGenerator(
                                new DigestOutputStream(OutputStream.nullOutputStream(), digest))) {
            writeCanonical(generator, response, deadline);
        } catch (IOException ex) {
            throw new DwollaException("cannot fingerprint the list response");
        }
        return DwollaConfig.encodeDigest(digest.digest());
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
        final Continuation next;
        final String digest;

        Page(List<SeaTunnelRow> rows, Continuation next, String digest) {
            this.rows = List.copyOf(rows);
            this.next = next;
            this.digest = digest;
        }
    }
}
