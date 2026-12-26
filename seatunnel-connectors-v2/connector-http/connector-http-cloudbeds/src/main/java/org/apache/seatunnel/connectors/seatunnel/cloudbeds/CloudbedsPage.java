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
package org.apache.seatunnel.connectors.seatunnel.cloudbeds;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;

import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Validates one Cloudbeds page with its resource-native shape before publication.
 *
 * <p>Room block pages keep their native property container; guest dictionary identity comes from
 * the provider key, and monetary records retain their full native object.
 */
final class CloudbedsPage {
    static final int MAX_UNPAGED_ROWS = 20000;

    final List<SeaTunnelRow> rows;
    final CloudbedsSplit next;
    final String fingerprint;

    private CloudbedsPage(List<SeaTunnelRow> rows, CloudbedsSplit next, String fingerprint) {
        this.rows = rows;
        this.next = next;
        this.fingerprint = fingerprint;
    }

    /**
     * Reads, validates and fingerprints one complete native response.
     *
     * <p>The returned successor is tentative until the reader finishes publishing the page.
     */
    static CloudbedsPage read(
            CloudbedsTransport transport,
            CloudbedsConfig config,
            CloudbedsSplit position,
            String table,
            long deadline)
            throws CloudbedsReadException, InterruptedException {
        CloudbedsResource resource = config.resources.get(position.resourceIndex);
        byte[] bytes = transport.get(resource, position, deadline);
        String digest = CloudbedsConfig.digest(bytes);
        if (position.published > 0 && !digest.equals(position.fingerprint)) {
            throw resource.failure("provider page changed since checkpoint");
        }
        JsonNode root = CloudbedsJson.object(bytes, resource.id);
        boolean accounting = resource == CloudbedsResource.TRANSACTIONS;
        if (!accounting
                && (!root.path("success").isBoolean() || !root.path("success").booleanValue())) {
            throw resource.failure("provider did not confirm success");
        }
        JsonNode data = root.path(accounting ? "transactions" : "data");
        CloudbedsResource.Pagination mode = resource.pagination(config);
        int limit =
                accounting
                        ? config.transactionLimit
                        : mode == CloudbedsResource.Pagination.COMPLETE
                                ? MAX_UNPAGED_ROWS
                                : config.pageSize;
        JsonNode entries = entries(data, resource, limit);
        int count = entries.size();
        String cursor = null;
        long total = -1;
        long seen = position.consumed + count;
        boolean more = false;
        if (mode == CloudbedsResource.Pagination.NUMBERED) {
            resultCount(root, resource, count);
            total = nonnegative(root.path("total"), resource, "total");
            if ((position.total >= 0 && total != position.total)
                    || seen > total
                    || (count == 0 && seen < total)) {
                throw resource.failure("inconsistent numbered page total or premature empty page");
            }
            more = seen < total;
        } else if (mode == CloudbedsResource.Pagination.CURSOR) {
            if (!accounting && root.has("count")) {
                resultCount(root, resource, count);
            }
            cursor = continuation(root, resource);
            more = cursor != null;
        }
        Set<String> ids = new HashSet<>();
        List<SeaTunnelRow> output = new ArrayList<>();
        String property = position.property(config);
        if (resource == CloudbedsResource.GUESTS) {
            appendGuests(output, ids, entries, property, table, resource, position, deadline);
        } else if (resource == CloudbedsResource.ROOMS) {
            for (JsonNode block : entries) {
                CloudbedsTransport.checkDeadline(resource, deadline);
                remember(id(block, "roomBlockID", resource), ids, position, resource);
            }
            append(
                    output,
                    data,
                    id(data, "propertyID", resource),
                    property,
                    table,
                    resource,
                    position);
        } else {
            for (JsonNode record : entries) {
                CloudbedsTransport.checkDeadline(resource, deadline);
                String id = id(record, resource.identity, resource);
                remember(id, ids, position, resource);
                if (accounting) {
                    verifyTransactionTime(record, config, resource);
                }
                append(output, record, id, property, table, resource, position);
            }
        }
        if (position.published > output.size()) {
            throw resource.failure("checkpoint row offset exceeds the response length");
        }
        CloudbedsSplit next = position.after(config, resource, more, total, seen, cursor, ids);
        CloudbedsTransport.checkDeadline(resource, deadline);
        return new CloudbedsPage(output, next, digest);
    }

    private static JsonNode entries(JsonNode data, CloudbedsResource resource, int limit)
            throws CloudbedsReadException {
        JsonNode values = resource == CloudbedsResource.ROOMS ? data.path("roomBlocks") : data;
        boolean kind = resource == CloudbedsResource.GUESTS ? values.isObject() : values.isArray();
        if (!kind || values.size() > limit) {
            throw resource.failure("invalid native response shape or page size");
        }
        return values;
    }

    private static void resultCount(JsonNode root, CloudbedsResource resource, int actual)
            throws CloudbedsReadException {
        long declared = nonnegative(root.path("count"), resource, "count");
        if (declared != actual) {
            throw resource.failure("provider count does not match page contents");
        }
    }

    private static long nonnegative(JsonNode node, CloudbedsResource resource, String name)
            throws CloudbedsReadException {
        if (!node.isIntegralNumber() || !node.canConvertToLong() || node.longValue() < 0) {
            throw resource.failure("invalid or missing " + name);
        }
        return node.longValue();
    }

    private static String continuation(JsonNode page, CloudbedsResource resource)
            throws CloudbedsReadException {
        JsonNode token = page.path("nextPageToken");
        if (token.isNull() || token.isMissingNode() && resource == CloudbedsResource.TRANSACTIONS) {
            return null;
        }
        String value = token.textValue();
        if (value == null
                || value.isBlank()
                || value.length() > 4096
                || value.codePoints().anyMatch(CloudbedsConfig::unsafeCharacter)
                || resource == CloudbedsResource.GUESTS && "start".equals(value)) {
            throw resource.failure("invalid or missing native nextPageToken");
        }
        return value;
    }

    private static void appendGuests(
            List<SeaTunnelRow> result,
            Set<String> ids,
            JsonNode guests,
            String property,
            String table,
            CloudbedsResource resource,
            CloudbedsSplit position,
            long deadline)
            throws CloudbedsReadException {
        Iterator<Map.Entry<String, JsonNode>> entries = guests.fields();
        while (entries.hasNext()) {
            CloudbedsTransport.checkDeadline(resource, deadline);
            Map.Entry<String, JsonNode> entry = entries.next();
            String key = checkedId(entry.getKey(), resource);
            JsonNode value = entry.getValue();
            if (value.hasNonNull("guestID") && !key.equals(value.get("guestID").textValue())) {
                throw resource.failure("dict key does not match guestID");
            }
            remember(key, ids, position, resource);
            append(result, value, key, property, table, resource, position);
        }
    }

    private static void append(
            List<SeaTunnelRow> result,
            JsonNode record,
            String id,
            String property,
            String table,
            CloudbedsResource resource,
            CloudbedsSplit position)
            throws CloudbedsReadException {
        if (!record.isObject()) {
            throw resource.failure("expected a provider record object");
        }
        String key = resource == CloudbedsResource.TRANSACTIONS ? "propertyId" : "propertyID";
        String actual = record.hasNonNull(key) ? record.get(key).asText() : null;
        if (actual != null
                && (!CloudbedsConfig.isProperty(actual)
                        || property != null && !property.equals(actual))) {
            throw resource.failure("record property does not match the read scope");
        }
        SeaTunnelRow row =
                new SeaTunnelRow(
                        new Object[] {
                            resource.id,
                            id,
                            property == null ? actual : property,
                            position.page,
                            CloudbedsJson.record(record, resource)
                        });
        row.setTableId(table);
        result.add(row);
    }

    private static void remember(
            String id, Set<String> ids, CloudbedsSplit state, CloudbedsResource resource)
            throws CloudbedsReadException {
        String key = CloudbedsConfig.digest(id);
        if (!ids.add(key) || state.previousIds.contains(key)) {
            throw resource.failure("record identity repeated within or across adjacent pages");
        }
    }

    private static String id(JsonNode record, String key, CloudbedsResource resource)
            throws CloudbedsReadException {
        if (!record.isObject()) {
            throw resource.failure("expected a provider record object");
        }
        return checkedId(record.path(key).textValue(), resource);
    }

    private static String checkedId(String value, CloudbedsResource resource)
            throws CloudbedsReadException {
        if (value == null
                || value.isBlank()
                || value.length() > 512
                || value.codePoints().anyMatch(CloudbedsConfig::unsafeCharacter)) {
            throw resource.failure("invalid or missing provider record identity");
        }
        return value;
    }

    private static void verifyTransactionTime(
            JsonNode record, CloudbedsConfig config, CloudbedsResource resource)
            throws CloudbedsReadException {
        Instant time = CloudbedsConfig.instant(record.path("transactionDatetime").textValue());
        if (time == null
                || time.isBefore(config.transactionStart)
                || !time.isBefore(config.transactionEnd)) {
            throw resource.failure(
                    "posted transaction time is missing or outside the selected window");
        }
    }
}
