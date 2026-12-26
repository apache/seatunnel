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

package org.apache.seatunnel.connectors.seatunnel.convex;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * Checks native table and index readiness and initializes a narrowly scoped overwrite.
 *
 * <p>Every mutation uses the one root table and its checked index definitions.
 */
final class ConvexTarget {
    private static final String PRIMARY_INDEX = "_fivetran_by_primary_key";
    private static final String SYNCED_INDEX = "_fivetran_by_synced";
    private static final String IMPORT = "api/streaming_import/";
    private static final String INDEX_WORK = "check target indexes";
    private static final String OVERWRITE_WORK = "check overwrite scope";

    private final ConvexSinkOptions options;
    private final ConvexTransport transport;

    ConvexTarget(ConvexSinkOptions options, ConvexTransport transport) {
        this.options = options;
        this.transport = transport;
    }

    /**
     * Completes initialization before any document can be written.
     *
     * <p>Index creation requires exact read-back. A delayed overwrite purge is confined to
     * generations strictly older than the current writer.
     */
    void initialize() throws ConvexReadException, InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(options.setupTimeout);
        Map<String, List<String>> required = new LinkedHashMap<>();
        required.put(PRIMARY_INDEX, options.keys);
        if (options.epoch != null) {
            required.put(SYNCED_INDEX, List.of(ConvexSinkOptions.SYNCED));
        }
        Indexes current = indexes(required, deadline);
        if (options.epoch != null && current.tableExists) {
            checkRows(deadline);
        }
        if (!current.missing.isEmpty()) {
            if (!options.manageIndexes) {
                throw error(INDEX_WORK, "required native index is missing");
            }
            createIndexes(required, current.missing, deadline);
            current = indexes(required, deadline);
        }
        while (!current.ready) {
            if (!current.missing.isEmpty()) {
                throw error(
                        INDEX_WORK, "index setup was acknowledged without its expected indexes");
            }
            long remaining = deadline - System.nanoTime();
            if (remaining <= TimeUnit.MILLISECONDS.toNanos(250L)) {
                throw error(INDEX_WORK, "index readiness deadline exceeded");
            }
            Thread.sleep(250L);
            current = indexes(required, deadline);
        }
        if (options.epoch != null) {
            ObjectNode truncate =
                    ConvexJson.object()
                            .put("tableName", options.table)
                            .put("deleteBefore", Instant.ofEpochMilli(options.epoch).toString())
                            .put("deleteType", "HardDelete");
            mutation(
                    "overwrite target generation",
                    "fivetran_truncate_table",
                    ConvexJson.encode(truncate, OVERWRITE_WORK),
                    deadline);
        }
    }

    void write(String payload) throws ConvexReadException, InterruptedException {
        long deadline =
                System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(options.connection.timeout);
        mutation("write target batch", "apply_fivetran_operations", payload, deadline);
    }

    /**
     * Checks ordered key fields and backfill status before mutation. An existing incompatible index
     * cannot be replaced automatically because another writer may own it.
     */
    private Indexes indexes(Map<String, List<String>> required, long deadline)
            throws ConvexReadException, InterruptedException {
        ObjectNode body =
                ConvexJson.object()
                        .put("path", "_system/frontend/indexes:default")
                        .put("format", "json");
        body.putArray("args").addObject().put("tableName", options.table).putNull("tableNamespace");
        JsonNode root = read(INDEX_WORK, "api/query", body, deadline);
        JsonNode values = root.path("value");
        if (!"success".equals(root.path("status").textValue())
                || !values.isArray() && !values.isNull()) {
            throw error(INDEX_WORK, "expected successful administrative index metadata");
        }
        Set<String> missing = new HashSet<>(required.keySet());
        boolean ready = true;
        for (JsonNode value : values) {
            String name = value.path("name").textValue();
            List<String> expected = required.get(name);
            if (expected == null) {
                continue;
            }
            if (!missing.remove(name)) {
                throw error(INDEX_WORK, "provider returned multiple versions of a required index");
            }
            JsonNode fields = value.path("fields");
            JsonNode staged = value.path("staged");
            String state = value.path("backfill").path("state").textValue();
            if (!matches(fields, expected)
                    || !staged.isBoolean()
                    || staged.booleanValue()
                    || !("done".equals(state)
                            || "backfilling".equals(state)
                            || "backfilled".equals(state))) {
                throw error(
                        INDEX_WORK,
                        "existing required index has an incompatible definition or state");
            }
            ready &= "done".equals(state);
        }
        return new Indexes(missing, !values.isNull(), ready && missing.isEmpty());
    }

    private static boolean matches(JsonNode fields, List<String> expected) {
        if (!fields.isArray()
                || fields.size() != expected.size() + 1
                || !"_creationTime".equals(fields.path(expected.size()).textValue())) {
            return false;
        }
        for (int i = 0; i < expected.size(); i++) {
            if (!expected.get(i).equals(fields.path(i).textValue())) {
                return false;
            }
        }
        return true;
    }

    private void createIndexes(
            Map<String, List<String>> required, Set<String> missing, long deadline)
            throws ConvexReadException, InterruptedException {
        ObjectNode body = ConvexJson.object();
        ArrayNode indexes =
                body.putObject("tableDefinition")
                        .put("tableName", options.table)
                        .putArray("indexes");
        for (Map.Entry<String, List<String>> index : required.entrySet()) {
            if (missing.contains(index.getKey())) {
                ArrayNode fields =
                        indexes.addObject()
                                .put("indexDescriptor", index.getKey())
                                .putArray("fields");
                index.getValue().forEach(fields::add);
            }
        }
        mutation(
                "initialize target indexes",
                "fivetran_create_table",
                ConvexJson.encode(body, INDEX_WORK),
                deadline);
    }

    /**
     * Rejects tables outside the overwrite generation protocol before the destructive call.
     *
     * <p>A single pinned snapshot verifies the complete existing table. Equal-generation records
     * may belong to a recovery of this execution and are preserved.
     */
    private void checkRows(long deadline) throws ConvexReadException, InterruptedException {
        ObjectNode request = ConvexJson.object().put("format", "json");
        request.putObject("selection")
                .put("_other", "excluded")
                .putObject("")
                .put("_other", "excluded")
                .putObject(options.table)
                .put("_other", "included");
        Long snapshot = null;
        Set<String> seen = new HashSet<>();
        for (int page = 0; page < options.validationPages; page++) {
            JsonNode response = read(OVERWRITE_WORK, "api/list_snapshot", request, deadline);
            JsonNode timestamp = response.path("snapshot");
            JsonNode rows = response.path("values");
            JsonNode more = response.path("hasMore");
            if (!timestamp.isIntegralNumber()
                    || !timestamp.canConvertToLong()
                    || timestamp.longValue() < 0
                    || snapshot != null && snapshot.longValue() != timestamp.longValue()
                    || !rows.isArray()
                    || !more.isBoolean()
                    || rows.size() > ConvexSplit.MAX_ROWS) {
                throw error(OVERWRITE_WORK, "invalid or inconsistent target snapshot");
            }
            for (JsonNode row : rows) {
                JsonNode synced = row.path(ConvexSinkOptions.GENERATION).path("synced");
                if (!options.table.equals(row.path("_table").textValue())
                        || !"".equals(row.path("_component").textValue())
                        || !synced.isNumber()
                        || synced.decimalValue().signum() <= 0
                        || synced.decimalValue().stripTrailingZeros().scale() > 0
                        || synced.decimalValue().compareTo(BigDecimal.valueOf(options.epoch)) > 0) {
                    throw error(
                            OVERWRITE_WORK,
                            "target contains an unmanaged document or a newer generation");
                }
            }
            if (!more.booleanValue()) {
                return;
            }
            String cursor = response.path("cursor").textValue();
            if (!ConvexSplit.cursor(cursor) || !seen.add(ConvexConnection.digest(cursor))) {
                throw error(OVERWRITE_WORK, "target snapshot cursor did not advance");
            }
            snapshot = timestamp.longValue();
            request.put("snapshot", snapshot).put("cursor", cursor);
        }
        throw error(OVERWRITE_WORK, "overwrite validation page budget exhausted");
    }

    private JsonNode read(String operation, String route, ObjectNode body, long deadline)
            throws ConvexReadException, InterruptedException {
        long expires =
                Math.min(
                        deadline,
                        System.nanoTime()
                                + TimeUnit.MILLISECONDS.toNanos(options.connection.timeout));
        JsonNode result =
                ConvexJson.decode(
                        transport.read(
                                operation,
                                transport.target().addPathSegments(route).build(),
                                ConvexJson.encode(body, operation),
                                expires),
                        operation);
        ConvexTransport.checkDeadline(operation, expires);
        return result;
    }

    /**
     * Requires a single empty acknowledgement within both the operation and request budgets. A
     * missing acknowledgement leaves the remote outcome unknown and cannot be retried here.
     */
    private void mutation(String operation, String route, String body, long deadline)
            throws ConvexReadException, InterruptedException {
        long expires =
                Math.min(
                        deadline,
                        System.nanoTime()
                                + TimeUnit.MILLISECONDS.toNanos(options.connection.timeout));
        transport.mutate(
                operation,
                transport.target().addPathSegments(IMPORT + route).build(),
                body,
                expires);
    }

    private static ConvexReadException error(String operation, String message) {
        return new ConvexReadException(operation, message);
    }

    /**
     * Captures which required indexes already exist and have been enabled.
     *
     * <p>Missing descriptors are handled separately from those that are still backfilling.
     */
    private static final class Indexes {
        private final Set<String> missing;
        private final boolean tableExists;
        private final boolean ready;

        private Indexes(Set<String> missing, boolean tableExists, boolean ready) {
            this.missing = missing;
            this.tableExists = tableExists;
            this.ready = ready;
        }
    }
}
