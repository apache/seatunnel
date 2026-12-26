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
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.api.table.type.RowKind;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.convex.ConvexSplit.Phase;

import okhttp3.HttpUrl;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Validates an atomic schema, snapshot or delta response against the frozen table selection.
 *
 * <p>The provider's native value and cursor remain precise even beyond the range of JavaScript
 * numbers.
 */
final class ConvexPage {
    final List<SeaTunnelRow> rows;
    final ConvexSplit current;
    final ConvexSplit next;
    final String fingerprint;
    final boolean caughtUp;

    private ConvexPage(
            List<SeaTunnelRow> rows,
            ConvexSplit current,
            ConvexSplit next,
            String fingerprint,
            boolean caughtUp) {
        this.rows = rows;
        this.current = current;
        this.next = next;
        this.fingerprint = fingerprint;
        this.caughtUp = caughtUp;
    }

    /**
     * Processes one full provider page before publication.
     *
     * <p>Snapshot pinning and the page digest are available before the first row is emitted.
     */
    static ConvexPage read(
            ConvexTransport client,
            ConvexSourceOptions config,
            ConvexSplit state,
            String tableId,
            long deadline)
            throws ConvexReadException, InterruptedException {
        Phase phase = state.phase;
        HttpUrl.Builder target = client.target();
        String request = null;
        if (phase == Phase.DISCOVERY) {
            target.addPathSegments("api/json_schemas")
                    .addQueryParameter("deltaSchema", "true")
                    .addQueryParameter("format", "json")
                    .addQueryParameter("byComponent", "true");
        } else {
            target.addPathSegments(
                    phase == Phase.SNAPSHOT ? "api/list_snapshot" : "api/document_deltas");
            request = ConvexJson.encode(selection(state), phase.tag);
        }
        JsonNode root =
                ConvexJson.decode(
                        client.read(phase.tag, target.build(), request, deadline), phase.tag);
        if (!root.isObject() || root.hasNonNull("error")) {
            throw phase.failure("expected a successful JSON object");
        }
        String digest = ConvexJson.fingerprint(root, phase.tag);
        if (state.fingerprint != null && !state.fingerprint.equals(digest)) {
            throw phase.failure("checkpoint page changed before its remaining rows could be read");
        }
        ConvexPage page;
        if (phase == Phase.DISCOVERY) {
            page =
                    new ConvexPage(
                            List.of(),
                            state,
                            state.discovered(config, tables(root, config)),
                            digest,
                            false);
        } else {
            page = values(config, state, root, tableId, digest);
        }
        ConvexTransport.checkDeadline(phase.tag, deadline);
        return page;
    }

    private static ObjectNode selection(ConvexSplit state) {
        ObjectNode request = ConvexJson.object().put("format", "json");
        ObjectNode select = request.putObject("selection").put("_other", "excluded");
        for (ConvexTable table : state.tables) {
            JsonNode existing = select.get(table.component);
            ObjectNode component =
                    existing == null
                            ? select.putObject(table.component).put("_other", "excluded")
                            : (ObjectNode) existing;
            component.putObject(table.table).put("_other", "included");
        }
        if (state.phase == Phase.SNAPSHOT) {
            if (state.timestamp != null) {
                request.put("snapshot", state.timestamp);
            }
            if (state.snapshotCursor != null) {
                request.put("cursor", state.snapshotCursor);
            }
        } else {
            request.put("cursor", state.timestamp);
        }
        return request;
    }

    private static List<ConvexTable> tables(JsonNode root, ConvexSourceOptions config)
            throws ConvexReadException {
        Phase phase = Phase.DISCOVERY;
        List<ConvexTable> selected = new ArrayList<>();
        Set<String> seenComponents = new HashSet<>();
        Set<String> seenNames = new HashSet<>();
        if (root.size() > ConvexSplit.MAX_TABLES) {
            throw phase.failure("too many provider components");
        }
        for (Iterator<Map.Entry<String, JsonNode>> components = root.fields();
                components.hasNext(); ) {
            Map.Entry<String, JsonNode> entry = components.next();
            String component = entry.getKey();
            if (!ConvexSourceOptions.component(component) || !entry.getValue().isObject()) {
                throw phase.failure("invalid component schema mapping");
            }
            if (!config.components.isEmpty() && !config.components.contains(component)) {
                continue;
            }
            seenComponents.add(component);
            for (Iterator<String> names = entry.getValue().fieldNames(); names.hasNext(); ) {
                String name = names.next();
                if (!ConvexConnection.identifier(name)) {
                    throw phase.failure("invalid discovered table name");
                }
                if (!config.tables.isEmpty() && !config.tables.contains(name)) {
                    continue;
                }
                seenNames.add(name);
                selected.add(new ConvexTable(component, name));
                if (selected.size() > ConvexSplit.MAX_TABLES) {
                    throw phase.failure("too many selected Convex tables");
                }
            }
        }
        if (!seenComponents.containsAll(config.components)
                || !seenNames.containsAll(config.tables)) {
            throw phase.failure("configured component or table is not visible to this key");
        }
        Collections.sort(selected);
        return List.copyOf(selected);
    }

    private static ConvexPage values(
            ConvexSourceOptions config,
            ConvexSplit state,
            JsonNode root,
            String tableId,
            String digest)
            throws ConvexReadException {
        Phase phase = state.phase;
        JsonNode items = root.path("values");
        JsonNode more = root.path("hasMore");
        if (!items.isArray() || items.size() > ConvexSplit.MAX_ROWS || !more.isBoolean()) {
            throw phase.failure("invalid or oversized values or hasMore");
        }
        boolean continuation = more.booleanValue();
        ConvexSplit current = state;
        ConvexSplit next;
        long ceiling;
        if (phase == Phase.SNAPSHOT) {
            ceiling = position(root.path("snapshot"), phase, "snapshot timestamp");
            if (state.timestamp != null && state.timestamp != ceiling) {
                throw phase.failure("provider changed the pinned snapshot");
            }
            JsonNode cursor = root.path("cursor");
            if (cursor.isMissingNode()
                    || (!cursor.isNull() && !cursor.isTextual())
                    || continuation && !ConvexSplit.cursor(cursor.textValue())
                    || cursor.isTextual() && !ConvexSplit.cursor(cursor.textValue())) {
                throw phase.failure("invalid opaque snapshot cursor");
            }
            current = state.pinnedSnapshot(ceiling);
            next = state.afterSnapshot(config, ceiling, cursor.textValue(), continuation);
        } else {
            ceiling = position(root.path("cursor"), phase, "exclusive delta cursor");
            if (ceiling < state.timestamp
                    || (continuation || !items.isEmpty()) && ceiling == state.timestamp) {
                throw phase.failure("exclusive delta cursor did not advance");
            }
            next = state.afterDeltas(config, ceiling, continuation);
        }
        Set<ConvexTable> scopes = new HashSet<>(state.tables);
        Set<String> seen = new HashSet<>();
        List<SeaTunnelRow> rows = new ArrayList<>(items.size());
        long last = phase == Phase.DELTAS ? state.timestamp : 0L;
        for (JsonNode item : items) {
            JsonNode component = item.path("_component");
            JsonNode table = item.path("_table");
            if (!item.isObject()
                    || !component.isTextual()
                    || !table.isTextual()
                    || !scopes.contains(
                            new ConvexTable(component.textValue(), table.textValue()))) {
                throw phase.failure("document did not belong to the selected component and table");
            }
            JsonNode id = item.path("_id");
            if (!id.isTextual() || id.textValue().isBlank() || id.textValue().length() > 512) {
                throw phase.failure("invalid native document ID");
            }
            long timestamp = position(item.path("_ts"), phase, "document timestamp");
            if (timestamp > ceiling
                    || (phase == Phase.DELTAS
                            && (timestamp <= state.timestamp || timestamp < last))) {
                throw phase.failure("document timestamp was outside the native cursor boundary");
            }
            last = timestamp;
            String identity =
                    component.textValue()
                            + '\n'
                            + table.textValue()
                            + '\n'
                            + id.textValue()
                            + '\n'
                            + (phase == Phase.SNAPSHOT ? "" : Long.toString(timestamp));
            if (!seen.add(ConvexConnection.digest(identity))) {
                throw phase.failure("duplicate document identity at the current timestamp");
            }
            JsonNode deleted = item.path("_deleted");
            if (phase == Phase.DELTAS && !deleted.isBoolean()
                    || phase == Phase.SNAPSHOT
                            && !deleted.isMissingNode()
                            && (!deleted.isBoolean() || deleted.booleanValue())) {
                throw phase.failure("invalid provider deletion marker");
            }
            SeaTunnelRow row =
                    new SeaTunnelRow(
                            new Object[] {
                                component.textValue(),
                                table.textValue(),
                                id.textValue(),
                                timestamp,
                                phase == Phase.SNAPSHOT
                                        ? "SNAPSHOT"
                                        : deleted.booleanValue() ? "DELETE" : "UPSERT",
                                ConvexJson.encode(item, phase.tag)
                            });
            row.setRowKind(
                    phase == Phase.SNAPSHOT
                            ? RowKind.INSERT
                            : deleted.booleanValue() ? RowKind.DELETE : RowKind.UPDATE_AFTER);
            row.setTableId(tableId);
            rows.add(row);
        }
        return new ConvexPage(rows, current, next, digest, phase == Phase.DELTAS && !continuation);
    }

    private static long position(JsonNode node, Phase phase, String name)
            throws ConvexReadException {
        if (!node.isIntegralNumber() || !node.canConvertToLong() || node.longValue() < 0L) {
            throw phase.failure("invalid " + name);
        }
        return node.longValue();
    }
}
