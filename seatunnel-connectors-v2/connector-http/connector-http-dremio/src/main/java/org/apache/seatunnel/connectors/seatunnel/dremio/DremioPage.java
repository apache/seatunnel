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
package org.apache.seatunnel.connectors.seatunnel.dremio;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;

import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Validates and projects every top-level catalog entity before exposing any response rows.
 *
 * <p>The full ordered array is fingerprinted independently of JSON object field order.
 */
final class DremioPage {
    static final int MAX_ROWS = 50000;

    final List<SeaTunnelRow> rows;
    final String fingerprint;
    final DremioSplit next;

    private DremioPage(List<SeaTunnelRow> rows, String fingerprint, DremioSplit next) {
        this.rows = rows;
        this.fingerprint = fingerprint;
        this.next = next;
    }

    static DremioPage read(
            DremioTransport http,
            DremioConfig options,
            DremioSplit state,
            String tableId,
            long deadline)
            throws DremioReadException, InterruptedException {
        JsonNode root = DremioJson.root(http.get(deadline));
        if (root.hasNonNull("nextPageToken")) {
            throw new DremioReadException("unexpected pagination for the root catalog");
        }
        JsonNode data = root.path("data");
        if (!data.isArray()) {
            throw new DremioReadException("expected a catalog data array");
        }
        if (data.size() > MAX_ROWS) {
            throw new DremioReadException("catalog data exceeds the 50000 row limit");
        }
        String fingerprint = DremioJson.fingerprint(data);
        if (state.fingerprint != null && !state.fingerprint.equals(fingerprint)) {
            throw new DremioReadException("replayed catalog data has changed");
        }
        if (state.published > 0 && state.published >= data.size()) {
            throw new DremioReadException("invalid checkpoint row offset");
        }
        Set<String> seen = new HashSet<>();
        List<SeaTunnelRow> rows = new ArrayList<>(data.size());
        for (JsonNode item : data) {
            DremioTransport.checkDeadline(deadline);
            if (!item.isObject()) {
                throw new DremioReadException("catalog data contains a non-object entity");
            }
            String id = text(item, "id", true);
            if (!seen.add(id)) {
                throw new DremioReadException("duplicate catalog entity ID");
            }
            SeaTunnelRow row =
                    new SeaTunnelRow(
                            new Object[] {
                                id,
                                path(item.path("path")),
                                text(item, "type", true),
                                text(item, "containerType", false),
                                text(item, "tag", false),
                                text(item, "createdAt", false),
                                options.projectId,
                                DremioJson.record(item)
                            });
            row.setTableId(tableId);
            rows.add(row);
        }
        DremioTransport.checkDeadline(deadline);
        return new DremioPage(rows, fingerprint, state.advance());
    }

    private static String[] path(JsonNode value) throws DremioReadException {
        if (!value.isArray() || value.isEmpty()) {
            throw new DremioReadException("catalog path must be a nonempty array of text segments");
        }
        String[] segments = new String[value.size()];
        for (int i = 0; i < segments.length; i++) {
            JsonNode segment = value.get(i);
            if (!segment.isTextual() || segment.textValue().isEmpty()) {
                throw new DremioReadException("catalog path contains an invalid text segment");
            }
            segments[i] = segment.textValue();
        }
        return segments;
    }

    private static String text(JsonNode item, String field, boolean required)
            throws DremioReadException {
        JsonNode value = item.path(field);
        if (!required && (value.isMissingNode() || value.isNull())) {
            return null;
        }
        if (!value.isTextual() || (required && value.textValue().isBlank())) {
            throw new DremioReadException("catalog entity has an invalid " + field);
        }
        return value.textValue();
    }
}
