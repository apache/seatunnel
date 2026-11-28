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
package org.apache.seatunnel.connectors.seatunnel.clockify;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;

import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Validates one native Clockify array and prepares its successor state.
 *
 * <p>Workspace, parent and status checks run on the complete response before publication.
 */
final class ClockifyPage {
    final List<SeaTunnelRow> rows;
    final ClockifySplit next;
    final String fingerprint;

    private ClockifyPage(List<SeaTunnelRow> rows, ClockifySplit next, String fingerprint) {
        this.rows = rows;
        this.next = next;
        this.fingerprint = fingerprint;
    }

    /**
     * Reads a page in the active outer or child scope.
     *
     * <p>Parent identities are discovered even if the outer collection itself is unselected.
     */
    static ClockifyPage read(
            ClockifyTransport transport,
            ClockifyConfig config,
            ClockifySplit state,
            String table,
            long deadline)
            throws ClockifyReadException, InterruptedException {
        ClockifyResource resource = state.resource(config);
        ClockifyTransport.PageResponse response = transport.get(resource, state, deadline);
        String fingerprint = ClockifyConfig.fingerprint(response.body, response.lastPage);
        if (state.published > 0 && !fingerprint.equals(state.fingerprint)) {
            throw resource.failure("provider page changed since checkpoint");
        }
        JsonNode raw = ClockifyJson.array(response.body, resource.id);
        if (raw.size() > config.pageSize) {
            throw resource.failure("response exceeds page_size");
        }
        List<SeaTunnelRow> output = new ArrayList<>();
        List<String> discovered = new ArrayList<>();
        Set<String> identities = new HashSet<>();
        String parent = state.parent();
        boolean discover = resource.child(config) != null;
        boolean emit = config.resources.contains(resource);
        for (JsonNode row : raw) {
            ClockifyTransport.checkDeadline(resource, deadline);
            if (!row.isObject()) {
                throw resource.failure("expected a provider record object");
            }
            String id = row.path("id").textValue();
            if (!ClockifyConfig.isId(id)) {
                throw resource.failure("invalid or missing provider record ID");
            }
            String identity = ClockifyConfig.digest(id);
            if (!identities.add(identity) || state.priorIds().contains(identity)) {
                throw resource.failure("record identity repeated within or across adjacent pages");
            }
            resource.validateScope(row, config.workspace, parent);
            if (!resource.matches(row, state)) {
                continue;
            }
            if (discover) {
                discovered.add(id);
            }
            if (emit) {
                SeaTunnelRow value =
                        new SeaTunnelRow(
                                new Object[] {
                                    resource.id,
                                    id,
                                    config.workspace,
                                    parent,
                                    ClockifyJson.record(row, resource)
                                });
                value.setTableId(table);
                output.add(value);
            }
        }
        if (state.published > output.size()) {
            throw resource.failure("checkpoint row offset exceeds the response length");
        }
        // Missing Last-Page is only terminal when the underlying native array is empty.
        boolean more = response.lastPage == null ? !raw.isEmpty() : !response.lastPage;
        ClockifySplit next = state.after(config, resource, more, identities, discovered);
        ClockifyTransport.checkDeadline(resource, deadline);
        return new ClockifyPage(output, next, fingerprint);
    }
}
