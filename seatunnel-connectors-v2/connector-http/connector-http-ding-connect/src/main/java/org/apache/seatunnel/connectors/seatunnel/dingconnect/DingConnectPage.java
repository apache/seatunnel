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
package org.apache.seatunnel.connectors.seatunnel.dingconnect;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;

import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import lombok.extern.slf4j.Slf4j;
import okhttp3.HttpUrl;

import java.time.DateTimeException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

/**
 * Validates a complete unpaged provider result before any rows reach the collector.
 *
 * <p>Promotions are filtered after fingerprinting the original array to detect changes to discarded
 * items on recovery.
 */
@Slf4j
final class DingConnectPage {
    static final int MAX_ROWS = 50000;

    final List<SeaTunnelRow> rows;
    final String fingerprint;
    final DingConnectSplit next;

    private DingConnectPage(List<SeaTunnelRow> rows, String fingerprint, DingConnectSplit next) {
        this.rows = rows;
        this.fingerprint = fingerprint;
        this.next = next;
    }

    static DingConnectPage read(
            DingConnectTransport http,
            DingConnectConfig options,
            DingConnectSplit state,
            String tableId,
            long deadline)
            throws DingConnectReadException, InterruptedException {
        DingConnectResource resource = state.resource(options);
        HttpUrl request = http.target(resource);
        JsonNode root = DingConnectJson.root(http.get(resource, request, deadline), resource);
        JsonNode code = root.path("ResultCode");
        if (!code.isIntegralNumber() || !code.canConvertToInt()) {
            throw resource.failure("expected an integer ResultCode");
        }
        int result = code.intValue();
        if (result != 1 && result != 2) {
            throw resource.failure("provider did not return a successful ResultCode");
        }
        JsonNode items = root.path("Items");
        if (!items.isArray()) {
            throw resource.failure("expected an Items array");
        }
        if (items.size() > MAX_ROWS) {
            throw resource.failure("Items exceeds the 50000 row limit");
        }
        String fingerprint = DingConnectJson.fingerprint(items, resource);
        if (state.fingerprint != null && !state.fingerprint.equals(fingerprint)) {
            throw resource.failure("replayed catalog Items have changed");
        }

        List<SeaTunnelRow> rows = new ArrayList<>(items.size());
        for (JsonNode item : items) {
            DingConnectTransport.checkDeadline(resource, deadline);
            if (!item.isObject()) {
                throw resource.failure("Items contains a non-object record");
            }
            Instant expiration =
                    resource == DingConnectResource.PROMOTIONS ? expiration(item, resource) : null;
            if (expiration != null
                    && (expiration.isBefore(options.windowStart)
                            || expiration.isAfter(state.windowEnd))) {
                continue;
            }
            SeaTunnelRow row =
                    new SeaTunnelRow(
                            new Object[] {
                                resource.resource,
                                resource.identity(item),
                                expiration == null ? null : expiration.toString(),
                                DingConnectJson.record(item, resource)
                            });
            row.setTableId(tableId);
            rows.add(row);
        }
        if (state.published > 0 && state.published >= rows.size()) {
            throw resource.failure("invalid checkpoint row offset");
        }
        DingConnectTransport.checkDeadline(resource, deadline);
        if (result == 2) {
            // Provider warning details can contain partner-specific data.
            log.warn(
                    "DingConnect {} returned ResultCode 2 (success with warning)",
                    resource.resource);
        }
        return new DingConnectPage(rows, fingerprint, state.advance());
    }

    private static Instant expiration(JsonNode item, DingConnectResource resource)
            throws DingConnectReadException {
        try {
            return DingConnectConfig.parseInstant(item.path("EndUtc").textValue());
        } catch (DateTimeException failure) {
            throw resource.failure("promotion EndUtc must be a valid RFC3339 instant");
        }
    }
}
