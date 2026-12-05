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
package org.apache.seatunnel.connectors.seatunnel.dbt;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;

import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import okhttp3.HttpUrl;

import java.util.ArrayList;
import java.util.List;

/**
 * Validates account identity, pagination metadata and ordered records before publication.
 *
 * <p>An offset scan is advanced only after the complete validated page is committed.
 */
final class DbtCloudPage {
    final List<SeaTunnelRow> rows;
    final String fingerprint;
    final DbtCloudSplit next;

    private DbtCloudPage(List<SeaTunnelRow> rows, String fingerprint, DbtCloudSplit next) {
        this.rows = rows;
        this.fingerprint = fingerprint;
        this.next = next;
    }

    static DbtCloudPage read(
            DbtCloudTransport http,
            DbtCloudConfig options,
            DbtCloudSplit state,
            DbtCloudResource resource,
            String tableId,
            long deadline)
            throws DbtCloudReadException, InterruptedException {
        HttpUrl request =
                http.target()
                        .addPathSegment(resource.version)
                        .addPathSegment("accounts")
                        .addPathSegment(options.accountId)
                        .addPathSegment(resource.resource)
                        .addPathSegment("")
                        .addQueryParameter("limit", Integer.toString(options.pageSize))
                        .addQueryParameter("offset", Long.toString(state.offset))
                        .addQueryParameter("order_by", "id")
                        .build();
        JsonNode root = DbtCloudJson.root(http.get(resource, request, deadline), resource);
        JsonNode status = root.path("status");
        JsonNode code = status.path("code");
        if (!status.path("is_success").booleanValue()
                || (!code.isMissingNode()
                        && (!code.isIntegralNumber()
                                || !code.canConvertToInt()
                                || code.intValue() != 200))) {
            throw resource.failure("invalid or unsuccessful provider status");
        }
        JsonNode data = root.path("data");
        JsonNode paging = root.path("extra").path("pagination");
        long count = numeric(paging.path("count"), resource);
        long total = numeric(paging.path("total_count"), resource);
        if (!data.isArray() || data.size() != count || count > options.pageSize) {
            throw resource.failure(
                    "page count differs from the returned rows or exceeds page_size");
        }
        if (state.total >= 0 && state.total != total) {
            throw resource.failure("provider total_count changed during offset traversal");
        }
        long nextOffset = state.offset + count;
        if (nextOffset > total || (count == 0 && state.offset < total)) {
            throw resource.failure("provider pagination made no valid progress");
        }
        String fingerprint = DbtCloudJson.fingerprint(root, resource);
        if (state.fingerprint != null
                && (!state.fingerprint.equals(fingerprint) || state.published >= count)) {
            throw resource.failure("replayed dbt Cloud page has changed");
        }

        long lastId = state.afterId;
        List<SeaTunnelRow> rows = new ArrayList<>(data.size());
        for (JsonNode item : data) {
            JsonNode id = item.path("id");
            if (!item.isObject()
                    || !id.isIntegralNumber()
                    || !id.canConvertToLong()
                    || id.longValue() <= lastId) {
                throw resource.failure(
                        "native IDs are invalid, repeated or out of ascending order");
            }
            JsonNode account = item.path("account_id");
            if (!account.isMissingNode()
                    && (!account.isIntegralNumber()
                            || !options.accountId.equals(account.asText()))) {
                throw resource.failure("record account_id differs from the requested account");
            }
            lastId = id.longValue();
            SeaTunnelRow row =
                    new SeaTunnelRow(
                            new Object[] {
                                resource.resource,
                                id.asText(),
                                options.accountId,
                                DbtCloudJson.record(item, resource)
                            });
            row.setTableId(tableId);
            rows.add(row);
        }
        DbtCloudTransport.checkDeadline(resource, deadline);
        return new DbtCloudPage(rows, fingerprint, state.advance(nextOffset, total, lastId));
    }

    private static long numeric(JsonNode value, DbtCloudResource resource)
            throws DbtCloudReadException {
        if (!value.isIntegralNumber() || !value.canConvertToLong() || value.longValue() < 0L) {
            throw resource.failure("invalid native pagination count or total_count");
        }
        return value.longValue();
    }
}
