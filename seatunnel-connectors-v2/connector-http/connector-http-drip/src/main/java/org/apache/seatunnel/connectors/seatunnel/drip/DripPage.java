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
package org.apache.seatunnel.connectors.seatunnel.drip;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;

import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Reads one native Drip response, validates its scope and produces the next safe page position.
 *
 * <p>No rows are published before all identities, paging metadata and replay state agree.
 */
final class DripPage {
    static final int MAX_ROWS = 50000;

    final List<SeaTunnelRow> rows;
    final String fingerprint;
    final DripSplit next;

    private DripPage(List<SeaTunnelRow> rows, String fingerprint, DripSplit next) {
        this.rows = rows;
        this.fingerprint = fingerprint;
        this.next = next;
    }

    static DripPage read(
            DripTransport http, DripConfig config, DripSplit state, String tableId, long deadline)
            throws DripReadException, InterruptedException {
        DripResource resource = state.resource(config);
        String account = state.account(config);
        JsonNode root = DripJson.root(http.get(resource, account, state.position.page, deadline));
        JsonNode items = root.path(resource.envelope);
        int maximum =
                resource == DripResource.ACCOUNTS
                        ? DripSplit.MAX_ACCOUNTS
                        : resource.paged ? resource.effectiveSize(config.pageSize) : MAX_ROWS;
        if (!items.isArray() || items.size() > maximum) {
            throw resource.failure("invalid native array or response row limit exceeded");
        }
        JsonNode meta = root.path("meta");
        if (!resource.paged
                && meta.path("total_pages").isIntegralNumber()
                && meta.path("total_pages").bigIntegerValue().compareTo(BigInteger.ONE) > 0) {
            throw resource.failure("unexpected continuation on an unpaged Drip resource");
        }
        if (resource == DripResource.USERS && items.size() > 1) {
            throw resource.failure("authenticated user response contains multiple users");
        }
        String fingerprint = DripJson.fingerprint(root);
        if (state.position.fingerprint != null && !state.position.fingerprint.equals(fingerprint)) {
            throw resource.failure("replayed Drip response has changed");
        }

        Set<String> seen = new HashSet<>();
        Set<String> previous = new HashSet<>(state.position.previousKeys);
        List<String> pageKeys = new ArrayList<>();
        List<String> discoveredAccounts = new ArrayList<>();
        List<SeaTunnelRow> rows = new ArrayList<>(items.size());
        for (JsonNode item : items) {
            DripTransport.checkDeadline(resource, deadline);
            String id = resource.recordId(item);
            if (!seen.add(id)) {
                throw resource.failure("duplicate record identifier in response");
            }
            if (resource.paged) {
                String key = DripConfig.digest(id);
                if (previous.contains(key)) {
                    throw resource.failure("record overlaps the preceding page");
                }
                pageKeys.add(key);
            }
            verifyAccount(resource, account, item);
            if (resource == DripResource.ACCOUNTS) {
                discoveredAccounts.add(id);
                if (!config.emitAccounts) {
                    continue;
                }
            }
            SeaTunnelRow row =
                    new SeaTunnelRow(
                            new Object[] {
                                resource.resource,
                                resource == DripResource.ACCOUNTS ? id : account,
                                id,
                                DripJson.record(item)
                            });
            row.setTableId(tableId);
            rows.add(row);
        }
        if (state.position.published > 0 && state.position.published >= rows.size()) {
            throw resource.failure("invalid checkpoint row offset");
        }
        DripSplit next =
                resource.paged
                        ? advancePage(config, resource, state, meta, items.size(), pageKeys)
                        : state.advance(config, discoveredAccounts);
        DripTransport.checkDeadline(resource, deadline);
        return new DripPage(rows, fingerprint, next);
    }

    private static void verifyAccount(DripResource resource, String account, JsonNode item)
            throws DripReadException {
        if (account != null && item.isObject()) {
            JsonNode echoed = item.path("links").path("account");
            if (!echoed.isMissingNode()
                    && !echoed.isNull()
                    && (!echoed.isTextual() || !account.equals(echoed.textValue()))) {
                throw resource.failure("record belongs to a different or invalid account");
            }
        }
    }

    private static DripSplit advancePage(
            DripConfig config,
            DripResource resource,
            DripSplit state,
            JsonNode meta,
            int count,
            List<String> keys)
            throws DripReadException {
        int page = state.position.page;
        long suppliedPage = number(meta.path("page"), resource);
        long suppliedCount = number(meta.path("count"), resource);
        long totalPages = number(meta.path("total_pages"), resource);
        long total = number(meta.path("total_count"), resource);
        boolean empty = page == 1 && count == 0 && total == 0 && totalPages <= 1;
        if (suppliedPage != page
                || suppliedCount != count
                || totalPages > config.maxRequests
                || (!empty && (totalPages < page || count == 0 || total == 0))) {
            throw resource.failure("inconsistent Drip pagination metadata");
        }
        DripSplit.Position position = state.position;
        if (position.expectedRows >= 0
                && (position.expectedRows != total || position.expectedPages != totalPages)) {
            throw resource.failure("Drip pagination totals changed during the scan");
        }
        long seen = position.rowsBefore + count;
        boolean terminal = empty || page == totalPages;
        if (seen > total || (terminal && seen != total) || (!terminal && seen == total)) {
            throw resource.failure("page row count does not match the declared total");
        }
        return terminal
                ? state.advance(config, List.of())
                : state.nextPage(seen, total, (int) totalPages, keys);
    }

    private static long number(JsonNode node, DripResource resource) throws DripReadException {
        if (!node.isIntegralNumber() || !node.canConvertToLong() || node.longValue() < 0L) {
            throw resource.failure("expected a nonnegative integral paging value");
        }
        return node.longValue();
    }
}
