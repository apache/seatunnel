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

package org.apache.seatunnel.connectors.seatunnel.customerio;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.connectors.seatunnel.customerio.CustomerIOJson.Failure;
import org.apache.seatunnel.connectors.seatunnel.customerio.CustomerIOJson.Item;
import org.apache.seatunnel.connectors.seatunnel.customerio.CustomerIOSource.Position;
import org.apache.seatunnel.connectors.seatunnel.customerio.CustomerIOSource.Split;

import java.io.IOException;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Constructs fixed-origin App API requests and validates results before publication.
 *
 * <p>Partition and cursor values can only populate fields on a connector-defined path.
 */
final class CustomerIOPages {
    static final int PEOPLE_GROUP = 100;
    static final List<String> SUPPRESSION_TYPES =
            List.of("bounces", "blocks", "spam_reports", "invalid_emails");

    private final CustomerIOSourceConfig config;
    private final CustomerIOHttp http;

    CustomerIOPages(CustomerIOSourceConfig config, CustomerIOHttp http) {
        this.config = config;
        this.http = http;
    }

    boolean nested() {
        return config.resource.parent != null || config.resource == CustomerIOResource.PEOPLE;
    }

    Page inventory(Split state) throws IOException {
        CustomerIOResource parent = config.resource.parent;
        Position position = state.inventory;
        Request request;
        List<JsonNode> rows;
        List<String> keys = new ArrayList<>();
        String next = null;
        if (parent == null) {
            request = new Request("/customers");
            request.param("limit", config.pageSize);
            request.cursor(position);
            ObjectNode filter = CustomerIOJson.object();
            filter.putObject("filter")
                    .putArray("and")
                    .addObject()
                    .putObject("attribute")
                    .put("field", "cio_id")
                    .put("operator", "exists");
            JsonNode response = http.read(request.url.toString(), CustomerIOJson.body(filter));
            rows =
                    CustomerIOJson.array(
                            response.path("identifiers"), "identifiers", config.pageSize);
            Set<String> visited = new HashSet<>();
            for (JsonNode row : rows) {
                String id = CustomerIOJson.cioId(row.path("cio_id"));
                if (!visited.add(id)) {
                    throw CustomerIOJson.failure("duplicate person identifier in a search page");
                }
                keys.add(id);
            }
            next = CustomerIOJson.next(response);
        } else {
            request = new Request(parent.path);
            if (parent.limit > 0) {
                request.param("limit", parent.limit);
                request.cursor(position);
            }
            JsonNode response = http.read(request.url.toString(), null);
            rows = CustomerIOJson.records(response, parent);
            checkLimit(rows, parent.limit);
            for (JsonNode row : rows) {
                String id = CustomerIOJson.identifier(row.path(parent.key));
                if (!id.matches("[0-9]{1,19}")) {
                    throw CustomerIOJson.failure("invalid numeric Customer.io parent identifier");
                }
                keys.add(id);
            }
            if (parent.limit != 0) {
                next = CustomerIOJson.next(response);
            }
        }
        checkContinuation(position, next);
        return new Page(null, keys, next, CustomerIOJson.pageHash(next, rows), null, 0);
    }

    /**
     * Builds one resource page from the fixed registry and current frozen scope.
     *
     * <p>For people the response can omit a disappeared identifier, but it cannot introduce a
     * person outside this request. Both request body and original response order are preserved.
     */
    Page read(Split state, Page inventory) throws IOException {
        CustomerIOResource resource = config.resource;
        Position position = state.leaf;
        String parent = resource.parent == null ? null : inventory.keys.get(state.inventory.raw);
        String domain = null;
        String type = null;
        Request request;
        byte[] body = null;
        Set<String> expected = null;
        if (resource == CustomerIOResource.ESP_SUPPRESSIONS) {
            domain = config.domains.get(state.partition % config.domains.size());
            type = SUPPRESSION_TYPES.get(state.partition / config.domains.size());
            parent = domain.isEmpty() ? type : type + "@" + domain;
            request = new Request(String.format(resource.path, type));
            if (!domain.isEmpty()) {
                request.param("domain", domain);
            }
            request.param("offset", position.offset);
        } else if (resource == CustomerIOResource.PEOPLE) {
            request = new Request(resource.path);
            request.param("id_type", "cio_id");
            ObjectNode payload = CustomerIOJson.object();
            ArrayNode ids = payload.putArray("ids");
            int first = state.inventory.raw;
            expected = new HashSet<>();
            for (int index = first;
                    index < Math.min(first + PEOPLE_GROUP, inventory.keys.size());
                    index++) {
                String id = inventory.keys.get(index);
                ids.add("cio_" + id);
                expected.add(id);
            }
            body = CustomerIOJson.body(payload);
        } else {
            request =
                    new Request(
                            parent == null
                                    ? resource.path
                                    : String.format(resource.path, encode(parent)));
        }
        if (resource.limit > 0) {
            request.param("limit", config.pageSize);
        }
        if (resource != CustomerIOResource.ESP_SUPPRESSIONS) {
            request.cursor(position);
        }
        if (resource == CustomerIOResource.MESSAGES) {
            request.param("start_ts", state.window);
            request.param("end_ts", CustomerIOSourceConfig.windowEnd(state.window, state.end));
        } else if (resource == CustomerIOResource.ACTIVITIES) {
            request.param("deleted", true);
        } else if (resource == CustomerIOResource.SENDER_IDENTITIES) {
            // The documented true value includes visible and hidden senders in one traversal.
            request.param("hidden", true);
        }
        JsonNode root = http.read(request.url.toString(), body);
        List<JsonNode> rows = CustomerIOJson.records(root, resource);
        checkLimit(rows, config.pageSize);
        if (resource == CustomerIOResource.CAMPAIGNS_ACTIONS) {
            checkLimit(rows, 10);
        }
        String next =
                resource.limit == 0 || resource == CustomerIOResource.ESP_SUPPRESSIONS
                        ? null
                        : CustomerIOJson.next(root);
        checkContinuation(position, next);
        String digest = CustomerIOJson.pageHash(next, rows);
        int moreOffset = 0;
        if (resource == CustomerIOResource.ESP_SUPPRESSIONS) {
            if (!rows.isEmpty() && digest.equals(position.previousPage)) {
                throw CustomerIOJson.failure("ESP offset returned the previous page again");
            }
            if (rows.size() == config.pageSize) {
                moreOffset = Math.addExact(position.offset, rows.size());
            }
        }
        long lower = resource == CustomerIOResource.MESSAGES ? state.window : config.first;
        long upper =
                resource == CustomerIOResource.MESSAGES
                        ? CustomerIOSourceConfig.windowEnd(state.window, state.end)
                        : state.end;
        List<Item> items = new ArrayList<>(rows.size());
        for (JsonNode row : rows) {
            Item item = CustomerIOJson.project(resource, row, parent);
            if (expected != null && !expected.remove(item.id)) {
                throw CustomerIOJson.failure(
                        "unexpected or duplicate person in attributes response");
            }
            // Keep a raw position for rows filtered by date so restoring does not shift offsets.
            items.add(
                    item.timestamp == null || item.timestamp >= lower && item.timestamp <= upper
                            ? item
                            : null);
        }
        return new Page(items, null, next, digest, moreOffset == 0 ? null : digest, moreOffset);
    }

    private static void checkLimit(List<JsonNode> rows, int limit) throws Failure {
        if (limit > 0 && rows.size() > limit) {
            throw CustomerIOJson.failure("response returned more rows than the native page limit");
        }
    }

    private static void checkContinuation(Position position, String next) throws Failure {
        if (next != null && position.recent.contains(CustomerIOJson.hash(next))) {
            throw CustomerIOJson.failure("repeated App API continuation token");
        }
    }

    private static String encode(String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8).replace("+", "%20");
    }

    /**
     * An already validated wire page, kept only until all raw positions have advanced.
     *
     * <p>Raw output and inventory positions refer to this order when the reader advances.
     */
    static final class Page {
        final List<Item> items;
        final List<String> keys;
        final String token;
        final String digest;
        final String previousPage;
        final int offset;

        Page(
                List<Item> items,
                List<String> keys,
                String token,
                String digest,
                String previousPage,
                int offset) {
            this.items = items;
            this.keys = keys;
            this.token = token;
            this.digest = digest;
            this.previousPage = previousPage;
            this.offset = offset;
        }

        boolean more() {
            return token != null || offset > 0;
        }
    }

    /**
     * Adds encoded query values to a known resource path; it never accepts a provider URL.
     *
     * <p>Only the configured App API host receives the resulting request.
     */
    private static final class Request {
        final StringBuilder url;

        Request(String path) {
            url = new StringBuilder("/v1").append(path);
        }

        void param(String key, Object value) {
            url.append(url.indexOf("?") < 0 ? '?' : '&')
                    .append(key)
                    .append('=')
                    .append(encode(String.valueOf(value)));
        }

        void cursor(Position position) {
            if (position.token != null) {
                param("start", position.token);
            }
        }
    }
}
