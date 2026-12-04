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
package org.apache.seatunnel.connectors.seatunnel.convertkit;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;

import org.apache.seatunnel.connectors.seatunnel.convertkit.ConvertKitSplit.Position;

import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Reads Kit V4 resource pages and checks the scope of externally rotated credentials.
 *
 * <p>Only connector-owned routes are requested. Provider continuations become query values.
 */
final class ConvertKitApi {
    private static final String ACCOUNT_ROUTE = "/v4/account";

    private final ConvertKitConfig config;
    private final ConvertKitHttp http;

    // This worker-local credential exists only after the corresponding account has been checked.
    private String verifiedToken;

    ConvertKitApi(ConvertKitConfig config, ConvertKitHttp http) {
        this.config = config;
        this.http = http;
    }

    /**
     * Loads and validates one independently resumable page.
     *
     * <p>A page is ready for publication only when every row and its continuation are valid.
     */
    Page read(ConvertKitResource resource, String parentId, Position position, long deadline)
            throws InterruptedException {
        JsonNode response = get(route(resource, parentId, position.cursor), deadline);
        if (resource == ConvertKitResource.CURRENT_ACCOUNT) {
            String account = accountIdentity(response);
            return new Page(
                    List.of(new Row(account, response.toString())),
                    null,
                    ConvertKitConfig.hash(response.toString()));
        }
        JsonNode data = response.path(resource.root());
        JsonNode pagination = response.path("pagination");
        JsonNode hasMore = pagination.path("has_next_page");
        JsonNode perPage = pagination.path("per_page");
        if (!data.isArray()
                || data.size() > config.pageSize
                || !hasMore.isBoolean()
                || !perPage.isMissingNode()
                        && (!perPage.isIntegralNumber()
                                || !perPage.canConvertToInt()
                                || perPage.intValue() <= 0
                                || perPage.intValue() > ConvertKitConfig.PAGE_CAP
                                || data.size() > perPage.intValue())) {
            throw new ConvertKitException("invalid page metadata for " + resource.key);
        }
        String next = hasMore.booleanValue() ? pagination.path("end_cursor").textValue() : null;
        if (hasMore.booleanValue()
                && (!ConvertKitSplit.validCursor(next)
                        || position.seen.contains(ConvertKitConfig.hash(next)))) {
            throw new ConvertKitException("missing or repeated end_cursor for " + resource.key);
        }
        List<Row> rows = new ArrayList<>(data.size());
        Set<String> ids = new HashSet<>();
        for (JsonNode item : data) {
            http.remaining(deadline);
            String id = identity(item.path("id"));
            if (!item.isObject() || id == null || !ids.add(id)) {
                throw new ConvertKitException("invalid or repeated native ID for " + resource.key);
            }
            rows.add(new Row(id, item.toString()));
        }
        String fingerprint =
                ConvertKitConfig.hash(data.toString() + (next == null ? ":end" : ":next:" + next));
        http.remaining(deadline);
        return new Page(rows, next, fingerprint);
    }

    private JsonNode get(String path, long deadline) throws InterruptedException {
        String credential = config.credential();
        try {
            return authorized(path, credential, deadline);
        } catch (ConvertKitException ex) {
            if (ex.status != 401 || !config.rotating()) {
                throw ex;
            }
            String replacement = config.credential();
            if (credential.equals(replacement)) {
                throw new ConvertKitException("HTTP 401 with no replacement access token");
            }
            return authorized(path, replacement, deadline);
        }
    }

    private JsonNode authorized(String path, String credential, long deadline)
            throws InterruptedException {
        if (config.accountId != null && !credential.equals(verifiedToken)) {
            JsonNode account = checkedRequest(ACCOUNT_ROUTE, credential, deadline);
            if (!config.accountId.equals(accountIdentity(account))) {
                throw new ConvertKitException("credential Kit account does not match account_id");
            }
            verifiedToken = credential;
            if (ACCOUNT_ROUTE.equals(path)) {
                return account;
            }
        }
        JsonNode response = checkedRequest(path, credential, deadline);
        if (ACCOUNT_ROUTE.equals(path)
                && config.accountId != null
                && !config.accountId.equals(accountIdentity(response))) {
            throw new ConvertKitException("credential Kit account does not match account_id");
        }
        return response;
    }

    private JsonNode checkedRequest(String path, String credential, long deadline)
            throws InterruptedException {
        JsonNode response = http.request(path, credential, deadline);
        JsonNode errors = response.get("errors");
        if (errors != null && (!errors.isArray() || !errors.isEmpty())) {
            throw new ConvertKitException("provider errors in HTTP 200 response");
        }
        return response;
    }

    private static String accountIdentity(JsonNode response) {
        String id = identity(response.path("account").path("id"));
        if (id == null) {
            throw new ConvertKitException("invalid account.id in account response");
        }
        return id;
    }

    private static String identity(JsonNode value) {
        if (!value.isIntegralNumber() || value.bigIntegerValue().signum() <= 0) {
            return null;
        }
        String id = value.asText();
        return id.length() <= 64 ? id : null;
    }

    private String route(ConvertKitResource resource, String parentId, String cursor) {
        if (resource == ConvertKitResource.CURRENT_ACCOUNT) {
            return ACCOUNT_ROUTE;
        }
        StringBuilder path = new StringBuilder("/v4/");
        if (resource.parent == null) {
            path.append(resource.key);
        } else {
            path.append(resource.parent.key).append('/').append(parentId).append("/subscribers");
        }
        path.append("?per_page=").append(config.pageSize);
        if (resource.allStatuses) {
            path.append("&status=all");
        }
        if (resource == ConvertKitResource.SUBSCRIBERS) {
            path.append("&sort_field=updated_at&sort_order=asc");
        }
        if (resource.dateParameter != null) {
            if (config.start != null) {
                path.append('&')
                        .append(resource.dateParameter)
                        .append("_after=")
                        .append(config.start);
            }
            if (config.end != null) {
                path.append('&')
                        .append(resource.dateParameter)
                        .append("_before=")
                        .append(config.end);
            }
        }
        if (cursor != null) {
            path.append("&after=")
                    .append(URLEncoder.encode(cursor, StandardCharsets.UTF_8).replace("+", "%20"));
        }
        return path.toString();
    }

    /**
     * Holds a validated native result and the continuation for its collection.
     *
     * <p>The fingerprint covers row contents and the next-page decision.
     */
    static final class Page {
        final List<Row> rows;
        final String next;
        final String digest;

        Page(List<Row> rows, String next, String digest) {
            this.rows = rows;
            this.next = next;
            this.digest = digest;
        }
    }

    /**
     * Carries one native Kit object and its exact integral identity.
     *
     * <p>The object is parsed without losing decimal precision or optional attributes.
     */
    static final class Row {
        final String id;
        final String record;

        Row(String id, String record) {
            this.id = id;
            this.record = record;
        }
    }
}
