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

package org.apache.seatunnel.connectors.seatunnel.coda;

import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.Locale;

/**
 * Describes the nine read-only Coda list operations and their parent collections.
 *
 * <p>IDs are resolved within the discovered document, table, or page scope.
 */
enum CodaResource {
    DOCS("/docs", null, 100),
    CATEGORIES("/categories", null, 0),
    PERMISSIONS("/docs/{doc}/acl/permissions", DOCS),
    PAGES("/docs/{doc}/pages", DOCS),
    TABLES("/docs/{doc}/tables", DOCS),
    FORMULAS("/docs/{doc}/formulas", DOCS),
    CONTROLS("/docs/{doc}/controls", DOCS),
    ROWS("/docs/{doc}/tables/{child}/rows", TABLES),
    CONTENT("/docs/{doc}/pages/{child}/content", PAGES, 500);

    final String id = name().toLowerCase(Locale.ROOT);
    final CodaResource parent;
    final int maxLimit;
    private final String route;

    CodaResource(String route, CodaResource parent) {
        this(route, parent, 1000);
    }

    CodaResource(String route, CodaResource parent, int maxLimit) {
        this.route = "/apis/v1" + route;
        this.parent = parent;
        this.maxLimit = maxLimit;
    }

    static CodaResource of(String value) {
        for (CodaResource resource : values()) {
            if (resource.id.equals(value)) {
                return resource;
            }
        }
        throw new IllegalArgumentException("Coda source: resource must name a supported list");
    }

    List<CodaResource> traversal() {
        Deque<CodaResource> chain = new ArrayDeque<>();
        for (CodaResource level = this; level != null; level = level.parent) {
            chain.addFirst(level);
        }
        return List.copyOf(chain);
    }

    String path(String doc, String child) {
        String path = doc == null ? route : route.replace("{doc}", encode(doc));
        return child == null ? path : path.replace("{child}", encode(child));
    }

    String target(String path, String token, CodaConfig config) {
        if (token != null) {
            return path + "?pageToken=" + encode(token);
        }
        if (this == CATEGORIES) {
            return path;
        }
        String query = config.pageSize == 0 ? "" : "limit=" + Math.min(config.pageSize, maxLimit);
        if (this == CONTENT) {
            query = append(query, "contentFormat=plainText");
        }
        if (this == ROWS && config.rowValueFormat != null) {
            query = append(query, "valueFormat=" + config.rowValueFormat);
        }
        return query.isEmpty() ? path : path + "?" + query;
    }

    private static String append(String query, String parameter) {
        return query.isEmpty() ? parameter : query + "&" + parameter;
    }

    private static String encode(String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8)
                .replace("+", "%20")
                .replace("*", "%2A")
                .replace("%7E", "~");
    }
}
