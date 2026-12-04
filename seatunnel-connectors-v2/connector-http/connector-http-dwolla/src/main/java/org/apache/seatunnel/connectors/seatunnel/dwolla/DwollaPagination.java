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
package org.apache.seatunnel.connectors.seatunnel.dwolla;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;

import java.net.URI;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;

/**
 * Resolves Dwolla HAL navigation inside the selected API environment and resource path.
 *
 * <p>Authenticated requests are reconstructed from numeric paging state.
 */
final class DwollaPagination {
    private DwollaPagination() {}

    static String target(
            DwollaResource resource, DwollaConfig config, String path, long offset, int limit) {
        if (offset == 0 && limit == 0 && !resource.pageable) {
            return path;
        }
        int size = limit == 0 ? config.pageSize : limit;
        if (resource.pageable && size != config.pageSize) {
            throw resource.failure("invalid checkpoint page limit");
        }
        return path + "?limit=" + size + "&offset=" + offset;
    }

    /**
     * Reads the native next link and validates its offset, page size, and original endpoint.
     *
     * <p>An empty or short page can continue when its HAL link advances.
     */
    static Continuation next(
            DwollaResource resource,
            DwollaConfig config,
            String path,
            long offset,
            int requestedLimit,
            JsonNode root) {
        JsonNode links = root.path("_links");
        if (links.isMissingNode() || links.isNull()) {
            return null;
        }
        if (!links.isObject()) {
            throw resource.failure("invalid HAL links");
        }
        JsonNode next = links.path("next");
        if (next.isMissingNode() || next.isNull()) {
            return null;
        }
        URI uri = verify(resource, config, path, next.path("href"));
        Map<String, String> query = query(resource, uri.getRawQuery());
        if (resource == DwollaResource.FUNDING_SOURCES
                && query.containsKey("removed")
                && !"true".equals(query.remove("removed"))) {
            throw resource.failure("continuation changes the funding-source scope");
        }
        if (!query.keySet().equals(Set.of("offset", "limit"))) {
            throw resource.failure("invalid continuation query scope");
        }
        long nextOffset = decimal(resource, query.get("offset"));
        long nextLimit = decimal(resource, query.get("limit"));
        if (nextOffset <= offset
                || nextLimit < 1
                || nextLimit > 200
                || requestedLimit != 0 && nextLimit != requestedLimit) {
            throw resource.failure("continuation offset did not advance or page limit changed");
        }
        return new Continuation(nextOffset, (int) nextLimit);
    }

    static void verifyCustomer(DwollaConfig config, String parent, JsonNode links) {
        JsonNode customer = links.path("customer");
        if (!customer.isMissingNode() && !customer.isNull()) {
            DwollaResource resource = DwollaResource.FUNDING_SOURCES;
            URI uri = verify(resource, config, "/customers/" + parent, customer.path("href"));
            if (uri.getRawQuery() != null) {
                throw resource.failure("customer link changes parent scope");
            }
        }
    }

    private static URI verify(
            DwollaResource resource, DwollaConfig config, String path, JsonNode href) {
        if (!href.isTextual() || href.textValue().isEmpty() || href.textValue().length() > 4096) {
            throw resource.failure("invalid HAL link href");
        }
        try {
            String value = href.textValue();
            URI base = URI.create("https://" + config.host + path);
            URI reference = URI.create(value);
            URI uri = value.startsWith("?") ? URI.create(base + value) : base.resolve(reference);
            if (!"https".equalsIgnoreCase(uri.getScheme())
                    || !config.host.equalsIgnoreCase(uri.getHost())
                    || uri.getPort() != -1 && uri.getPort() != 443
                    || uri.getRawUserInfo() != null
                    || uri.getRawFragment() != null
                    || !path.equals(uri.getRawPath())) {
                throw resource.failure("HAL link changes origin or resource path");
            }
            return uri;
        } catch (IllegalArgumentException ex) {
            throw resource.failure("invalid HAL link URI");
        }
    }

    private static Map<String, String> query(DwollaResource resource, String raw) {
        if (raw == null || raw.isEmpty()) {
            throw resource.failure("missing continuation query");
        }
        Map<String, String> values = new HashMap<>();
        try {
            for (String parameter : raw.split("&", -1)) {
                int at = parameter.indexOf('=');
                if (at <= 0) {
                    throw resource.failure("invalid continuation query");
                }
                String key = URLDecoder.decode(parameter.substring(0, at), StandardCharsets.UTF_8);
                String value =
                        URLDecoder.decode(parameter.substring(at + 1), StandardCharsets.UTF_8);
                if (values.putIfAbsent(key, value) != null) {
                    throw resource.failure("duplicate continuation query parameter");
                }
            }
        } catch (IllegalArgumentException ex) {
            throw resource.failure("invalid continuation query");
        }
        return values;
    }

    private static long decimal(DwollaResource resource, String value) {
        if (value != null && value.matches("[0-9]{1,19}")) {
            try {
                return Long.parseLong(value);
            } catch (NumberFormatException ex) {
                throw resource.failure("invalid continuation paging value");
            }
        }
        throw resource.failure("invalid continuation paging value");
    }

    /**
     * Carries only a checked native page size and forward offset.
     *
     * <p>Provider-supplied URLs are never retained as authenticated request targets.
     */
    static final class Continuation {
        final long offset;
        final int limit;

        Continuation(long offset, int limit) {
            this.offset = offset;
            this.limit = limit;
        }
    }
}
