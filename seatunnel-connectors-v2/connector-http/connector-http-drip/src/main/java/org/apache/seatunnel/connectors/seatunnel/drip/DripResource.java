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

/**
 * Maps each Drip resource to its fixed route, envelope, scope and paging contract.
 *
 * <p>String-valued lists retain their native item as a JSON string.
 */
enum DripResource {
    ACCOUNTS("accounts", "accounts", "accounts", false, false, 0, "id"),
    BROADCASTS("broadcasts", "broadcasts", "broadcasts", true, true, 100, "id"),
    CAMPAIGNS("campaigns", "campaigns", "campaigns", true, true, 0, "id"),
    USERS("users", "user", "users", false, false, 0, "email"),
    WORKFLOWS("workflows", "workflows", "workflows", true, true, 0, "id"),
    SUBSCRIBERS("subscribers", "subscribers", "subscribers", true, true, 1000, "id"),
    CUSTOM_FIELDS(
            "custom_fields",
            "custom_field_identifiers",
            "custom_field_identifiers",
            true,
            false,
            0,
            null),
    CONVERSIONS("conversions", "goals", "goals", true, false, 0, "id"),
    EVENTS("events", "event_actions", "event_actions", true, true, 1000, null),
    TAGS("tags", "tags", "tags", true, false, 0, null),
    WEBHOOKS("webhooks", "webhooks", "webhooks", true, false, 0, "id");

    final String resource;
    final String route;
    final String envelope;
    final boolean accountScoped;
    final boolean paged;
    final int maximumRequestedSize;
    private final String key;

    DripResource(
            String resource,
            String route,
            String envelope,
            boolean accountScoped,
            boolean paged,
            int maximumRequestedSize,
            String key) {
        this.resource = resource;
        this.route = route;
        this.envelope = envelope;
        this.accountScoped = accountScoped;
        this.paged = paged;
        this.maximumRequestedSize = maximumRequestedSize;
        this.key = key;
    }

    static DripResource of(String name) {
        for (DripResource resource : values()) {
            if (resource.resource.equals(name)) {
                return resource;
            }
        }
        throw DripConfig.invalid("resources", "unknown Drip resource");
    }

    int effectiveSize(int requested) {
        return maximumRequestedSize == 0 ? 100 : Math.min(maximumRequestedSize, requested);
    }

    String recordId(JsonNode item) throws DripReadException {
        if ((key == null && !item.isTextual()) || (key != null && !item.isObject())) {
            throw failure("invalid native record shape");
        }
        JsonNode value = key == null ? item : item.path(key);
        String id = value.isTextual() ? value.textValue() : null;
        if (id == null || id.isBlank() || id.length() > 4096) {
            throw failure("invalid native record identifier");
        }
        if (this == ACCOUNTS && !validAccountId(id)) {
            throw failure("invalid account identifier");
        }
        return id;
    }

    static boolean validAccountId(String id) {
        return id != null && id.matches("[1-9][0-9]{0,31}");
    }

    DripReadException failure(String detail) {
        return new DripReadException(resource, detail);
    }
}
