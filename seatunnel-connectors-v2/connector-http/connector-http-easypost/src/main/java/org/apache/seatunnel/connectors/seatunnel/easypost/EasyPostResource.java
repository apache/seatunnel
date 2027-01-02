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
package org.apache.seatunnel.connectors.seatunnel.easypost;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;

import java.time.DateTimeException;
import java.time.Instant;
import java.util.regex.Pattern;

/**
 * Binds each EasyPost resource to its native path, envelope, cursor direction and time field.
 *
 * <p>Only the selected endpoints can supply a pagination parameter or a filter timestamp.
 */
enum EasyPostResource {
    BATCHES("batches", "batches", "batches", "batch_", "before_id", "updated_at"),
    ADDRESSES("addresses", "addresses", "addresses", "adr_", "before_id", null),
    TRACKERS("trackers", "trackers", "trackers", "trk_", "before_id", "updated_at"),
    METADATA_CARRIERS("metadata_carriers", "metadata/carriers", "carriers", "", null, null),
    END_SHIPPERS("end_shippers", "end_shippers", "end_shippers", "es_", "after_id", null),
    WEBHOOKS("webhooks", "webhooks", "webhooks", "hook_", null, "created_at"),
    USERS_CHILDREN(
            "users_children", "users/children", "children", "user_", "after_id", "created_at"),
    CARRIER_ACCOUNTS("carrier_accounts", "carrier_accounts", null, "ca_", null, "updated_at"),
    API_KEYS("api_keys", "api_keys", null, "user_", null, null);

    private static final Pattern ID_SUFFIX = Pattern.compile("[A-Za-z0-9_-]{1,128}");

    final String resource;
    final String route;
    final String envelope;
    final String idPrefix;
    final String cursorParameter;
    final String timestamp;

    EasyPostResource(
            String resource,
            String route,
            String envelope,
            String idPrefix,
            String cursorParameter,
            String timestamp) {
        this.resource = resource;
        this.route = route;
        this.envelope = envelope;
        this.idPrefix = idPrefix;
        this.cursorParameter = cursorParameter;
        this.timestamp = timestamp;
    }

    static EasyPostResource of(String name) {
        for (EasyPostResource resource : values()) {
            if (resource.resource.equals(name)) {
                return resource;
            }
        }
        throw EasyPostSourceOptions.invalid("resources", "unknown EasyPost resource");
    }

    String recordId(JsonNode item) throws EasyPostReadException {
        if (!item.isObject()) {
            throw failure("expected a native record object");
        }
        return identifier(item.path(this == METADATA_CARRIERS ? "name" : "id"), idPrefix);
    }

    String identifier(JsonNode node, String prefix) throws EasyPostReadException {
        String id = node.isTextual() ? node.textValue() : null;
        if (!validId(id, prefix)) {
            throw failure("invalid native record identifier");
        }
        return id;
    }

    static boolean validId(String id, String prefix) {
        return id != null
                && id.startsWith(prefix)
                && id.length() <= prefix.length() + 128
                && ID_SUFFIX.matcher(id.substring(prefix.length())).matches();
    }

    Instant time(JsonNode item) throws EasyPostReadException {
        if (timestamp == null) {
            return null;
        }
        JsonNode value = item.path(timestamp);
        if (this == CARRIER_ACCOUNTS && (value.isMissingNode() || value.isNull())) {
            return null;
        }
        return parseTime(value);
    }

    Instant parseTime(JsonNode value) throws EasyPostReadException {
        if (value.isTextual()) {
            try {
                return EasyPostSourceOptions.instant(value.textValue());
            } catch (DateTimeException invalid) {
                // A malformed response may contain sensitive provider data.
            }
        }
        throw failure("invalid or missing provider timestamp");
    }

    EasyPostReadException failure(String detail) {
        return new EasyPostReadException(resource, detail);
    }
}
