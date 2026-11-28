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
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import java.net.URI;
import java.net.URISyntaxException;
import java.util.HashSet;
import java.util.Set;

/**
 * Projects typed administrative metadata before a response reaches the row or replay boundary.
 *
 * <p>By default credential values and unknown fields stay out of payloads and fingerprints.
 */
final class EasyPostAdmin {
    private static final int MAX_OWNER_DEPTH = 16;
    private static final int MAX_KEYS = 50000;

    private EasyPostAdmin() {}

    static boolean projected(EasyPostResource resource) {
        return resource == EasyPostResource.WEBHOOKS
                || resource == EasyPostResource.USERS_CHILDREN
                || resource == EasyPostResource.CARRIER_ACCOUNTS
                || resource == EasyPostResource.API_KEYS;
    }

    static JsonNode project(EasyPostResource resource, JsonNode item) throws EasyPostReadException {
        if (!projected(resource)) {
            return item;
        }
        ObjectNode record = EasyPostJson.object().put("id", resource.recordId(item));
        switch (resource) {
            case WEBHOOKS:
                literal(resource, item, record, "object", "Webhook");
                mode(resource, item, record);
                time(resource, item, record, "created_at");
                time(resource, item, record, "disabled_at");
                origin(resource, item.path("url"), record);
                break;
            case USERS_CHILDREN:
                literal(resource, item, record, "object", "User");
                record.put("parent_id", resource.identifier(item.path("parent_id"), "user_"));
                texts(resource, item, record, "name", "phone_number");
                booleans(resource, item, record, "verified");
                time(resource, item, record, "created_at");
                break;
            case CARRIER_ACCOUNTS:
                literal(resource, item, record, "object", "CarrierAccount");
                texts(
                        resource,
                        item,
                        record,
                        "type",
                        "description",
                        "reference",
                        "readable",
                        "billing_type");
                booleans(resource, item, record, "clone");
                time(resource, item, record, "created_at");
                time(resource, item, record, "updated_at");
                break;
            default:
                throw resource.failure("invalid administrative projection");
        }
        return record;
    }

    /**
     * Emits one owner metadata record per node in the provider's ordered key inventory.
     *
     * <p>Full inventory validation happens before any row can be published.
     */
    static ArrayNode owners(JsonNode root) throws EasyPostReadException {
        ArrayNode output = EasyPostJson.array();
        owner(root, null, 0, new HashSet<>(), new HashSet<>(), output);
        return output;
    }

    private static void owner(
            JsonNode item,
            String parent,
            int depth,
            Set<String> owners,
            Set<String> keys,
            ArrayNode output)
            throws EasyPostReadException {
        EasyPostResource resource = EasyPostResource.API_KEYS;
        if (depth > MAX_OWNER_DEPTH || output.size() >= EasyPostPage.MAX_ROWS) {
            throw resource.failure("key inventory exceeds the owner depth or record limit");
        }
        String id = resource.recordId(item);
        if (!owners.add(id)) {
            throw resource.failure("duplicate key owner identifier");
        }
        ObjectNode record = output.addObject().put("id", id).put("parent_id", parent);
        ArrayNode inventory = record.putArray("keys");
        for (JsonNode key : array(resource, item, "keys")) {
            if (!key.isObject() || keys.size() >= MAX_KEYS) {
                throw resource.failure("invalid key metadata object or key count");
            }
            String keyId = resource.identifier(key.path("id"), "ak_");
            if (!keys.add(keyId)) {
                throw resource.failure("duplicate API key identifier");
            }
            ObjectNode metadata = inventory.addObject().put("id", keyId);
            literal(resource, key, metadata, "object", "ApiKey");
            mode(resource, key, metadata);
            if (!key.path("active").isBoolean()) {
                throw resource.failure("invalid API key status");
            }
            metadata.put("active", key.path("active").booleanValue());
            resource.parseTime(key.path("created_at"));
            metadata.set("created_at", key.path("created_at"));
        }
        for (JsonNode child : array(resource, item, "children")) {
            owner(child, id, depth + 1, owners, keys, output);
        }
    }

    private static JsonNode array(EasyPostResource resource, JsonNode item, String field)
            throws EasyPostReadException {
        JsonNode value = item.path(field);
        if (!value.isArray()) {
            throw resource.failure("expected a " + field + " array");
        }
        return value;
    }

    private static void literal(
            EasyPostResource resource,
            JsonNode item,
            ObjectNode record,
            String field,
            String expected)
            throws EasyPostReadException {
        if (!expected.equals(item.path(field).textValue())) {
            throw resource.failure("unexpected administrative object type");
        }
        record.put(field, expected);
    }

    private static void mode(EasyPostResource resource, JsonNode item, ObjectNode record)
            throws EasyPostReadException {
        String mode = item.path("mode").textValue();
        if (!"test".equals(mode) && !"production".equals(mode)) {
            throw resource.failure("invalid administrative mode");
        }
        record.put("mode", mode);
    }

    private static void texts(
            EasyPostResource resource, JsonNode item, ObjectNode record, String... fields)
            throws EasyPostReadException {
        for (String field : fields) {
            JsonNode value = item.get(field);
            if (value != null) {
                if (!value.isNull() && (!value.isTextual() || value.textValue().length() > 4096)) {
                    throw resource.failure("invalid administrative metadata field " + field);
                }
                record.set(field, value);
            }
        }
    }

    private static void booleans(
            EasyPostResource resource, JsonNode item, ObjectNode record, String... fields)
            throws EasyPostReadException {
        for (String field : fields) {
            JsonNode value = item.get(field);
            if (value != null) {
                if (!value.isBoolean()) {
                    throw resource.failure("invalid administrative metadata field " + field);
                }
                record.set(field, value);
            }
        }
    }

    private static void time(
            EasyPostResource resource, JsonNode item, ObjectNode record, String field)
            throws EasyPostReadException {
        JsonNode value = item.get(field);
        if (value != null) {
            if (!value.isNull()) {
                resource.parseTime(value);
            }
            record.set(field, value);
        }
    }

    private static void origin(EasyPostResource resource, JsonNode url, ObjectNode record)
            throws EasyPostReadException {
        if (url.isTextual() && url.textValue().length() <= 4096) {
            try {
                URI parsed = URI.create(url.textValue());
                String scheme = parsed.getScheme();
                if (("http".equalsIgnoreCase(scheme) || "https".equalsIgnoreCase(scheme))
                        && parsed.getHost() != null
                        && parsed.getPort() <= 65535) {
                    // User information, signed paths, query and fragment may contain secrets.
                    record.put(
                            "url_origin",
                            new URI(
                                            scheme,
                                            null,
                                            parsed.getHost(),
                                            parsed.getPort(),
                                            null,
                                            null,
                                            null)
                                    .toASCIIString());
                    return;
                }
            } catch (IllegalArgumentException | URISyntaxException invalid) {
                // Do not include the provider's address in the error.
            }
        }
        throw resource.failure("invalid webhook URL metadata");
    }
}
