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
package org.apache.seatunnel.connectors.seatunnel.customerly;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;

import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import okhttp3.HttpUrl;

import java.util.ArrayList;
import java.util.List;

/**
 * Validates a role-scoped list response and hydrates its contact IDs through the detail API.
 *
 * <p>Only the ID worklist is retained while requests hydrate one profile at a time.
 */
final class CustomerlyPage {
    final List<String> ids;
    final Long next;
    final String fingerprint;

    private CustomerlyPage(List<String> ids, Long next, String fingerprint) {
        this.ids = List.copyOf(ids);
        this.next = next;
        this.fingerprint = fingerprint;
    }

    static CustomerlyPage read(
            CustomerlyTransport http,
            CustomerlySourceOptions config,
            CustomerlySplit state,
            CustomerlyResource resource,
            long deadline)
            throws CustomerlyReadException, InterruptedException {
        HttpUrl.Builder list =
                http.target()
                        .addQueryParameter("role", resource.role)
                        .addQueryParameter("order", "ascending")
                        .addQueryParameter("per_page", Integer.toString(config.pageSize));
        if (state.cursor != 0L) {
            list.addQueryParameter("cursor", Long.toString(state.cursor));
        }
        JsonNode root = read(http, resource, list.build(), deadline);
        JsonNode entries = root.path("contacts");
        JsonNode cursor = root.path("cursor");
        if (!entries.isArray()
                || entries.size() > config.pageSize
                || !(cursor.isNull()
                        || (cursor.isIntegralNumber()
                                && cursor.canConvertToLong()
                                && cursor.longValue() > state.cursor))) {
            throw resource.failure("invalid contacts page or non-advancing cursor");
        }
        List<String> ids = new ArrayList<>(entries.size());
        String after = state.previousPageLastId;
        for (JsonNode entry : entries) {
            String id = contactId(entry, resource);
            if (after != null
                    && (id.length() < after.length()
                            || (id.length() == after.length() && id.compareTo(after) <= 0))) {
                throw resource.failure("contact IDs are duplicated or out of ascending order");
            }
            ids.add(id);
            after = id;
        }
        String fingerprint = CustomerlyJson.fingerprint(root, resource);
        if (state.pageFingerprint != null
                && (!state.pageFingerprint.equals(fingerprint)
                        || state.detailIndex >= ids.size())) {
            throw resource.failure("replayed contacts page has changed");
        }
        CustomerlyTransport.checkDeadline(resource, deadline);
        return new CustomerlyPage(ids, cursor.isNull() ? null : cursor.longValue(), fingerprint);
    }

    static SeaTunnelRow detail(
            CustomerlyTransport http,
            CustomerlySourceOptions config,
            CustomerlyResource resource,
            String id,
            String tableId,
            long deadline)
            throws CustomerlyReadException, InterruptedException {
        JsonNode profile = read(http, resource, http.target().addPathSegment(id).build(), deadline);
        if (!id.equals(contactId(profile, resource))) {
            throw resource.failure("contact detail does not match the listed contact ID");
        }
        JsonNode update = profile.path("last_update");
        String timestamp = null;
        if (!update.isMissingNode() && !update.isNull()) {
            if (!update.isTextual() || !CustomerlySourceOptions.isDate(update.textValue())) {
                throw resource.failure("invalid last_update in contact detail");
            }
            timestamp = update.textValue();
        }
        if (timestamp != null && config.start != null && timestamp.compareTo(config.start) < 0) {
            return null;
        }
        String json = CustomerlyJson.record(profile, resource);
        CustomerlyTransport.checkDeadline(resource, deadline);
        SeaTunnelRow row = new SeaTunnelRow(new Object[] {resource.resource, id, timestamp, json});
        row.setTableId(tableId);
        return row;
    }

    private static JsonNode read(
            CustomerlyTransport http, CustomerlyResource resource, HttpUrl uri, long deadline)
            throws CustomerlyReadException, InterruptedException {
        JsonNode root = CustomerlyJson.root(http.get(resource, uri, deadline), resource);
        if (root.hasNonNull("error")) {
            throw resource.failure("provider returned an error envelope");
        }
        CustomerlyTransport.checkDeadline(resource, deadline);
        return root;
    }

    private static String contactId(JsonNode contact, CustomerlyResource resource)
            throws CustomerlyReadException {
        JsonNode id = contact.path("contact_id");
        if (!contact.isObject()
                || !id.isIntegralNumber()
                || id.bigIntegerValue().signum() <= 0
                || !resource.role.equals(contact.path("role").textValue())) {
            throw resource.failure("invalid contact ID or role in the provider response");
        }
        return id.asText();
    }
}
