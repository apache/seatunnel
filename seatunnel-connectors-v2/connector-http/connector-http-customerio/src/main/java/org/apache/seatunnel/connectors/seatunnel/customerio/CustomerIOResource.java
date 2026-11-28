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

import java.util.Locale;

/**
 * Native App API resources and the hidden collections needed to discover child requests.
 *
 * <p>The registry keeps pagination and parent identity specific to each resource.
 */
enum CustomerIOResource {
    CAMPAIGNS("/campaigns", "campaigns", "id", "updated"),
    CAMPAIGNS_ACTIONS("/campaigns/%s/actions", "actions", "id", "updated", -1, CAMPAIGNS),
    NEWSLETTERS("/newsletters", "newsletters", "id", "updated", 100, null),
    BROADCASTS("/broadcasts", "broadcasts", "id", "updated"),
    BROADCAST_ACTIONS("/broadcasts/%s/actions", "actions", "id", "updated", -1, BROADCASTS),
    NEWSLETTER_VARIANTS("/newsletters/%s/contents", "contents", "id", null, 0, NEWSLETTERS),
    TRANSACTIONAL_MESSAGES("/transactional", "messages", "id", "updated_at"),
    SENDER_IDENTITIES("/sender_identities", "sender_identities", "id", null, 100, null),
    SEGMENTS("/segments", "segments", "id", "updated_at"),
    SEGMENT_USAGE("/segments/%s/used_by", "used_by", "segment_id", null, 0, SEGMENTS),
    SUBSCRIPTION_TOPICS("/subscription_topics", "topics", "id", null),
    OBJECT_TYPES("/object_types", "types", "id", null),
    WORKSPACES("/workspaces", "workspaces", "id", null),
    REPORTING_WEBHOOKS("/reporting_webhooks", "reporting_webhooks", "id", null),
    SNIPPETS("/snippets", "snippets", "name", "updated_at"),
    COLLECTIONS("/collections", "collections", "id", null),
    MESSAGES("/messages", "messages", "id", "created", 1000, null),
    ACTIVITIES("/activities", "activities", "id", "timestamp", 100, null),
    PEOPLE("/customers/attributes", "customers", "cio_id", null, 0, null),
    SEGMENT_MEMBERSHIPS("/segments/%s/membership", "identifiers", "cio_id", null, 30000, SEGMENTS),
    ESP_SUPPRESSIONS("/esp/suppression/%s", "suppressions", "email", null, 1000, null);

    final String id = name().toLowerCase(Locale.ROOT);
    final String path;
    final String collection;
    final String key;
    final String cursor;
    final int limit;
    final CustomerIOResource parent;

    CustomerIOResource(String path, String collection, String key, String cursor) {
        this(path, collection, key, cursor, 0, null);
    }

    CustomerIOResource(
            String path,
            String collection,
            String key,
            String cursor,
            int limit,
            CustomerIOResource parent) {
        this.path = path;
        this.collection = collection;
        this.key = key;
        this.cursor = cursor;
        this.limit = limit;
        this.parent = parent;
    }

    static CustomerIOResource resolve(String value) {
        for (CustomerIOResource candidate : values()) {
            if (candidate.id.equals(value)) {
                return candidate;
            }
        }
        throw CustomerIOTransport.invalid("resource must be a supported App API collection");
    }
}
