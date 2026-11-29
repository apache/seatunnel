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
package org.apache.seatunnel.connectors.seatunnel.eventbrite;

import java.util.List;

/**
 * Declares fourteen native read families, parent ownership and optional output time predicates.
 *
 * <p>Ticket-buyer settings is one object; all other families use native cursor pagination.
 */
enum EventbriteResource {
    ORGANIZATIONS(
            "organizations", "users/me/organizations/", "organizations", 0, "created", "id", true),
    EVENTS("events", "events/", "events", 1, "changed", "id", true),
    ATTENDEES("attendees", "attendees/", "attendees", 2, "changed", "id", true),
    CATEGORIES("categories", "categories/", "categories", 0, null, "id", true),
    FORMATS("formats", "formats/", "formats", 0, null, "id", true),
    ORDERS("orders", "orders/", "orders", 1, "changed", "id", true),
    MEMBERS("organizations_members", "members/", "members", 1, null, "user_id", true),
    ROLES("organizations_roles", "roles/", "roles", 1, null, "id", true),
    DEFAULT_QUESTIONS("default_questions", "canned_questions/", "questions", 2, null, "id", true),
    CUSTOM_QUESTIONS("custom_questions", "questions/", "questions", 2, null, "id", true),
    BUYER_SETTINGS("ticket_buyer_settings", "ticket_buyer_settings/", null, 2, null, null, false),
    TICKET_CLASSES("ticket_classes", "ticket_classes/", "ticket_classes", 2, null, "id", true),
    AVAILABLE_CLASSES(
            "available_ticket_classes",
            "ticket_classes/for_sale/",
            "ticket_classes",
            2,
            null,
            "id",
            false),
    VENUES("venues", "venues/", "venues", 1, null, "id", true);
    final String key, path, field, dateField, idField;
    final int level;
    final boolean requiredId;

    EventbriteResource(
            String key,
            String path,
            String field,
            int level,
            String dateField,
            String idField,
            boolean requiredId) {
        this.key = key;
        this.path = path;
        this.field = field;
        this.level = level;
        this.dateField = dateField;
        this.idField = idField;
        this.requiredId = requiredId;
    }

    boolean dated() {
        return dateField != null;
    }

    static List<String> names() {
        return List.of(
                ORGANIZATIONS.key,
                EVENTS.key,
                ATTENDEES.key,
                CATEGORIES.key,
                FORMATS.key,
                ORDERS.key,
                MEMBERS.key,
                ROLES.key,
                DEFAULT_QUESTIONS.key,
                CUSTOM_QUESTIONS.key,
                BUYER_SETTINGS.key,
                TICKET_CLASSES.key,
                AVAILABLE_CLASSES.key,
                VENUES.key);
    }

    static EventbriteResource find(String key) {
        for (EventbriteResource resource : values()) if (resource.key.equals(key)) return resource;
        throw EventbriteConfig.invalid("resources");
    }

    EventbriteException failure(String reason) {
        return new EventbriteException(key + ": " + reason);
    }
}
