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
package org.apache.seatunnel.connectors.seatunnel.eventzilla;

import java.util.List;

/**
 * Defines six output families and the paging declared by their native endpoint schemas.
 *
 * <p>Event-owned families use real discovered parents rather than configured Cartesian products.
 */
enum EventzillaResource {
    EVENTS("events", false, true, true, "id"),
    ATTENDEES("attendees", true, false, true, "id"),
    CATEGORIES("categories", false, false, false, "category"),
    TICKETS("tickets", true, false, true, "id"),
    USERS("users", false, true, true, "id"),
    TRANSACTIONS("transactions", true, true, false, "transaction_ref");
    final String key, idField;
    final boolean child, paged, numeric;

    EventzillaResource(String key, boolean child, boolean paged, boolean numeric, String idField) {
        this.key = key;
        this.child = child;
        this.paged = paged;
        this.numeric = numeric;
        this.idField = idField;
    }

    static List<String> names() {
        return List.of("events", "attendees", "categories", "tickets", "users", "transactions");
    }

    static EventzillaResource find(String key) {
        for (EventzillaResource resource : values()) if (resource.key.equals(key)) return resource;
        throw EventzillaConfig.invalid("resources");
    }

    EventzillaException failure(String reason) {
        return new EventzillaException(key + ": " + reason);
    }
}
