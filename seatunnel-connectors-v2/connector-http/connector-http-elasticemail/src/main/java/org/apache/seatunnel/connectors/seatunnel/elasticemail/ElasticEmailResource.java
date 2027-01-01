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
package org.apache.seatunnel.connectors.seatunnel.elasticemail;

import java.util.List;

/**
 * Declares each native read-only collection, response shape and identity metadata.
 *
 * <p>Statistics is one report object, inbound routes is an unpaged array, and events have no
 * fabricated unique record identifier.
 */
enum ElasticEmailResource {
    CAMPAIGNS("campaigns", "Name", true, true),
    CONTACTS("contacts", "Email", true, true),
    EVENTS("events", null, false, true),
    FILES("files", "FileName", false, true),
    INBOUNDROUTE("inboundroute", "PublicId", false, false),
    LISTS("lists", "PublicListID", false, true),
    SEGMENTS("segments", "Name", false, true),
    STATISTICS("statistics", null, false, false),
    TEMPLATES("templates", "Name", false, true);
    final String key, idField;
    final boolean requiredId, paged;

    ElasticEmailResource(String key, String idField, boolean requiredId, boolean paged) {
        this.key = key;
        this.idField = idField;
        this.requiredId = requiredId;
        this.paged = paged;
    }

    static List<String> names() {
        return List.of(
                CAMPAIGNS.key,
                CONTACTS.key,
                EVENTS.key,
                FILES.key,
                INBOUNDROUTE.key,
                LISTS.key,
                SEGMENTS.key,
                STATISTICS.key,
                TEMPLATES.key);
    }

    static ElasticEmailResource find(String key) {
        for (ElasticEmailResource value : values()) if (value.key.equals(key)) return value;
        throw ElasticEmailConfig.invalid("resources");
    }

    ElasticEmailException failure(String reason) {
        return new ElasticEmailException(key + ": " + reason);
    }
}
