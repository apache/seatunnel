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
package org.apache.seatunnel.connectors.seatunnel.encharge;

import java.util.List;

/**
 * Declares seven native read contracts, response collections and identity metadata.
 *
 * <p>Segment membership uses discovered numeric segment IDs rather than record-provided URLs.
 */
enum EnchargeResource {
    PEOPLE("people", "people/all", "people", "id", true, false),
    ACCOUNTS("accounts", "accounts/info", null, "accountId", false, true),
    ACCOUNT_TAGS("account_tags", "tags-management", "tags", "tag", false, false),
    SEGMENTS("segments", "segments", "segments", "id", false, true),
    FIELDS("fields", "fields", "items", "name", false, false),
    SCHEMAS("schemas", "schemas", "objects", "name", false, false),
    SEGMENT_PEOPLE("segment_people", null, "people", "id", true, false);
    final String key, path, field, idField;
    final boolean paged, numeric;

    EnchargeResource(
            String key, String path, String field, String idField, boolean paged, boolean numeric) {
        this.key = key;
        this.path = path;
        this.field = field;
        this.idField = idField;
        this.paged = paged;
        this.numeric = numeric;
    }

    static List<String> names() {
        return List.of(
                PEOPLE.key,
                ACCOUNTS.key,
                ACCOUNT_TAGS.key,
                SEGMENTS.key,
                FIELDS.key,
                SCHEMAS.key,
                SEGMENT_PEOPLE.key);
    }

    static EnchargeResource find(String key) {
        for (EnchargeResource value : values()) if (value.key.equals(key)) return value;
        throw EnchargeConfig.invalid("resources");
    }

    EnchargeException failure(String reason) {
        return new EnchargeException(key + ": " + reason);
    }
}
