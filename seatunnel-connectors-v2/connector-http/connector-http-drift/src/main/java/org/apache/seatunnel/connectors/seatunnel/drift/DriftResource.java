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
package org.apache.seatunnel.connectors.seatunnel.drift;

import java.util.List;

/**
 * Assigns each selected Drift collection to its fixed native HTTPS endpoint.
 *
 * <p>Message reads are scoped to a conversation obtained from the list API.
 */
enum DriftResource {
    ACCOUNTS("accounts", "driftapi.com", "/accounts"),
    CONVERSATIONS("conversations", "api.drift.com", "/conversations/list"),
    USERS("users", "driftapi.com", "/users/list"),
    CONTACTS("contacts", "driftapi.com", "/contacts"),
    MESSAGES("messages", "driftapi.com", "/conversations");

    final String key;
    final String host;
    final String path;

    DriftResource(String key, String host, String path) {
        this.key = key;
        this.host = host;
        this.path = path;
    }

    static List<String> names() {
        return List.of(ACCOUNTS.key, CONVERSATIONS.key, USERS.key, CONTACTS.key, MESSAGES.key);
    }

    static DriftResource find(String key) {
        for (DriftResource resource : values()) {
            if (resource.key.equals(key)) {
                return resource;
            }
        }
        throw DriftConfig.invalid("resources");
    }

    DriftException failure(String reason) {
        return new DriftException(key + ": " + reason);
    }
}
