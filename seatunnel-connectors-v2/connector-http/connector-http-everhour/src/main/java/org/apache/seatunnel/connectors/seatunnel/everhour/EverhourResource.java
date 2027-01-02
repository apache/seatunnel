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
package org.apache.seatunnel.connectors.seatunnel.everhour;

import java.util.List;

/**
 * Defines six output families with their native project ownership, paging and date contracts.
 *
 * <p>Client/user directories remain full arrays while project/task/time lists use native pages.
 */
enum EverhourResource {
    PROJECTS("projects", "projects", false, true, false, false),
    TASKS("tasks", "tasks", true, true, false, false),
    TIME_RECORDS("time_records", "time", true, true, true, true),
    CLIENTS("clients", "clients", false, false, false, true),
    TIME("time", "team/time", false, true, true, true),
    USERS("users", "team/users", false, false, false, true);
    final String key, path;
    final boolean child, paged, dated, numeric;

    EverhourResource(
            String key, String path, boolean child, boolean paged, boolean dated, boolean numeric) {
        this.key = key;
        this.path = path;
        this.child = child;
        this.paged = paged;
        this.dated = dated;
        this.numeric = numeric;
    }

    static List<String> names() {
        return List.of("projects", "tasks", "time_records", "clients", "time", "users");
    }

    static EverhourResource find(String key) {
        for (EverhourResource resource : values()) if (resource.key.equals(key)) return resource;
        throw EverhourConfig.invalid("resources");
    }

    EverhourException failure(String reason) {
        return new EverhourException(key + ": " + reason);
    }
}
