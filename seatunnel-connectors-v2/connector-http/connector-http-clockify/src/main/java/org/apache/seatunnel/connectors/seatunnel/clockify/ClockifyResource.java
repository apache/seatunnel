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
package org.apache.seatunnel.connectors.seatunnel.clockify;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;

import okhttp3.HttpUrl;

/**
 * Native Clockify selectors and membership scopes for the seven resource types.
 *
 * <p>Optional API filters remain absent unless they are needed to traverse a known status group.
 */
enum ClockifyResource {
    USERS("users"),
    PROJECTS("projects"),
    CLIENTS("clients"),
    TAGS("tags"),
    USER_GROUPS("user_groups"),
    TIME_ENTRIES("time_entries"),
    TASKS("tasks");

    final String id;

    ClockifyResource(String id) {
        this.id = id;
    }

    static ClockifyResource from(String name) {
        for (ClockifyResource resource : values()) {
            if (resource.id.equals(name)) {
                return resource;
            }
        }
        throw ClockifyConfig.invalid("resources", "unknown resource");
    }

    ClockifyResource child(ClockifyConfig settings) {
        if (this == USERS && settings.resources.contains(TIME_ENTRIES)) {
            return TIME_ENTRIES;
        }
        if (this == PROJECTS && settings.resources.contains(TASKS)) {
            return TASKS;
        }
        return null;
    }

    int variants(ClockifyConfig settings) {
        switch (this) {
            case CLIENTS:
            case TAGS:
            case TASKS:
                return 2;
            case USERS:
                return settings.includeLimited ? 2 : 1;
            default:
                return 1;
        }
    }

    HttpUrl target(HttpUrl origin, ClockifyConfig settings, ClockifySplit state) {
        HttpUrl.Builder request =
                origin.newBuilder()
                        .encodedPath("/api/v1/workspaces")
                        .addPathSegment(settings.workspace);
        switch (this) {
            case USERS:
                request.addPathSegment("users")
                        .addQueryParameter("status", "ALL")
                        .addQueryParameter("include-roles", "false");
                if (state.variant == 1) {
                    request.addQueryParameter("account-statuses", "LIMITED");
                }
                break;
            case CLIENTS:
            case TAGS:
                request.addPathSegment(id)
                        .addQueryParameter("archived", Boolean.toString(state.variant == 1));
                break;
            case USER_GROUPS:
                request.addPathSegment("user-groups");
                break;
            case TIME_ENTRIES:
                request.addPathSegment("user")
                        .addPathSegment(state.parent())
                        .addPathSegment("time-entries");
                break;
            case TASKS:
                request.addPathSegment("projects")
                        .addPathSegment(state.parent())
                        .addPathSegment("tasks")
                        .addQueryParameter("is-active", Boolean.toString(state.childVariant == 0));
                break;
            default:
                request.addPathSegment(id);
                break;
        }
        return request.addQueryParameter("page", Integer.toString(state.requestPage()))
                .addQueryParameter("page-size", Integer.toString(settings.pageSize))
                .build();
    }

    /**
     * Keeps the output of explicit status partitions disjoint when the API returns inclusive lists.
     */
    boolean matches(JsonNode record, ClockifySplit state) throws ClockifyReadException {
        if (this == CLIENTS || this == TAGS) {
            JsonNode archive = record.path("archived");
            if (!archive.isBoolean()) {
                throw failure("missing or invalid archived status");
            }
            return archive.booleanValue() == (state.variant == 1);
        }
        if (this == TASKS) {
            String status = record.path("status").textValue();
            if (!"ACTIVE".equals(status) && !"DONE".equals(status)) {
                throw failure("missing or unknown task status");
            }
            return (state.childVariant == 0 ? "ACTIVE" : "DONE").equals(status);
        }
        return true;
    }

    void validateScope(JsonNode record, String workspace, String parent)
            throws ClockifyReadException {
        validateEcho(record, "workspaceId", workspace);
        if (this == TIME_ENTRIES) {
            validateEcho(record, "userId", parent);
        } else if (this == TASKS) {
            validateEcho(record, "projectId", parent);
        }
    }

    private void validateEcho(JsonNode record, String field, String expected)
            throws ClockifyReadException {
        if (record.hasNonNull(field) && !expected.equals(record.get(field).textValue())) {
            throw failure("record has a mismatched " + field + " scope");
        }
    }

    ClockifyReadException failure(String reason) {
        return new ClockifyReadException(id, reason);
    }
}
