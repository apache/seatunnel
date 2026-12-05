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

package org.apache.seatunnel.connectors.seatunnel.clickup;

import org.apache.seatunnel.connectors.seatunnel.clickup.ClickUpJson.CommentCursor;

import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.List;

/**
 * Describes the native version 2 endpoints and the hidden traversal for each selected resource.
 *
 * <p>The two List endpoints share one logical resource. Folders are already flat in the API.
 */
enum ClickUpResource {
    USER("user", "user", 0),
    TEAM("team", "teams", 0),
    SPACE("space", "spaces", 0),
    FOLDER("folder", "folders", 0),
    LIST("list", "lists", 0),
    TASK("task", "tasks", 100),
    TIME_TRACKING_TAGS("time_tracking_tags", "data", 0),
    TIME_TRACKING("time_tracking", "data", 0),
    LIST_CUSTOM_FIELDS("list_custom_fields", "fields", 0),
    TEAM_CUSTOM_FIELDS("team_custom_fields", "fields", 0),
    SPACE_TAGS("space_tags", "tags", 0),
    TEAM_GOALS("team_goals", "goals", 0),
    LIST_COMMENTS("list_comments", "comments", 25),
    FOLDERLESS_LIST("list", "lists", 0);

    final String id;
    final String key;
    final int pageLimit;

    ClickUpResource(String id, String key, int pageLimit) {
        this.id = id;
        this.key = key;
        this.pageLimit = pageLimit;
    }

    static ClickUpResource of(String value) {
        for (ClickUpResource resource : values()) {
            if (resource != FOLDERLESS_LIST && resource.id.equals(value)) {
                return resource;
            }
        }
        throw new IllegalArgumentException("ClickUp source: unsupported resource");
    }

    ClickUpResource root() {
        return this == USER ? USER : TEAM;
    }

    boolean isResult(ClickUpResource selected) {
        return this == selected || this == FOLDERLESS_LIST && selected == LIST;
    }

    boolean isList() {
        return this == LIST || this == FOLDERLESS_LIST;
    }

    /**
     * Returns the ordered branches of the current parent row for a particular resource.
     *
     * <p>List inventory first reads the Space list, then the lists of each visible Folder.
     */
    List<ClickUpResource> children(ClickUpResource selected) {
        if (isResult(selected)) {
            return List.of();
        }
        switch (this) {
            case TEAM:
                return List.of(
                        selected == TIME_TRACKING_TAGS
                                        || selected == TEAM_CUSTOM_FIELDS
                                        || selected == TEAM_GOALS
                                ? selected
                                : SPACE);
            case SPACE:
                return selected == SPACE_TAGS || selected == FOLDER
                        ? List.of(selected)
                        : List.of(FOLDERLESS_LIST, FOLDER);
            case FOLDER:
                return List.of(LIST);
            case FOLDERLESS_LIST:
            case LIST:
                return List.of(
                        selected == LIST_CUSTOM_FIELDS || selected == LIST_COMMENTS
                                ? selected
                                : TASK);
            case TASK:
                return List.of(TIME_TRACKING);
            default:
                return List.of();
        }
    }

    String target(Scope scope, int page, CommentCursor comment, ClickUpConfig config) {
        String path;
        switch (this) {
            case USER:
            case TEAM:
                path = "/" + id;
                break;
            case SPACE:
                path = "/team/" + segment(scope.workspace) + "/space";
                break;
            case FOLDER:
                path = "/space/" + segment(scope.space) + "/folder";
                break;
            case LIST:
                path = "/folder/" + segment(scope.folder) + "/list";
                break;
            case FOLDERLESS_LIST:
                path = "/space/" + segment(scope.space) + "/list";
                break;
            case TASK:
                path =
                        "/list/"
                                + segment(scope.list)
                                + "/task?page="
                                + page
                                + "&include_closed="
                                + (config.includeClosed || config.resource == TIME_TRACKING);
                break;
            case TIME_TRACKING_TAGS:
                path = "/team/" + segment(scope.workspace) + "/time_entries/tags";
                break;
            case TIME_TRACKING:
                path = "/task/" + segment(scope.task) + "/time";
                break;
            case LIST_CUSTOM_FIELDS:
                path = "/list/" + segment(scope.list) + "/field";
                break;
            case TEAM_CUSTOM_FIELDS:
                path = "/team/" + segment(scope.workspace) + "/field";
                break;
            case SPACE_TAGS:
                path = "/space/" + segment(scope.space) + "/tag";
                break;
            case TEAM_GOALS:
                path = "/team/" + segment(scope.workspace) + "/goal";
                break;
            case LIST_COMMENTS:
                path = "/list/" + segment(scope.list) + "/comment";
                if (comment != null) {
                    path += "?start=" + comment.date + "&start_id=" + segment(comment.id);
                }
                break;
            default:
                throw new IllegalStateException("ClickUp source: invalid traversal route");
        }
        return "/api/v2" + path;
    }

    private static String segment(String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8)
                .replace("+", "%20")
                .replace("*", "%2A");
    }

    /**
     * Holds only the path identities of the active raw parent records.
     *
     * <p>Folderless lists keep the Folder ID null. Parent IDs stay separate from the result ID.
     */
    static final class Scope {
        static final Scope EMPTY = new Scope(null, null, null, null, null);
        final String workspace;
        final String space;
        final String folder;
        final String list;
        final String task;

        private Scope(String workspace, String space, String folder, String list, String task) {
            this.workspace = workspace;
            this.space = space;
            this.folder = folder;
            this.list = list;
            this.task = task;
        }

        Scope child(ClickUpResource resource, String id) {
            switch (resource) {
                case TEAM:
                    return new Scope(id, null, null, null, null);
                case SPACE:
                    return new Scope(workspace, id, null, null, null);
                case FOLDER:
                    return new Scope(workspace, space, id, null, null);
                case FOLDERLESS_LIST:
                case LIST:
                    return new Scope(workspace, space, folder, id, null);
                case TASK:
                    return new Scope(workspace, space, folder, list, id);
                default:
                    throw new IllegalStateException("ClickUp source: invalid parent record");
            }
        }
    }
}
