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
package org.apache.seatunnel.connectors.seatunnel.coassemble;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.apache.seatunnel.connectors.seatunnel.coassemble.CoassembleResource.COURSES;

/**
 * Reads bounded Coassemble course and tracking pages using their native query parameters.
 *
 * <p>A page is fully validated before any record in it is collected.
 */
final class CoassembleApi {
    private final CoassembleConfig config;
    private final CoassembleHttp http;

    CoassembleApi(CoassembleConfig config, CoassembleHttp http) {
        this.config = config;
        this.http = http;
    }

    /**
     * Parses one response array and validates each record's identity and course scope.
     *
     * <p>Page fingerprints detect repeated payloads even if the requested page was advanced.
     */
    Page read(
            CoassembleResource resource,
            CoassembleSplit.Position position,
            String course,
            long deadline)
            throws InterruptedException {
        String query = "?length=" + config.pageSize + "&page=" + position.page;
        query += resource == COURSES ? "&deleted=" + config.includeDeleted : "&id=" + course;
        JsonNode body = http.request(resource, resource.path + query, deadline);
        if (!body.isArray()) {
            throw resource.failure("expected the native response array");
        }
        if (body.size() > config.pageSize) {
            throw resource.failure("response exceeds the requested page size");
        }
        String digest = CoassembleConfig.hash(body.toString());
        if (position.previous.contains(digest)) {
            throw resource.failure("repeated nonempty page");
        }

        List<Row> rows = new ArrayList<>(body.size());
        Set<String> courseIds = new HashSet<>();
        for (JsonNode item : body) {
            http.remaining(resource, deadline);
            if (!item.isObject() || item.has("error") && item.path("error").has("status")) {
                throw resource.failure("expected a record object");
            }
            String id = id(resource, item.path("id"), resource == COURSES);
            if (resource == COURSES && !courseIds.add(id)) {
                throw resource.failure("duplicate course ID in the response");
            }
            JsonNode reportedCourse = item.path("courseId");
            if (course != null
                    && !reportedCourse.isMissingNode()
                    && !reportedCourse.isNull()
                    && !course.equals(id(resource, reportedCourse, true))) {
                throw resource.failure("record does not match the requested course");
            }
            rows.add(new Row(id, item.toString()));
        }
        http.remaining(resource, deadline);
        return new Page(rows, digest);
    }

    private static String id(CoassembleResource resource, JsonNode value, boolean required) {
        if (!required && (value.isMissingNode() || value.isNull())) {
            return null;
        }
        if (!value.isIntegralNumber() || required && value.bigIntegerValue().signum() <= 0) {
            throw resource.failure("missing or invalid numeric ID");
        }
        return value.asText();
    }

    /**
     * Holds validated rows and the complete page fingerprint.
     *
     * <p>An empty row list is the terminal signal for that collection.
     */
    static final class Page {
        final List<Row> rows;
        final String digest;

        Page(List<Row> rows, String digest) {
            this.rows = rows;
            this.digest = digest;
        }
    }

    /**
     * Holds an individual provider record and its native ID if supplied.
     *
     * <p>Tracking IDs are retained even when several rows share them.
     */
    static final class Row {
        final String id;
        final String record;

        Row(String id, String record) {
            this.id = id;
            this.record = record;
        }
    }
}
