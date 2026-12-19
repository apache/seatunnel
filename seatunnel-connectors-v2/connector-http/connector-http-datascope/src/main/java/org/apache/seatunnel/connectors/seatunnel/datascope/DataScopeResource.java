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
package org.apache.seatunnel.connectors.seatunnel.datascope;

/**
 * Maps each DataScope dataset to its documented native read.
 *
 * <p>Only answers have a documented row offset. Answers and notifications have date filters.
 */
enum DataScopeResource {
    LOCATIONS("locations", "locations", "id", false),
    ANSWERS("answers", "v2/answers", "form_answer_id", true),
    LISTS("lists", "metadata_objects", "id", false),
    NOTIFICATIONS("notifications", "notifications", "id", true);

    final String resource;
    final String path;
    final String idField;
    final boolean dated;

    DataScopeResource(String resource, String path, String idField, boolean dated) {
        this.resource = resource;
        this.path = path;
        this.idField = idField;
        this.dated = dated;
    }

    static DataScopeResource of(String name) {
        for (DataScopeResource value : values()) {
            if (value.resource.equals(name)) {
                return value;
            }
        }
        throw DataScopeConfig.invalid(
                "resources", "expected locations, answers, lists or notifications");
    }

    DataScopeReadException failure(String reason) {
        return new DataScopeReadException(resource, reason);
    }
}
