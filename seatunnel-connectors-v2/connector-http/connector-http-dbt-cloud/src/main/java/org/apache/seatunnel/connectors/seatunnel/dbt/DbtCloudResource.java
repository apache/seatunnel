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
package org.apache.seatunnel.connectors.seatunnel.dbt;

/**
 * Selects the documented account-wide Admin API operation for each record family.
 *
 * <p>The v3 environment list is project-scoped, so account-wide environment reads use v2.
 */
enum DbtCloudResource {
    RUNS("runs", "v2"),
    PROJECTS("projects", "v3"),
    REPOSITORIES("repositories", "v2"),
    USERS("users", "v3"),
    ENVIRONMENTS("environments", "v2");

    final String resource;
    final String version;

    DbtCloudResource(String resource, String version) {
        this.resource = resource;
        this.version = version;
    }

    static DbtCloudResource of(String name) {
        for (DbtCloudResource value : values()) {
            if (value.resource.equals(name)) {
                return value;
            }
        }
        throw DbtCloudConfig.invalid("resources", "unsupported dbt Cloud resource");
    }

    DbtCloudReadException failure(String reason) {
        return new DbtCloudReadException(resource, reason);
    }
}
