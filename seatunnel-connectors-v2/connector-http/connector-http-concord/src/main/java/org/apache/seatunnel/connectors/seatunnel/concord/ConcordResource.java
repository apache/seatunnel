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
package org.apache.seatunnel.connectors.seatunnel.concord;

/**
 * Native resource tags and response pagination modes.
 *
 * <p>Organization discovery always precedes scoped resource traversal.
 */
enum ConcordResource {
    USER_ORGANIZATIONS("user_organizations", null, Mode.UNPAGED),
    AGREEMENTS("agreements", "items", Mode.PAGE),
    ORGANIZATION("organization", null, Mode.UNPAGED),
    FOLDERS("folders", null, Mode.UNPAGED),
    REPORTS("reports", "reports", Mode.PAGE),
    TAGS("tags", "tags", Mode.UNPAGED),
    MEMBERS("organization_members", "members", Mode.OFFSET);

    final String tag;
    final String records;
    final Mode mode;

    ConcordResource(String tag, String records, Mode mode) {
        this.tag = tag;
        this.records = records;
        this.mode = mode;
    }

    static ConcordResource from(String name) {
        for (ConcordResource resource : values()) {
            if (resource.tag.equals(name)) {
                return resource;
            }
        }
        throw ConcordConfig.invalid("resources", "contains an unsupported resource");
    }

    ConcordReadException failure(String detail) {
        return new ConcordReadException(tag, detail);
    }

    /**
     * Determines how this operation expresses its next page.
     *
     * <p>Unpaged operations complete after one validated response.
     */
    enum Mode {
        UNPAGED,
        PAGE,
        OFFSET
    }
}
