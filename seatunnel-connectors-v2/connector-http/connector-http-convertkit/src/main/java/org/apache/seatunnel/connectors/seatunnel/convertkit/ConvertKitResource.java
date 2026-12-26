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
package org.apache.seatunnel.connectors.seatunnel.convertkit;

/**
 * Maps the supported Kit resources to their native V4 list shape and parent relationships.
 *
 * <p>Association rows use the subscriber identity and the parent that led to the request.
 */
enum ConvertKitResource {
    FORMS("forms", true, null, null),
    SEQUENCES("sequences", false, null, null),
    TAGS("tags", false, null, null),
    SUBSCRIBERS("subscribers", true, null, "updated"),
    BROADCASTS("broadcasts", false, null, null),
    FORM_SUBSCRIBERS("form_subscribers", true, FORMS, "added"),
    SEQUENCE_SUBSCRIBERS("sequence_subscribers", true, SEQUENCES, "added"),
    TAG_SUBSCRIBERS("tag_subscribers", true, TAGS, "tagged"),
    CURRENT_ACCOUNT("current_account", false, null, null),
    CUSTOM_FIELDS("custom_fields", false, null, null),
    PURCHASES("purchases", false, null, null),
    SEGMENTS("segments", false, null, null),
    EMAIL_TEMPLATES("email_templates", false, null, null);

    final String key;
    final boolean allStatuses;
    final ConvertKitResource parent;
    final String dateParameter;

    ConvertKitResource(
            String key, boolean allStatuses, ConvertKitResource parent, String dateParameter) {
        this.key = key;
        this.allStatuses = allStatuses;
        this.parent = parent;
        this.dateParameter = dateParameter;
    }

    String root() {
        return parent == null ? key : "subscribers";
    }
}
