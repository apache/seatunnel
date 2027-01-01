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
package org.apache.seatunnel.connectors.seatunnel.docuseal;

import java.util.List;

/**
 * Names the list resources supported by the DocuSeal source.
 *
 * <p>Each endpoint returns an independent ID-paginated collection.
 */
enum DocuSealResource {
    SUBMISSIONS("submissions"),
    TEMPLATES("templates"),
    SUBMITTERS("submitters");

    static final int NATIVE_LIMIT = 100;
    final String key;

    DocuSealResource(String key) {
        this.key = key;
    }

    static List<String> names() {
        return List.of(SUBMISSIONS.key, TEMPLATES.key, SUBMITTERS.key);
    }

    static DocuSealResource find(String key) {
        for (DocuSealResource resource : values()) {
            if (resource.key.equals(key)) {
                return resource;
            }
        }
        throw DocuSealConfig.invalid("resources");
    }

    DocuSealException failure(String reason) {
        return new DocuSealException(key + ": " + reason);
    }
}
