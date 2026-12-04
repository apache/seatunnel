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

/**
 * Identifies a supported Coassemble collection and its fixed API path.
 *
 * <p>Tracking reads are scoped to a course confirmed by the parent collection.
 */
enum CoassembleResource {
    COURSES("courses", "/api/v1/headless/courses"),
    TRACKINGS("trackings", "/api/v1/headless/trackings");

    final String name;
    final String path;

    CoassembleResource(String name, String path) {
        this.name = name;
        this.path = path;
    }

    Failure failure(String reason) {
        return new Failure(name, reason);
    }

    /**
     * Reports the collection and a local diagnostic.
     *
     * <p>Authorization values, user identifiers and provider payloads are omitted.
     */
    static final class Failure extends RuntimeException {
        private static final long serialVersionUID = 1L;

        Failure(String resource, String reason) {
            super("Coassemble " + resource + ": " + reason);
        }
    }
}
