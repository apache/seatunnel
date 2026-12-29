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

package org.apache.seatunnel.connectors.seatunnel.jira.sink;

import org.apache.seatunnel.connectors.seatunnel.jira.sink.config.JiraSinkOptions.Operation;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;

class JiraCreateAcknowledgementTest {
    private static final String IDENTITY = "{\"id\":\"100\",\"key\":\"DEMO-100\"";

    @Test
    void acceptsValidIdentityWithSuccessfulNestedResults() throws IOException {
        validate(IDENTITY + "}");
        validate(IDENTITY + ",\"transition\":{}}");
        validate(
                IDENTITY
                        + ",\"transition\":{\"status\":200,\"errorCollection\":{\"errorMessages\":[],\"errors\":{}}}"
                        + ",\"watchers\":{\"status\":204,\"warningCollection\":{\"warnings\":[\"notice\"]}}}");
    }

    @Test
    void rejectsFailedOrMalformedNestedResults() {
        String[] results = {
            ",\"transition\":{\"status\":400}",
            ",\"watchers\":{\"status\":200,\"errorCollection\":{\"errors\":{\"summary\":\"provider-detail\"}}}",
            ",\"transition\":{\"status\":200,\"errorCollection\":{\"errorMessages\":[\"provider-detail\"]}}",
            ",\"watchers\":{\"status\":200,\"errorCollection\":{\"status\":400}}",
            ",\"transition\":{\"status\":\"200\"}",
            ",\"transition\":{\"errorCollection\":{}}",
            ",\"transition\":{\"status\":200,\"errorCollection\":[]}",
            ",\"transition\":{\"status\":200,\"errorCollection\":{\"errors\":[]}}",
            ",\"transition\":{\"status\":200,\"errorCollection\":{\"errorMessages\":{}}}",
            ",\"watchers\":[]",
            ",\"errors\":{\"summary\":\"provider-detail\"}"
        };
        for (String result : results) {
            IOException error =
                    Assertions.assertThrows(
                            IOException.class, () -> validate(IDENTITY + result + "}"));
            Assertions.assertTrue(error.getMessage().contains("mutation outcome may be unknown"));
            Assertions.assertFalse(error.getMessage().contains("provider-detail"));
        }
    }

    private static void validate(String body) throws IOException {
        try (JiraClient client =
                new JiraClient(URI.create("https://example.test"), "", Operation.CREATE, 1000, 0)) {
            client.validateCreatedIssue(body.getBytes(StandardCharsets.UTF_8));
        }
    }
}
