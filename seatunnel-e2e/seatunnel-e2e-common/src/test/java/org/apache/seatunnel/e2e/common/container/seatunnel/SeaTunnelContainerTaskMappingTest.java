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

package org.apache.seatunnel.e2e.common.container.seatunnel;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

class SeaTunnelContainerTaskMappingTest {

    @Test
    void countsOnlySourceTasksForMatchingJob() throws Exception {
        String payload =
                "{"
                        + "\"jobId\":\"12345\","
                        + "\"generatedAt\":1700000000000,"
                        + "\"items\":["
                        + "{\"taskId\":\"1\",\"taskClass\":\"org.apache.seatunnel.engine.server.task.SourceSplitEnumeratorTask\"},"
                        + "{\"taskId\":\"2\",\"taskClass\":\"org.apache.seatunnel.engine.server.task.SourceSeaTunnelTask\"},"
                        + "{\"taskId\":\"3\",\"taskClass\":\"org.apache.seatunnel.engine.server.task.TransformSeaTunnelTask\"},"
                        + "{\"taskId\":\"4\",\"taskClass\":\"org.apache.seatunnel.engine.server.task.SourceSeaTunnelTask\"},"
                        + "{\"taskId\":\"5\",\"taskClass\":\"org.apache.seatunnel.engine.server.task.TransformSeaTunnelTask\"}"
                        + "]"
                        + "}";

        Assertions.assertEquals(2, SeaTunnelContainer.extractSourceTaskCount(payload, "12345"));
    }

    @Test
    void returnsZeroForEmptyItemsArray() throws Exception {
        String payload = "{\"jobId\":\"12345\",\"generatedAt\":1700000000000,\"items\":[]}";

        Assertions.assertEquals(0, SeaTunnelContainer.extractSourceTaskCount(payload, "12345"));
    }

    @Test
    void rejectsMismatchedJobId() {
        String payload =
                "{\"jobId\":\"99999\",\"generatedAt\":1700000000000,\"items\":["
                        + "{\"taskId\":\"1\",\"taskClass\":\"org.apache.seatunnel.engine.server.task.SourceSeaTunnelTask\"}"
                        + "]}";

        Assertions.assertThrows(
                IllegalStateException.class,
                () -> SeaTunnelContainer.extractSourceTaskCount(payload, "12345"));
    }

    @Test
    void rejectsMissingItemsArray() {
        String payload = "{\"jobId\":\"12345\",\"generatedAt\":1700000000000}";

        Assertions.assertThrows(
                IllegalStateException.class,
                () -> SeaTunnelContainer.extractSourceTaskCount(payload, "12345"));
    }
}
