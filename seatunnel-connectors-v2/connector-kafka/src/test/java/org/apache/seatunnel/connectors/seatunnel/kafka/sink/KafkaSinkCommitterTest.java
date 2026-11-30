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

package org.apache.seatunnel.connectors.seatunnel.kafka.sink;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.connectors.seatunnel.kafka.state.KafkaCommitInfo;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.Collections;
import java.util.HashMap;
import java.util.Properties;

class KafkaSinkCommitterTest {

    /**
     * A restored transaction that cannot be committed fails the recovery with the transaction id
     * instead of an unchecked client exception. The real broker outcomes (already committed,
     * aborted, timed out, expired) are covered by the Kafka E2E test.
     */
    @Test
    void testRestoreCommitNamesTheTransactionItCannotCommit() {
        KafkaSinkCommitter committer =
                new KafkaSinkCommitter(ReadonlyConfig.fromMap(new HashMap<>()));
        // No bootstrap servers or serializers: the producer cannot even be created.
        KafkaCommitInfo commitInfo =
                new KafkaCommitInfo("seatunnel-7-1", new Properties(), 3L, (short) 0, true);

        IOException exception =
                Assertions.assertThrows(
                        IOException.class,
                        () -> committer.restoreCommit(Collections.singletonList(commitInfo)));

        Assertions.assertTrue(exception.getMessage().contains("seatunnel-7-1"));
        Assertions.assertTrue(exception.getCause() instanceof RuntimeException);
    }
}
