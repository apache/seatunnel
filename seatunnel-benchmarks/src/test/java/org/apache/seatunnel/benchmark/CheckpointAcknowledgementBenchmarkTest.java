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

package org.apache.seatunnel.benchmark;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class CheckpointAcknowledgementBenchmarkTest {
    @Test
    void eachInvocationAggregatesAFreshCheckpointAndReadsProgressAfterEveryAck()
            throws ReflectiveOperationException {
        for (int readers : new int[] {1, 64, 1024}) {
            CheckpointAcknowledgementBenchmark benchmark = new CheckpointAcknowledgementBenchmark();
            CheckpointAcknowledgementBenchmark.CheckpointState state =
                    new CheckpointAcknowledgementBenchmark.CheckpointState();
            state.parallelism = readers;
            state.setUp();
            long expected = (long) readers * readers + (long) readers * (readers + 1) / 2;
            for (int run = 0; run < 2; run++) {
                state.prepareCheckpoint();
                assertThrows(IllegalStateException.class, state::verifyCheckpoint);
                assertEquals(expected, benchmark.aggregateAcknowledgements(state));
                state.verifyCheckpoint();
            }
        }
    }
}
