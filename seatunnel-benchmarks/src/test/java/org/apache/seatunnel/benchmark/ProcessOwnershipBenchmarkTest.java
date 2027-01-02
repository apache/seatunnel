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

import org.apache.seatunnel.engine.server.master.ownership.OwnershipClaim;
import org.apache.seatunnel.engine.server.master.ownership.OwnershipStatus;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

class ProcessOwnershipBenchmarkTest {
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void onlyStaleSlotSequencesAreRejected(boolean stale) throws Exception {
        ProcessOwnershipBenchmark benchmark = new ProcessOwnershipBenchmark();
        ProcessOwnershipBenchmark.OwnershipState state =
                new ProcessOwnershipBenchmark.OwnershipState();
        state.groupCount = 16;
        state.stale = stale;
        try {
            state.setUp();
            for (int round = 0; round < 2; round++) {
                Map<OwnershipClaim, Byte> results = benchmark.checkOwnership(state);
                assertEquals(state.groupCount, results.size());
                results.forEach(
                        (claim, status) -> {
                            boolean replaced =
                                    stale && claim.getLocation().getTaskGroupId() % 4 == 0;
                            assertEquals(
                                    replaced ? OwnershipStatus.REVOKED : OwnershipStatus.OWNED,
                                    status.byteValue());
                        });
            }
        } finally {
            state.tearDown();
        }
    }
}
