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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ProcessDeploymentBenchmarkTest {
    @Test
    void coldStartWaitsForReadyAndReapsTheChildOutsideTiming() throws Exception {
        ProcessDeploymentBenchmark benchmark = new ProcessDeploymentBenchmark();
        ProcessDeploymentBenchmark.ColdStart state = new ProcessDeploymentBenchmark.ColdStart();
        state.setUp();
        try {
            ProcessHandle child = ProcessHandle.of(benchmark.launchToReady(state)).orElseThrow();
            assertTrue(child.isAlive());
            state.stop();
            assertFalse(child.isAlive());
        } finally {
            state.tearDown();
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 8})
    void terminalCleanupMakesTheSameLocationsDeployableAgain(int groups) throws Exception {
        ProcessDeploymentBenchmark benchmark = new ProcessDeploymentBenchmark();
        ProcessDeploymentBenchmark.Running state = new ProcessDeploymentBenchmark.Running();
        state.groupCount = groups;
        state.setUp();
        try {
            for (int round = 0; round < 2; round++) {
                state.prepare();
                assertEquals(groups, benchmark.deployTaskGroups(state));
                state.clean();
            }
        } finally {
            state.tearDown();
        }
    }
}
