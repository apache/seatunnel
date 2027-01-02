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

package org.apache.seatunnel.engine.server.execution;

import org.apache.seatunnel.engine.server.task.TaskGroupImmutableInformation;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ExecutionRefTest {
    @Test
    void replayKeepsTheOriginalDeploymentAndSlot() {
        TaskGroupImmutableInformation info = deployment(41);
        ExecutionRef first = ExecutionRef.of(info, "S1");
        first.validateAgainst(deployment(41));
        assertEquals(first, ExecutionRef.of(deployment(41), "S1"));

        info.setExecutionId(42);
        ExecutionRef replacement = ExecutionRef.of(info, "S2");
        assertThrows(IllegalArgumentException.class, () -> first.validateAgainst(info));
        assertEquals(41, first.executionId());
        assertEquals("S1", first.allocationSequence().orElseThrow());
        assertEquals(first.location(), replacement.location());
        replacement.validateAgainst(info);
    }

    @Test
    void onlyDirectExecutionCanOmitTheSlot() {
        TaskGroupImmutableInformation info = deployment(41);
        assertThrows(NullPointerException.class, () -> ExecutionRef.of(info, null));
        ExecutionRef ref = ExecutionRef.unslotted(info);
        assertTrue(ref.allocationSequence().isEmpty());
        info.setTaskGroupLocation(new TaskGroupLocation(1, 2, 4));
        assertThrows(IllegalArgumentException.class, () -> ref.validateAgainst(info));
        info.setJobId(2L);
        assertThrows(IllegalArgumentException.class, () -> ExecutionRef.unslotted(info));
    }

    private static TaskGroupImmutableInformation deployment(long executionId) {
        TaskGroupImmutableInformation info = new TaskGroupImmutableInformation();
        info.setJobId(1L);
        info.setTaskGroupLocation(new TaskGroupLocation(1, 2, 3));
        info.setExecutionId(executionId);
        return info;
    }
}
