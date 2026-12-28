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

package org.apache.seatunnel.engine.server.resourcemanager.dedicated.process;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class WorkerJvmMemoryPlanTest {

    @Test
    void splitsTotalMemoryIntoJvmRegions() {
        WorkerJvmMemoryPlan plan = WorkerJvmMemoryPlan.of(2048);

        assertEquals(2048, plan.getTotalMb());
        assertEquals(256, plan.getMetaspaceMb());
        assertEquals(204, plan.getJvmOverheadMb());
        assertEquals(204, plan.getDirectMb());
        assertEquals(1384, plan.getHeapMb());
        assertEquals(
                2048,
                plan.getHeapMb()
                        + plan.getMetaspaceMb()
                        + plan.getJvmOverheadMb()
                        + plan.getDirectMb());
    }

    @Test
    void clampsOverheadForSmallWorkers() {
        WorkerJvmMemoryPlan plan = WorkerJvmMemoryPlan.of(600);

        assertEquals(192, plan.getJvmOverheadMb());
        assertEquals(64, plan.getDirectMb());
        assertEquals(88, plan.getHeapMb());
    }

    @Test
    void rejectsATotalThatLeavesNoHeap() {
        IllegalArgumentException failure =
                assertThrows(IllegalArgumentException.class, () -> WorkerJvmMemoryPlan.of(400));

        assertTrue(failure.getMessage().contains("heap"));
    }

    @Test
    void buildsJvmArguments() {
        List<String> arguments = WorkerJvmMemoryPlan.of(2048).jvmArguments(3);

        assertTrue(arguments.contains("-Xms1384m"));
        assertTrue(arguments.contains("-Xmx1384m"));
        assertTrue(arguments.contains("-XX:MaxMetaspaceSize=256m"));
        assertTrue(arguments.contains("-XX:MaxDirectMemorySize=204m"));
        assertTrue(arguments.contains("-XX:ActiveProcessorCount=3"));
    }
}
