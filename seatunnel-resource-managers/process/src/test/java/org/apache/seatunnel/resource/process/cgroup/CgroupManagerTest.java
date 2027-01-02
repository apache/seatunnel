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

package org.apache.seatunnel.resource.process.cgroup;

import org.apache.seatunnel.common.utils.ReflectionUtils;
import org.apache.seatunnel.resource.process.monitor.WorkerLoadSampler;
import org.apache.seatunnel.resource.process.monitor.WorkerLoadSnapshot.Memory;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CgroupManagerTest {
    @Test
    void oldWorkerLeavesAreObservedWithoutBeingSignalled(@TempDir Path root) throws Exception {
        Path prior = Files.createDirectory(root.resolve("seatunnel-42-old"));
        Path events = Files.writeString(prior.resolve("cgroup.events"), "populated 1");
        Path signal = Files.writeString(prior.resolve("cgroup.kill"), "0");
        CgroupManager groups = new CgroupManager(root, 500, 512);
        assertTrue(groups.hasPriorGenerations());
        Files.delete(events);
        groups.retryCleanup();
        assertTrue(groups.hasPriorGenerations());
        Files.writeString(events, "populated 0");
        groups.retryCleanup();
        assertFalse(groups.hasPriorGenerations());
        assertEquals("0", Files.readString(signal));
    }

    @Test
    void staleExitAndUsageCannotTransferToANewGeneration(@TempDir Path root) throws Exception {
        Files.writeString(root.resolve("memory.max"), "max");
        CgroupManager groups = new CgroupManager(root, 500, 512);
        WorkerLoadSampler sampler = new WorkerLoadSampler(Optional.of(groups));
        JobProcessCgroup first = activate(groups, 42L);
        assertThrows(IOException.class, sampler::sampleMemory);
        Files.writeString(first.path().resolve("memory.current"), "8192");
        Memory memory = sampler.sampleMemory();
        assertEquals(8192L, memory.usageBytes(first));
        assertThrows(UnsupportedOperationException.class, () -> memory.usage().clear());
        JobProcessCgroup next = activate(groups, 42L);
        first.close();
        assertSame(next, groups.current(42L));
        assertEquals(0, memory.usageBytes(next));
        Files.writeString(next.path().resolve("memory.current"), "2048");
        assertEquals(2048L, sampler.sampleMemory().usageBytes(next));
        assertEquals(8192L, memory.usageBytes(first));
    }

    @Test
    void failedCleanupBlocksAdmissionUntilTheLeafIsGone(@TempDir Path root) throws Exception {
        CgroupManager groups = new CgroupManager(root, 500, 512);
        JobProcessCgroup group = activate(groups, 7L);
        Path events = Files.writeString(group.path().resolve("cgroup.events"), "populated 0");
        Path memory = Files.writeString(group.path().resolve("memory.events"), "oom_kill 0");
        // Ordinary files keep this directory busy. Interrupt the retry delay deterministically.
        Thread.currentThread().interrupt();
        try {
            group.close();
        } finally {
            Thread.interrupted();
        }
        assertTrue(groups.cleanupPending());
        assertNull(groups.current(7L));
        groups.retryCleanup();
        assertTrue(groups.cleanupPending());
        Files.delete(events);
        Files.delete(memory);
        Files.delete(group.path());
        groups.retryCleanup();
        assertFalse(groups.cleanupPending());
    }

    /** Emulate a registered leaf without relying on the kernel to populate controller files. */
    @SuppressWarnings("unchecked")
    private static JobProcessCgroup activate(CgroupManager groups, long id) throws IOException {
        JobProcessCgroup group = new JobProcessCgroup(groups, id);
        Map<Long, JobProcessCgroup> live =
                (Map<Long, JobProcessCgroup>)
                        ReflectionUtils.getField(groups, "live").orElseThrow();
        live.put(id, group);
        return group;
    }
}
