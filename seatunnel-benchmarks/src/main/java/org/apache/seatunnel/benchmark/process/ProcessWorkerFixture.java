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

package org.apache.seatunnel.benchmark.process;

import org.apache.seatunnel.benchmark.SeaTunnelEnvironmentContext;
import org.apache.seatunnel.common.utils.ReflectionUtils;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.runtime.ExecutionMode;
import org.apache.seatunnel.engine.common.runtime.WorkerExecutionMode;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.service.slot.SlotService;
import org.apache.seatunnel.resource.process.SeaTunnelProcessWorker;

import com.hazelcast.instance.impl.HazelcastInstanceImpl;

import java.util.UUID;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/** One real member with a process slot service. Slot reservation alone never launches a child. */
public class ProcessWorkerFixture extends SeaTunnelEnvironmentContext implements AutoCloseable {
    private int slotCount;
    private int jobCount;

    public void start(int slots, int jobs) throws Exception {
        if (slots <= 0 || jobs <= 0 || jobs > slots) {
            throw new IllegalArgumentException("At least one slot per job is required");
        }
        slotCount = slots;
        jobCount = jobs;
        setUp();
        try {
            // Reconcile the empty worker before installing any unpublished benchmark grants.
            server().awaitCoordinatorService(30_000).getResourceManager();
            // Isolate local requests from the periodic heartbeat. Lookup trials publish explicitly.
            ScheduledExecutorService heartbeat =
                    (ScheduledExecutorService)
                            ReflectionUtils.getField(slots(), "scheduledExecutorService")
                                    .orElseThrow();
            heartbeat.shutdown();
            if (!heartbeat.awaitTermination(30, TimeUnit.SECONDS)) {
                throw new IllegalStateException("Slot heartbeat did not stop");
            }
            if (!slots().getWorkerProfile().accepts(1L)) {
                throw new IllegalStateException(
                        "Process worker unavailable: "
                                + slots().getWorkerProfile().processSummary());
            }
        } catch (Exception | Error failure) {
            close();
            throw failure;
        }
    }

    @Override
    protected SeaTunnelConfig createSeaTunnelConfig(String name) {
        SeaTunnelConfig config = super.createSeaTunnelConfig(name);
        config.getHazelcastConfig().setProperty("hazelcast.logging.type", "none");
        EngineConfig engine = config.getEngineConfig();
        engine.setMode(ExecutionMode.CLUSTER);
        engine.setWorkerResourceManager(WorkerExecutionMode.PROCESS);
        engine.getSlotServiceConfig().setSlotNum(slotCount);
        engine.setJobProcessLimit(jobCount);
        engine.setJobProcessMaxSlots(0);
        engine.setJobProcessMaxConcurrentStarts(0);
        engine.setJobProcessHeapMb(128);
        engine.setWorkerLoadSampleIntervalMs(300_000);
        engine.setWorkerLoadMaxSampleAgeMs(600_000);
        engine.setWorkerLoadMaxSystemCpuUsage(1);
        engine.setWorkerLoadMaxSystemMemoryUsage(1);
        engine.setWorkerLoadMaxJvmHeapUsage(1);
        engine.setWorkerLoadMaxDiskUsage(1);
        return config;
    }

    public SeaTunnelProcessWorker server() {
        HazelcastInstanceImpl instance = (HazelcastInstanceImpl) getMiniCluster();
        return instance.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
    }

    public SlotService slots() {
        return server().getSlotService();
    }

    /** Bind the token to the same worker incarnation as a process slot request from the master. */
    public String newSequence() {
        String member = server().getNodeEngine().getLocalMember().getUuid().toString();
        return SlotProfile.allocationSequence(UUID.randomUUID().toString(), member);
    }

    /** Distribute fixed slots evenly over the configured job reservations. */
    public SlotProfile[] reserve(int count) {
        SlotService slots = slots();
        ResourceProfile request = new ResourceProfile();
        SlotProfile[] grants = new SlotProfile[count];
        for (int i = 0; i < count; i++) {
            grants[i] =
                    slots.requestSlot(1L + i % jobCount, request, newSequence(), 128)
                            .getSlotProfile();
            if (grants[i] == null) {
                throw new IllegalStateException(
                        "Slot " + i + " unavailable: " + slots.getWorkerProfile().processSummary());
            }
        }
        return grants;
    }

    @Override
    public void close() throws Exception {
        if (getMiniCluster() != null) {
            tearDown();
        }
    }
}
