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

package org.apache.seatunnel.resource.process.worker;

import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.TaskExecutionService;
import org.apache.seatunnel.engine.server.service.slot.SlotService;
import org.apache.seatunnel.resource.process.ProcessResourceManager;
import org.apache.seatunnel.resource.process.ProcessResourceManagerDriver;
import org.apache.seatunnel.resource.process.cgroup.CgroupManager;
import org.apache.seatunnel.resource.process.worker.lifecycle.ProcessLauncher;

import com.hazelcast.internal.serialization.InternalSerializationService;

import java.util.Optional;

/**
 * Parent member for process execution. Only the worker services change. A combined member retains
 * the standard coordinator and registers exactly one Hazelcast address.
 */
public final class SeaTunnelProcessWorker extends SeaTunnelServer {

    private ProcessResourceManager manager;

    /** Retains the member configuration until the node engine is initialized. */
    public SeaTunnelProcessWorker(SeaTunnelConfig config) {
        super(config);
    }

    /**
     * Shares one local manager between slot admission and task deployment. Starting the worker
     * starts the watch. Child JVMs are allocated lazily on the first deployment of each job.
     */
    @Override
    protected TaskExecutionService createTaskExecutionService() {
        EngineConfig config = getSeaTunnelConfig().getEngineConfig();
        Optional<CgroupManager> groups = CgroupManager.from(config);
        ProcessLauncher launcher =
                new ProcessLauncher(
                        config,
                        (InternalSerializationService) getNodeEngine().getSerializationService(),
                        getNodeEngine().getThisAddress().getPort(),
                        groups);
        manager =
                new ProcessResourceManager(
                        this,
                        new ProcessResourceManagerDriver(launcher),
                        groups,
                        state ->
                                getTaskExecutionService()
                                        .notifyTaskStatusToMaster(
                                                state.getTaskGroupLocation(), state));
        return new WorkerTaskExecutionService(this, manager);
    }

    /** Slot reservations and execution attempts share the worker's process manager. */
    @Override
    protected SlotService createSlotService() {
        return new ProcessSlotService(
                getNodeEngine(),
                getTaskExecutionService(),
                getSeaTunnelConfig().getEngineConfig().getSlotServiceConfig(),
                manager);
    }
}
