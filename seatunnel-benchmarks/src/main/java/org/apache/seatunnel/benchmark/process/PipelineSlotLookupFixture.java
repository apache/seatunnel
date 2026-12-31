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

import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.utils.IdGenerator;
import org.apache.seatunnel.engine.core.dag.logical.LogicalDag;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;
import org.apache.seatunnel.engine.server.CoordinatorService;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.master.JobMaster;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;

import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.spi.impl.NodeEngine;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** Persist one real pipeline assignment and advertise its worker before any timed lookup. */
public final class PipelineSlotLookupFixture {
    private final JobMaster master;
    private final TaskGroupLocation[] groups;
    private final SlotProfile[] grants;
    private final SlotProfile[] resolved;

    public PipelineSlotLookupFixture(ProcessWorkerFixture worker, int groupCount) {
        grants = worker.reserve(groupCount);
        groups = new TaskGroupLocation[groupCount];
        resolved = new SlotProfile[groupCount];
        Map<TaskGroupLocation, SlotProfile> pipeline = new HashMap<>();
        for (int i = 0; i < groupCount; i++) {
            groups[i] = new TaskGroupLocation(1L, 1, i);
            pipeline.put(groups[i], grants[i]);
        }

        master = createMaster(worker.server(), createJob(worker.server()));
        master.getResourceManager().heartbeat(worker.slots().getWorkerProfile());
        master.setOwnedSlotProfiles(groups[0].getPipelineLocation(), pipeline);
    }

    static JobImmutableInformation createJob(SeaTunnelServer server) {
        return new JobImmutableInformation(
                1L,
                "slot-lookup",
                false,
                server.getNodeEngine().getSerializationService(),
                new LogicalDag(new JobConfig(), new IdGenerator()),
                List.of(),
                List.of());
    }

    /** Use the running coordinator's stores and resource manager without submitting a job. */
    static JobMaster createMaster(SeaTunnelServer server, JobImmutableInformation job) {
        NodeEngine node = server.getNodeEngine();
        HazelcastInstance member = node.getHazelcastInstance();
        CoordinatorService coordinator = server.getCoordinatorService();
        return new JobMaster(
                1L,
                node.getSerializationService().toData(job),
                node,
                server.getMonitorService(),
                coordinator.getResourceManager(),
                coordinator.getJobHistoryService(),
                member.getMap(Constant.IMAP_RUNNING_JOB_STATE),
                member.getMap(Constant.IMAP_STATE_TIMESTAMPS),
                member.getMap(Constant.IMAP_OWNED_SLOT_PROFILES),
                member.getMap(Constant.IMAP_RUNNING_JOB_INFO),
                coordinator.getEngineConfig(),
                server);
    }

    public SlotProfile[] deploymentSlots() {
        Map<TaskGroupLocation, SlotProfile> slots =
                master.getPipelineSlots(groups[0].getPipelineLocation());
        for (int i = 0; i < groups.length; i++) {
            resolved[i] = slots.get(groups[i]);
        }
        return resolved;
    }

    public SlotProfile[] failoverSlots() {
        Map<TaskGroupLocation, SlotProfile> slots =
                master.getPipelineSlots(groups[0].getPipelineLocation());
        for (int i = 0; i < groups.length; i++) {
            SlotProfile grant = slots.get(groups[i]);
            resolved[i] =
                    grant != null && master.getResourceManager().slotActiveCheck(grant)
                            ? grant
                            : null;
        }
        return resolved;
    }

    public void verify() {
        for (int i = 0; i < groups.length; i++) {
            if (!grants[i].equals(resolved[i])
                    || groups[i].getJobId() != resolved[i].getOwnerJobID()) {
                throw new IllegalStateException("Wrong assignment for " + groups[i]);
            }
            resolved[i] = null;
        }
    }
}
