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

import org.apache.seatunnel.common.utils.ReflectionUtils;
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;
import org.apache.seatunnel.engine.server.dag.physical.PhysicalPlan;
import org.apache.seatunnel.engine.server.dag.physical.PhysicalVertex;
import org.apache.seatunnel.engine.server.dag.physical.SubPlan;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupDefaultImpl;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.master.JobMaster;
import org.apache.seatunnel.engine.server.master.ownership.OwnershipClaim;
import org.apache.seatunnel.engine.server.master.ownership.TaskGroupOwnershipChecker;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.resource.process.lease.JobProcessOwnershipBatcher;

import com.hazelcast.cluster.Member;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.IMap;
import com.hazelcast.spi.impl.NodeEngine;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

/**
 * A running pipeline with real worker grants and persisted deployment IDs, without launching tasks.
 */
public final class ProcessOwnershipFixture {
    private final JobProcessOwnershipBatcher batcher;
    private final List<OwnershipClaim> claims = new ArrayList<>();

    public ProcessOwnershipFixture(ProcessWorkerFixture worker, int count, boolean stale) {
        NodeEngine node = worker.server().getNodeEngine();
        Member member = node.getLocalMember();
        HazelcastInstance instance = node.getHazelcastInstance();
        IMap<Object, Object> states = instance.getMap(Constant.IMAP_RUNNING_JOB_STATE);
        IMap<Object, Object> timestamps = instance.getMap(Constant.IMAP_STATE_TIMESTAMPS);
        JobImmutableInformation job = PipelineSlotLookupFixture.createJob(worker.server());
        JobMaster master = PipelineSlotLookupFixture.createMaster(worker.server(), job);
        Map<TaskGroupLocation, SlotProfile> slots = new HashMap<>();
        List<PhysicalVertex> vertices = new ArrayList<>();
        long now = System.currentTimeMillis();
        for (int i = 0; i < count; i++) {
            TaskGroupLocation group = new TaskGroupLocation(job.getJobId(), 1, i);
            SlotProfile grant =
                    worker.slots()
                            .requestSlot(job.getJobId(), new ResourceProfile())
                            .getSlotProfile();
            slots.put(group, grant);
            long execution = i + 1L;
            states.set(group, ExecutionState.RUNNING);
            states.set(PhysicalVertex.executionIdKey(group), execution);
            vertices.add(
                    new PhysicalVertex(
                            i,
                            count,
                            new TaskGroupDefaultImpl(group, "worker", List.of()),
                            instance.getFlakeIdGenerator(Constant.SEATUNNEL_ID_GENERATOR_NAME),
                            1,
                            1,
                            List.of(),
                            List.of(),
                            job,
                            now,
                            node,
                            states,
                            timestamps));
            claims.add(
                    new OwnershipClaim(
                            group,
                            grant.getSequence(),
                            stale && i % 4 == 0 ? execution - 1 : execution,
                            false));
        }
        var executor = worker.server().getMonitorService();
        SubPlan pipeline =
                new SubPlan(
                        1,
                        1,
                        now,
                        vertices,
                        List.of(),
                        job,
                        executor,
                        states,
                        timestamps,
                        Map.of());
        PhysicalPlan plan =
                new PhysicalPlan(List.of(pipeline), executor, job, now, states, timestamps);
        ReflectionUtils.setField(master, "physicalPlan", plan);
        master.setOwnedSlotProfiles(pipeline.getPipelineLocation(), slots);
        batcher =
                new JobProcessOwnershipBatcher(
                        batch ->
                                CompletableFuture.completedFuture(
                                        TaskGroupOwnershipChecker.check(
                                                member.getAddress(),
                                                member.getUuid(),
                                                batch,
                                                id -> master,
                                                () -> false)),
                        0);
    }

    public Map<OwnershipClaim, Byte> check() {
        return batcher.check(claims).join();
    }
}
