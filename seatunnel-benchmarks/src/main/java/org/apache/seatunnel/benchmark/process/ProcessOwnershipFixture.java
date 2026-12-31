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
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.master.JobMaster;
import org.apache.seatunnel.engine.server.master.ownership.OwnershipClaim;
import org.apache.seatunnel.engine.server.master.ownership.TaskGroupOwnershipChecker;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.resource.process.lease.JobProcessOwnershipBatcher;

import com.hazelcast.cluster.Address;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

/** Checks real worker grants against one pipeline's persisted slot assignments. */
public final class ProcessOwnershipFixture {
    private final JobProcessOwnershipBatcher batcher;
    private final List<OwnershipClaim> claims = new ArrayList<>();

    public ProcessOwnershipFixture(ProcessWorkerFixture worker, int count, boolean stale) {
        Address address = worker.server().getNodeEngine().getThisAddress();
        JobImmutableInformation job = PipelineSlotLookupFixture.createJob(worker.server());
        JobMaster master = PipelineSlotLookupFixture.createMaster(worker.server(), job);
        // The fixture skips JobMaster.init, which normally loads the job before slot lookups.
        ReflectionUtils.setField(master, "jobImmutableInformation", job);
        SlotProfile[] grants = worker.reserve(count);
        Map<TaskGroupLocation, SlotProfile> slots = new HashMap<>();
        for (int i = 0; i < count; i++) {
            TaskGroupLocation group = new TaskGroupLocation(job.getJobId(), 1, i);
            slots.put(group, grants[i]);
            String sequence = stale && i % 4 == 0 ? worker.newSequence() : grants[i].getSequence();
            claims.add(new OwnershipClaim(group, sequence));
        }
        master.setOwnedSlotProfiles(new PipelineLocation(job.getJobId(), 1), slots);
        batcher =
                new JobProcessOwnershipBatcher(
                        batch ->
                                CompletableFuture.completedFuture(
                                        TaskGroupOwnershipChecker.check(
                                                address, batch, id -> master, () -> false)),
                        0);
    }

    public Map<OwnershipClaim, Byte> check() {
        return batcher.check(claims).join();
    }
}
