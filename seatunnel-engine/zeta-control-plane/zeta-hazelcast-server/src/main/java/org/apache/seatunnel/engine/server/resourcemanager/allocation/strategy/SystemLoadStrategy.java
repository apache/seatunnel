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

package org.apache.seatunnel.engine.server.resourcemanager.allocation.strategy;

import org.apache.seatunnel.shade.com.google.common.collect.EvictingQueue;

import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotAssignedProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SystemLoadInfo;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;

import com.hazelcast.cluster.Address;

import java.util.Map;

/** SeaTunnel 3.1 strategy for caller-provided Hazelcast-address maps. */
public class SystemLoadStrategy extends LoadBasedSlotAllocation<Address>
        implements SlotAllocationStrategy {
    public SystemLoadStrategy() {
        super(worker -> WorkerProfile.forWire(worker).getAddress());
    }

    public SystemLoadStrategy(Map<Address, EvictingQueue<SystemLoadInfo>> load) {
        super(worker -> WorkerProfile.forWire(worker).getAddress(), load);
    }

    public void updateWorkerLoad(Address address, SystemLoadInfo load) {
        super.updateWorkerLoad(address, load);
    }

    public boolean hasLoadInfo(Address address) {
        return super.hasLoadInfo(address);
    }

    public Double calculateWeight(
            WorkerProfile worker, Map<Address, SlotAssignedProfile> assignments) {
        return super.calculateWeight(worker, assignments);
    }

    @Override
    public java.util.Optional<WorkerProfile> selectWorker(
            java.util.List<WorkerProfile> candidates) {
        return choose(new java.util.ArrayList<>(candidates)).map(WorkerProfile::forWire);
    }
}
