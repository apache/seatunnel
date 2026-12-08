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
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerResources;
import org.apache.seatunnel.engine.server.utils.WorkerLoadScoring;

import lombok.Getter;
import lombok.Setter;

import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;

/** LoadBasedSlotAllocation is a strategy that selects the worker with the lowest system load. */
public class LoadBasedSlotAllocation<K> implements WorkerSelection {
    private final Function<WorkerResources, K> workerKey;

    @Override
    public void resetAssignments() {
        workerAssignedSlots = new ConcurrentHashMap<>();
    }

    private final Map<K, EvictingQueue<SystemLoadInfo>> workerLoadMap;

    @Getter @Setter private Map<K, SlotAssignedProfile> workerAssignedSlots;

    public LoadBasedSlotAllocation(
            Function<WorkerResources, K> workerKey,
            Map<K, EvictingQueue<SystemLoadInfo>> workerLoadMap) {
        this.workerKey = workerKey;
        this.workerLoadMap = workerLoadMap;
    }

    public LoadBasedSlotAllocation(Function<WorkerResources, K> workerKey) {
        this(workerKey, new ConcurrentHashMap<>());
    }

    @Override
    public void recordLoad(WorkerResources worker) {
        if (worker.getSystemLoadInfo() != null) {
            updateWorkerLoad(workerKey.apply(worker), worker.getSystemLoadInfo());
        }
    }

    public void updateWorkerLoad(K address, SystemLoadInfo systemLoadInfo) {
        workerLoadMap.computeIfAbsent(address, k -> EvictingQueue.create(5)).add(systemLoadInfo);
    }

    /**
     * Returns whether at least one load sample has been collected for the given worker. A worker
     * without load samples gets the lowest weight in {@link #selectWorker}, so callers that need
     * load-based allocation decisions can wait on this signal.
     */
    public boolean hasLoadInfo(K address) {
        EvictingQueue<SystemLoadInfo> loadInfo = workerLoadMap.get(address);
        return loadInfo != null && !loadInfo.isEmpty();
    }

    @Override
    public Optional<WorkerResources> choose(List<WorkerResources> availableWorkers) {
        Optional<WorkerResources> workerProfile =
                availableWorkers.stream()
                        .max(
                                Comparator.comparingDouble(
                                        w -> calculateWeight(w, workerAssignedSlots)));

        workerProfile.ifPresent(
                profile -> {
                    workerAssignedSlots.merge(
                            workerKey.apply(profile),
                            new SlotAssignedProfile(0.0, 1, profile.getAssignedSlots().length),
                            (oldVal, newVal) ->
                                    new SlotAssignedProfile(
                                            oldVal.getSingleSlotUseResource(),
                                            oldVal.getCurrentTaskAssignedSlotsNum() + 1,
                                            oldVal.getAssignedSlotsNum()));
                });
        return workerProfile;
    }

    public Double calculateWeight(
            WorkerResources workerProfile, Map<K, SlotAssignedProfile> workerAssignedSlots) {
        WorkerLoadScoring<K> systemLoadCalculate = new WorkerLoadScoring<>(workerKey);
        return systemLoadCalculate.calculate(
                workerLoadMap.get(workerKey.apply(workerProfile)),
                workerProfile,
                workerAssignedSlots);
    }
}
