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

package org.apache.seatunnel.engine.server.resourcemanager;

import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;

import com.hazelcast.map.IMap;
import com.hazelcast.spi.impl.NodeEngine;
import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

@Slf4j
public class StandaloneResourceManager extends AbstractResourceManager {

    public StandaloneResourceManager(NodeEngine nodeEngine, EngineConfig engineConfig) {
        super(nodeEngine, engineConfig);
    }

    /** Synchronizes existing worker slots without creating external worker processes. */
    @Override
    public synchronized void init() {
        log.info("Init standalone ResourceManager");
        try {
            super.init();
            releaseUnpublishedProcessSlots();
        } catch (RuntimeException e) {
            // Keep the original exception type visible to callers and log-based alerting; only add
            // the cleanup failure as a suppressed exception.
            try {
                close();
            } catch (RuntimeException cleanupFailure) {
                e.addSuppressed(cleanupFailure);
            }
            throw e;
        }
    }

    /**
     * Reconciles the takeover snapshot before the coordinator can grant new slots. A master may
     * have stopped after the worker reserved capacity but before it published the pipeline's
     * assignments. No child exists yet to expire that reservation.
     *
     * <p>Never run this on a heartbeat or a placement refresh. In those paths an unpublished grant
     * may belong to an in-flight request from this master.
     */
    private void releaseUnpublishedProcessSlots() {
        Map<Long, Set<SlotProfile>> unclaimed = new HashMap<>();
        for (WorkerProfile worker : registerWorker.values()) {
            if (!worker.isProcessWorker()) {
                continue;
            }
            for (SlotProfile slot : worker.getAssignedSlots()) {
                unclaimed
                        .computeIfAbsent(slot.getOwnerJobID(), ignored -> new HashSet<>())
                        .add(slot);
            }
        }
        if (unclaimed.isEmpty()) {
            return;
        }

        IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> published =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_OWNED_SLOT_PROFILES);
        for (Map<TaskGroupLocation, SlotProfile> pipeline : published.values()) {
            pipeline.forEach(
                    (group, slot) -> {
                        Set<SlotProfile> grants = unclaimed.get(group.getJobId());
                        if (grants != null) {
                            // SlotProfile equality includes the worker, slot id and grant sequence.
                            grants.remove(slot);
                        }
                    });
        }
        if (!nodeEngine.getThisAddress().equals(nodeEngine.getMasterAddress())) {
            return;
        }
        List<CompletableFuture<Void>> releases = new ArrayList<>();
        unclaimed.forEach(
                (jobId, slots) -> {
                    if (!slots.isEmpty()) {
                        log.info(
                                "Releasing {} unpublished slot grants for job {}",
                                slots.size(),
                                jobId);
                        releases.add(releaseResources(jobId, new ArrayList<>(slots)));
                    }
                });
        CompletableFuture.allOf(releases.toArray(new CompletableFuture[0])).join();
    }
}
