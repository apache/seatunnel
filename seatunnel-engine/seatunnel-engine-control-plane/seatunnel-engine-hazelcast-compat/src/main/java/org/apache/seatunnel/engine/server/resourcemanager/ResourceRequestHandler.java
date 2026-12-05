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

import org.apache.seatunnel.engine.server.resourcemanager.allocation.strategy.SlotAllocationStrategy;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.ConcurrentMap;

/** SeaTunnel 3.1 construction entry point for batched slot requests. */
public class ResourceRequestHandler extends SlotRequestBatch {
    /** Returns the available worker using the profile type exposed by the 3.1.0 API. */
    public Optional<WorkerProfile> preCheckWorkerResource(ResourceProfile capacity) {
        return findAvailableWorker(capacity).map(WorkerProfile::forWire);
    }

    public ResourceRequestHandler(
            long jobId,
            List<ResourceProfile> profiles,
            ConcurrentMap<?, WorkerProfile> workers,
            AbstractResourceManager resources,
            SlotAllocationStrategy strategy) {
        super(jobId, profiles, workers, resources, strategy);
    }

    public org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture<
                    List<org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile>>
            request(java.util.Map<String, String> tags) {
        return allocate(tags)
                .thenApply(
                        slots ->
                                slots.stream()
                                        .map(
                                                org.apache.seatunnel.engine.server.resourcemanager
                                                                .resource.SlotProfile
                                                        ::forWire)
                                        .collect(java.util.stream.Collectors.toList()));
    }
}
