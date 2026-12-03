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

package org.apache.seatunnel.engine.server.resourcemanager.dedicated;

import org.apache.seatunnel.api.annotation.Experimental;
import org.apache.seatunnel.engine.common.config.spec.WorkerSpecification;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManagerDriver;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceIDRetrievable;

/**
 * A driver that launches a worker on a host chosen by the caller.
 *
 * <p>Dedicated scheduling reserves capacity in the cluster-wide {@link DedicatedHostAllocator}
 * before launching, so the host is decided before the driver is called. A driver without an agent
 * that can start a process on a named host cannot implement this contract and therefore cannot back
 * dedicated worker mode.
 *
 * <p>The returned future follows {@link ResourceManagerDriver#requestWorker}: completion means the
 * process was launched, not that it registered with the engine.
 */
@Experimental
public interface HostAwareResourceManagerDriver<WorkerType extends ResourceIDRetrievable>
        extends ResourceManagerDriver<WorkerType> {

    /**
     * Requests and launches one worker on the supplied host.
     *
     * @param specification immutable memory, CPU and slot requirements for this worker
     * @param hostId host chosen by the placement ledger
     * @return a non-null future containing the launched worker's platform identity
     */
    CompletableFuture<WorkerType> requestWorker(WorkerSpecification specification, String hostId);
}
