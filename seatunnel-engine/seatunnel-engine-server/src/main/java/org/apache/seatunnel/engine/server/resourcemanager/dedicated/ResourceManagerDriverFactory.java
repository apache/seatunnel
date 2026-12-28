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
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManagerDriver;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceIDRetrievable;

/**
 * Creates the platform driver owned by one job.
 *
 * <p>Application Mode receives one already-built driver for the whole application. Dedicated mode
 * gives every job its own driver and worker group, so the coordinator needs to create a driver per
 * job instead of passing a finished instance.
 *
 * @param <WorkerType> platform identity of a launched worker
 */
@Experimental
@FunctionalInterface
public interface ResourceManagerDriverFactory<WorkerType extends ResourceIDRetrievable> {

    /**
     * Creates the driver for one job.
     *
     * @param jobId job that will own the driver and its workers
     * @return a new driver, closed by the caller through the job's resource lifecycle
     */
    ResourceManagerDriver<WorkerType> create(long jobId);
}
