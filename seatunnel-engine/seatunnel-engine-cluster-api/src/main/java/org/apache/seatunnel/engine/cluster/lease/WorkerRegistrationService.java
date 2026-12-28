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

package org.apache.seatunnel.engine.cluster.lease;

import org.apache.seatunnel.api.annotation.Experimental;

/**
 * Membership calls a remote worker makes against the coordination service.
 *
 * <p>The methods match {@code ArbitratedCoordinator} exactly, so the coordinator implements this
 * interface without an adapter and the RPC handlers registered over it run the same code whatever
 * transport delivered the call. A worker never touches the lease manager directly once the quorum
 * control plane is active: every registration and heartbeat is committed through the coordinator.
 */
@Experimental
public interface WorkerRegistrationService {

    /**
     * Registers or renews a worker process.
     *
     * @param workerId stable worker identity
     * @param processInstanceId identity of the process that is registering
     * @param address address used by the control plane
     * @return the registration decision
     */
    WorkerLeaseManager.RegistrationResult registerWorker(
            String workerId, String processInstanceId, String address);

    /**
     * Renews a worker lease.
     *
     * @param workerId worker identity
     * @param processInstanceId process that sends the heartbeat
     * @param epoch epoch returned by registration
     * @return the heartbeat decision
     */
    WorkerLeaseManager.HeartbeatResult heartbeat(
            String workerId, String processInstanceId, long epoch);
}
