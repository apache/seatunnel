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

package org.apache.seatunnel.engine.server.dag.physical;

import org.apache.seatunnel.engine.cluster.MemberEndpoint;
import org.apache.seatunnel.engine.serializer.api.DeploymentPayloadCodec;
import org.apache.seatunnel.engine.server.execution.TaskDeployState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotAllocation;
import org.apache.seatunnel.engine.server.task.TaskGroupDeployment;

import java.util.concurrent.ExecutionException;

/** Coordinator access to a task group's current slot and the worker that owns it. */
public interface TaskGroupPlacement {
    /**
     * Reads the latest distributed placement. Returns null if the pipeline has released the slot.
     */
    MemberEndpoint owner(TaskGroupLocation location);

    /** Returns whether the endpoint is currently in the member registry. */
    boolean isMember(MemberEndpoint endpoint);

    /** Returns whether the slot runs on the same member as the coordinator. */
    boolean isLocal(SlotAllocation slot);

    /** Queries the worker directly during recovery so stale coordinator state can be discarded. */
    boolean isExecuting(MemberEndpoint endpoint, TaskGroupLocation location)
            throws InterruptedException, ExecutionException;

    /**
     * Selects the deployment route before serializing any task for the worker. The returned route
     * owns both the nested task format and the call that submits this deployment attempt.
     */
    default TaskGroupPlacement forDeployment(MemberEndpoint worker) {
        return this;
    }

    /** Returns the member codec used for both the nested tasks and the remote envelope. */
    DeploymentPayloadCodec payloadCodec();

    /** Submits a deployment through the local slot without sending it over the network. */
    TaskDeployState deployLocal(SlotAllocation slot, TaskGroupDeployment deployment);

    /** Waits for the remote worker to respond to a single deployment attempt. */
    TaskDeployState deployRemote(SlotAllocation slot, TaskGroupDeployment deployment)
            throws InterruptedException, ExecutionException;

    /** Sends one cancellation request and waits for the worker's acknowledgement. */
    void cancel(MemberEndpoint endpoint, TaskGroupLocation location)
            throws InterruptedException, ExecutionException;
}
