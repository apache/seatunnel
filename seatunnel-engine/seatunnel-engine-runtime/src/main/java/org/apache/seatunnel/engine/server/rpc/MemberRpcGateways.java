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

package org.apache.seatunnel.engine.server.rpc;

import org.apache.seatunnel.engine.cluster.MemberEndpoint;
import org.apache.seatunnel.engine.rpc.CheckpointTaskGateway;
import org.apache.seatunnel.engine.rpc.ConnectorArtifactGateway;
import org.apache.seatunnel.engine.rpc.ResourceManagerGateway;
import org.apache.seatunnel.engine.rpc.WorkerExecutionGateway;
import org.apache.seatunnel.engine.rpc.WorkerTaskGateway;
import org.apache.seatunnel.engine.serializer.api.DeploymentPayloadCodec;
import org.apache.seatunnel.engine.server.dag.physical.TaskGroupVertex;
import org.apache.seatunnel.engine.server.event.JobEventReporter;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.metrics.WorkerMetricQueries;

import java.util.concurrent.Future;
import java.util.function.Function;

/**
 * Outgoing services selected for one running member. Workers report execution state to the
 * coordinator, while the coordinator sends scheduling and checkpoint commands to task owners.
 * Callers borrow these gateways from the member; the member owns the underlying transport and
 * closes it during shutdown.
 *
 * <p>A peer can leave or change roles after its endpoint is resolved. An invocation with a lost
 * acknowledgement may already have taken effect; each operation's caller decides whether another
 * attempt is safe.
 */
public interface MemberRpcGateways {
    /** Factory for scheduled task groups of this coordinator. */
    TaskGroupVertex.Factory planVertices();

    /**
     * Releases a terminal task group's execution context on its assigned worker.
     *
     * @param worker endpoint captured in the pipeline cleanup record
     * @param taskGroup task group whose context can be discarded
     * @return completion of the worker's cleanup request; a failed request leaves the task group
     *     pending for the next cleanup pass
     */
    Future<Void> clearTaskGroup(MemberEndpoint worker, TaskGroupLocation taskGroup);

    /** Binds collection of and decoding of this cluster's worker metrics. */
    WorkerMetricQueries workerMetrics();

    /** Returns the transport for reporting job events from this member. */
    JobEventReporter eventReporter();

    /** Returns the transport for distributing and cleaning up connector artifacts. */
    ConnectorArtifactGateway connectorArtifacts();

    /** Returns the cluster transport for the elected coordinator's slot allocator. */
    ResourceManagerGateway resourceManagerGateway();

    /** Returns the transport for one worker task, owned by its execution context. */
    WorkerTaskGateway workerTaskGateway();

    /** Returns the worker's task execution reporting transport. */
    WorkerExecutionGateway workerExecutionGateway();

    /**
     * Binds checkpoint commands to a job's current task owners.
     *
     * @param taskOwners resolves the latest worker endpoint for a task group at dispatch time
     * @return the gateway scoped to that placement lookup
     */
    CheckpointTaskGateway checkpointTasks(Function<TaskGroupLocation, MemberEndpoint> taskOwners);

    /**
     * Returns the encoder for task deployment over this transport and the matching worker decoder.
     */
    DeploymentPayloadCodec payloadCodec();
}
