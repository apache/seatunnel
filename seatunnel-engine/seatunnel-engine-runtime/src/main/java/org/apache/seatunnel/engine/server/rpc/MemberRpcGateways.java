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
import org.apache.seatunnel.engine.serializer.api.DeploymentPayloadCodec;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointTaskGateway;
import org.apache.seatunnel.engine.server.dag.physical.TaskGroupVertex;
import org.apache.seatunnel.engine.server.event.JobEventReporter;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.metrics.WorkerMetricQueries;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManagerGateway;
import org.apache.seatunnel.engine.server.service.jar.ConnectorArtifactGateway;

import java.util.concurrent.Future;
import java.util.function.Function;

/** Member-to-member calls bound to a transport for the lifetime of one engine process. */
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

    /** Returns a checkpoint transport that resolves each task's current owner before dispatch. */
    CheckpointTaskGateway checkpointTasks(Function<TaskGroupLocation, MemberEndpoint> taskOwners);

    /**
     * Returns the encoder for task deployment over this transport and the matching worker decoder.
     */
    DeploymentPayloadCodec payloadCodec();
}
