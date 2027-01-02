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

package org.apache.seatunnel.engine.server.execution.gateway;

import org.apache.seatunnel.engine.server.task.operation.TracingOperation;

import com.hazelcast.cluster.Address;

import java.util.concurrent.CompletionStage;

/**
 * Sends operations on behalf of an executing task. The gateway selects the transport. The caller
 * decides whether to wait for a reply, attach a callback or continue without waiting.
 *
 * <p>Both methods must return stages that support {@link CompletionStage#toCompletableFuture()}.
 * Callers that wait on the converted future and callers that attach a callback to the stage must
 * observe the same invocation result or failure.
 *
 * <p>Completion follows the operation's response contract. For example, an acknowledgement of a
 * barrier trigger may precede the asynchronous snapshot. Losing the reply alone does not make it
 * safe to repeat the operation. Local IPC enqueue is insufficient to acknowledge a remote
 * invocation. For a final checkpoint notification, the response acknowledges the master's handling
 * of the request. The coordinator decides checkpoint completion independently.
 */
public interface TaskOperationGateway {

    /**
     * Invokes the current master with the caller's tracing context.
     *
     * @param operation the request to submit
     * @param <R> the response type defined by the operation
     * @return a stage for the master invocation, including any exceptional completion
     */
    <R> CompletionStage<R> sendToMaster(TracingOperation operation);

    /**
     * Invokes the worker selected for the destination task. The member address locates the worker.
     * The operation identifies the recipient within that worker, even for a local invocation.
     *
     * @param operation the request carrying the recipient and tracing context
     * @param member the worker that hosts the recipient
     * @param <R> the response type defined by the operation
     * @return a stage for the worker invocation, including any exceptional completion
     */
    <R> CompletionStage<R> sendToMember(TracingOperation operation, Address member);
}
