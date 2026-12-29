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
 * Sends operations from an executing task. Both the member transport and the worker IPC client
 * return their original futures through the JDK contract.
 */
public interface TaskOperationGateway {

    /**
     * Invokes the current coordinator.
     *
     * @param operation task operation with its tracing context
     * @param <ResponseT> type of the operation response
     * @return the transport's asynchronous response
     */
    <ResponseT> CompletionStage<ResponseT> sendToMaster(TracingOperation operation);

    /**
     * Invokes the worker assigned by the scheduler, including a peer on the same member.
     *
     * @param operation task operation with its tracing context
     * @param member address of the receiving worker
     * @param <ResponseT> type of the operation response
     * @return the transport's asynchronous response
     */
    <ResponseT> CompletionStage<ResponseT> sendToMember(TracingOperation operation, Address member);
}
