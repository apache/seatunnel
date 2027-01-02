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

package org.apache.seatunnel.engine.server.task.operation;

import org.apache.seatunnel.engine.server.TaskExecutionService;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;

/**
 * Provides local task execution and task group state checks for an incoming {@link
 * WorkerTaskOperation}. The {@link
 * org.apache.seatunnel.engine.server.execution.gateway.TaskOperationGateway} sends outgoing
 * operations.
 *
 * <p>A cluster member or an executor outside the cluster can bind its own implementation to the
 * invocation. Dispatch and the handler use that same binding.
 */
public interface TaskOperationService {

    /** @return the local service that dispatches operations and resolves their recipient tasks */
    TaskExecutionService getTaskExecutionService();

    /**
     * Checks the cluster's view of the group when a handler decides whether to retry a lookup. A
     * missing local context alone does not establish that the group has ended. For the local
     * context check, see {@link TaskExecutionService#isTaskGroupEnded(TaskGroupLocation)}.
     *
     * @param taskGroupLocation group whose state is being checked
     * @return {@code true} if the cluster records a terminal state for the group, or {@code false}
     *     if the recorded state is nonterminal or no state is recorded
     */
    boolean taskIsEnded(TaskGroupLocation taskGroupLocation);
}
