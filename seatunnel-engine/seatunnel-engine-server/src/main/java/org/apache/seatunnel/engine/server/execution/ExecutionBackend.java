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

package org.apache.seatunnel.engine.server.execution;

import org.apache.seatunnel.engine.server.task.TaskGroupImmutableInformation;

import java.util.concurrent.CompletionStage;

/**
 * Executes task-group commands on a worker. The engine owns slot allocation and release. The
 * backend uses the original execution reference to keep a late command from reaching a replacement
 * at the same location.
 *
 * <p>Deployment, termination and disposal of the task context have different completion points. A
 * finished task may still need its context to handle a checkpoint notification.
 */
public interface ExecutionBackend extends AutoCloseable {

    /**
     * Deploys the group once for the given target. Call {@link ExecutionRef#validateAgainst} before
     * admission. Only the original execution can acknowledge a replay. An active group at the same
     * location with a different ID is a conflict. After a lost response, resolve the original
     * attempt before retrying. Never infer termination or generate a new ID from a timeout.
     *
     * @param info task definitions and deployment identity supplied by the engine
     * @param target original assignment, with the same group and execution ID as {@code info}
     * @return the deployment outcome. Only a worker that still owns the request may report {@link
     *     TaskDeployState#pending()}. Task completion is reported separately.
     */
    TaskDeployState deploy(TaskGroupImmutableInformation info, ExecutionRef target);

    /**
     * Requests cancellation of the specified deployment. If cancellation wins a race with startup,
     * the deployment must not become runnable. Returning acknowledges the request only. Report
     * termination against the original execution separately. Repeating the request is harmless.
     *
     * @param target execution to stop, even if a new execution already occupies its location
     */
    void cancel(ExecutionRef target);

    /**
     * Discards the retained context once its callbacks are no longer needed. A replacement at the
     * same location must survive both the first request and every replay of this cleanup.
     *
     * @param target the same execution on initial delivery and on retries
     * @return a stage that succeeds only after removal or confirmation that this context is absent.
     *     An active execution or an unconfirmed removal must not be acknowledged as cleaned.
     */
    CompletionStage<Void> cleanAsync(ExecutionRef target);

    /** Stops accepting commands and closes backend-owned resources. Repeated calls are harmless. */
    @Override
    void close();
}
