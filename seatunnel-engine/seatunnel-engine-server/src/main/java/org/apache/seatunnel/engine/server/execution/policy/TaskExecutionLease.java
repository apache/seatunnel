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

package org.apache.seatunnel.engine.server.execution.policy;

import org.apache.seatunnel.engine.server.execution.Task;
import org.apache.seatunnel.engine.server.execution.TaskExecutionContext;

import java.util.Optional;

/**
 * Controls access to external sink resources for one task. The lease follows the task to timer
 * callbacks and asynchronous error writers without relying on thread-local or JVM-wide state.
 */
@FunctionalInterface
public interface TaskExecutionLease {

    TaskExecutionLease UNRESTRICTED = () -> {};

    /** Waits for confirmed ownership or fails if this execution can no longer write. */
    void awaitPermission();

    /**
     * Returns the original connector object after checking ownership. Preserving its concrete type
     * is necessary for optional capabilities such as schema evolution and multi-table writes.
     *
     * @param resource writer, committer or callback owned by the task
     * @param <ResourceT> connector resource type
     * @return the same resource, ready for immediate use
     */
    default <ResourceT> ResourceT acquire(ResourceT resource) {
        awaitPermission();
        return resource;
    }

    /** Standalone tasks and lifecycles constructed without an execution context run directly. */
    static TaskExecutionLease forTask(Task task) {
        return forContext(task == null ? null : task.getExecutionContext());
    }

    /** Resolve the same lease for asynchronous writers without retaining the task. */
    static TaskExecutionLease forContext(TaskExecutionContext context) {
        return Optional.ofNullable(context)
                .map(TaskExecutionContext::getExecutionPolicy)
                .map(TaskExecutionPolicy::getLease)
                .orElse(UNRESTRICTED);
    }
}
