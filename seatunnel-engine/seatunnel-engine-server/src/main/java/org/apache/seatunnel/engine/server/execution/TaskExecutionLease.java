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

/**
 * Checks ownership at the point of an external effect. Asynchronous work carries the originating
 * task's lease explicitly, even when a queue or timer runs on another thread.
 */
@FunctionalInterface
public interface TaskExecutionLease {
    TaskExecutionLease UNRESTRICTED = () -> {};

    /** Wait for a fresh grant or fail if the owner lost the execution. */
    void awaitPermission();

    /** Bind a single checkpoint decision. A retained execution can only use this permission. */
    default TaskExecutionLease checkpoint(long checkpointId, boolean completed) {
        return this;
    }

    /** Standalone tasks and tests may have no runtime context. */
    static TaskExecutionLease forTask(Task task) {
        TaskExecutionContext context = task == null ? null : task.getExecutionContext();
        if (context == null) {
            return UNRESTRICTED;
        }
        TaskExecutionLease lease = context.getExecutionLease();
        if (lease == null && context.isIsolatedProcess()) {
            throw new IllegalStateException("Missing execution lease for isolated task");
        }
        return lease == null ? UNRESTRICTED : lease;
    }
}
