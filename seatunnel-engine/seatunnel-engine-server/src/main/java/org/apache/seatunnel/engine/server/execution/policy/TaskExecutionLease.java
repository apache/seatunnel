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

/**
 * Checks whether one execution may perform its next external operation.
 *
 * <p>Keep the originating lease with queued work, including timer callbacks and asynchronous
 * writers. Looking up the current task by location at callback time could give a previous execution
 * permission to write on behalf of its replacement.
 *
 * <p>A retained checkpoint callback must follow the coordinator's decision for the original
 * participant and checkpoint. That decision cannot renew a revoked lease for ordinary writes. A
 * write lease alone never authorizes settlement of an earlier execution's transactions.
 */
@FunctionalInterface
public interface TaskExecutionLease {

    /** Used by worker threads that do not require an external grant to write. */
    TaskExecutionLease UNRESTRICTED = () -> {};

    /**
     * Waits within the lease's deadline for permission to proceed. Check immediately before each
     * external call. A successful check cannot authorize a later call in the same batch or undo a
     * call already sent to the destination.
     *
     * @throws IllegalStateException if permission is revoked, the wait expires or the thread is
     *     interrupted. On interruption, restore the interrupt flag before throwing.
     */
    void awaitPermission();
}
