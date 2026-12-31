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

import java.util.Optional;

/**
 * Identifies the deployment a worker command was issued for. Capture these values when the command
 * is created and keep them unchanged across retries. A task group can be restored at the same
 * location before a delayed cancellation reaches the worker.
 *
 * <p>Implementations must expose an immutable snapshot. In particular, copy the allocation sequence
 * while the slot belongs to this deployment. Reading it later from a reused slot profile could make
 * an old command appear to belong to its replacement.
 */
public interface ExecutionRef {

    /** @return the job, pipeline and task group addressed by this command */
    TaskGroupLocation location();

    /** @return the execution ID generated for this deployment of the group */
    long executionId();

    /**
     * Identifies one assignment of a slot. Even a reassignment to the same job has a new sequence.
     *
     * @return the original sequence, or empty only for a direct local deployment without a slot
     */
    Optional<String> allocationSequence();
}
