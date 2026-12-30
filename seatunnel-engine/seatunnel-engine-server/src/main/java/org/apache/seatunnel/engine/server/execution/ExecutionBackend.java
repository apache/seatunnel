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
 * Worker-local execution commands. Admission, recovery probes and telemetry have independent
 * lifetimes. No command needs the calling service or a cluster transport.
 */
public interface ExecutionBackend extends AutoCloseable {
    /** A successful result acknowledges deployment, not completion. */
    TaskDeployState deploy(TaskGroupImmutableInformation info, SlotAllocation allocation);

    /** A delayed cancellation must not reach a replacement at the same location. */
    void cancel(TaskGroupLocation location, Long executionId);

    /** Complete only after removing the named execution or proving it is no longer retained. */
    CompletionStage<Void> cleanAsync(TaskGroupLocation location, long executionId);

    @Override
    void close();
}
