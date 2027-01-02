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

package org.apache.seatunnel.engine.server.common.statestore.checkpoint;

import org.apache.seatunnel.engine.server.checkpoint.handover.FinalCheckpointRecord;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;

/**
 * Authoritative final checkpoint state for a pipeline. An update or cleanup must identify the
 * revision it owns. A delayed write must never re-create a removed pipeline.
 */
public interface FinalCheckpointStateStore {
    /** Returns the durable revision, or {@code null} for an untracked pipeline. */
    FinalCheckpointRecord get(PipelineLocation pipeline);

    /** Publishes the first revision only when there is no owner. */
    boolean create(PipelineLocation pipeline, FinalCheckpointRecord initial);

    /** Publishes a new revision only while the expected revision is still current. */
    boolean replace(
            PipelineLocation pipeline, FinalCheckpointRecord expected, FinalCheckpointRecord next);

    /** Clear only the job incarnation that scheduled cleanup, even when a job ID was reused. */
    void removeIfOwned(PipelineLocation pipeline, long initializationTimestamp);

    /** Verify ownership of a final barrier before allowing a task to prepare its transaction. */
    boolean acceptsBarrier(TaskGroupLocation group, long executionId, long timestamp);
}
