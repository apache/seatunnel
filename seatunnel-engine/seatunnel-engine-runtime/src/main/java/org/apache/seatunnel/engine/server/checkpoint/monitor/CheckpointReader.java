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

package org.apache.seatunnel.engine.server.checkpoint.monitor;

import org.apache.seatunnel.engine.core.checkpoint.CheckpointHistoryEntry;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointOverview;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointStatus;

import java.util.List;
import java.util.Optional;

/** Observes checkpoint progress and retained history without mutating coordinator state. */
public interface CheckpointReader {
    /**
     * Returns the retained monitoring overview, or an empty result when the job has no recorded
     * checkpoints.
     */
    Optional<CheckpointOverview> getOverview(long jobId);

    /**
     * Returns up to the requested number of retained entries, newest trigger first. A null pipeline
     * ID or status leaves that filter unrestricted.
     *
     * @param jobId job whose retained checkpoints to read
     * @param pipelineId pipeline to include, or null for all pipelines of the job
     * @param limit maximum entry count after filtering and sorting; must be nonnegative
     * @param status status to include, or null for all statuses
     * @return an empty list when no retained entry matches
     */
    List<CheckpointHistoryEntry> getHistory(
            long jobId, Integer pipelineId, int limit, CheckpointStatus status);
}
