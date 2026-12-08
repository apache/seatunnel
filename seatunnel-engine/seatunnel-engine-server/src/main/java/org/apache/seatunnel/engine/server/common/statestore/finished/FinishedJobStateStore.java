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

package org.apache.seatunnel.engine.server.common.statestore.finished;

import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.server.master.JobHistoryService.JobState;

import java.util.Map;
import java.util.Set;

/**
 * Store for the retained state of finished jobs.
 *
 * <p>Besides the history queries, the REST status overview counts retained records by status
 * without transferring their details, which is why counting is part of the store contract.
 */
public interface FinishedJobStateStore extends FinishedJobStore<JobState> {

    /**
     * Counts retained records by status, excluding jobs that are still active.
     *
     * @param activeJobIds job ids that must not be counted
     * @return record count per status
     */
    Map<JobStatus, Long> countByStatus(Set<Long> activeJobIds);
}
