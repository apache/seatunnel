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

package org.apache.seatunnel.engine.server.common.statestore.inmemory;

import org.apache.seatunnel.api.annotation.Experimental;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.server.common.statestore.finished.FinishedJobStateStore;
import org.apache.seatunnel.engine.server.master.JobHistoryService.JobState;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;

/** Retained finished job states held in process memory. */
@Experimental
public class InMemoryFinishedJobStateStore extends InMemoryFinishedJobStore<JobState>
        implements FinishedJobStateStore {

    @Override
    public Map<JobStatus, Long> countByStatus(Set<Long> activeJobIds) {
        Map<JobStatus, Long> counts = new HashMap<>();
        values().stream()
                .filter(state -> state.getJobStatus() != null)
                .filter(state -> !activeJobIds.contains(state.getJobId()))
                .forEach(state -> counts.merge(state.getJobStatus(), 1L, Long::sum));
        return counts;
    }
}
