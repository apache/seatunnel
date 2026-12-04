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

package org.apache.seatunnel.engine.server.common.statestore.finished.hazelcast;

import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.server.common.statestore.finished.FinishedJobStateStore;
import org.apache.seatunnel.engine.server.master.JobHistoryService.JobState;

import com.hazelcast.map.IMap;

import java.util.Map;
import java.util.Set;

/**
 * {@link FinishedJobStateStore} backed by a Hazelcast {@link IMap}.
 *
 * <p>Status counting stays on the members: the aggregator runs next to the records instead of
 * transferring every state to the caller.
 */
public class HazelcastFinishedJobStateStore extends HazelcastFinishedJobStore<JobState>
        implements FinishedJobStateStore {

    private final IMap<Long, JobState> map;

    public HazelcastFinishedJobStateStore(IMap<Long, JobState> map) {
        super(map);
        this.map = map;
    }

    @Override
    public Map<JobStatus, Long> countByStatus(Set<Long> activeJobIds) {
        return map.aggregate(new JobStatusCountAggregator(activeJobIds));
    }
}
