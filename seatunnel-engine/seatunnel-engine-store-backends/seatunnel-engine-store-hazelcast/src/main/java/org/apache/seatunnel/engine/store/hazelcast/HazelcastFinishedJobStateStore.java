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

package org.apache.seatunnel.engine.store.hazelcast;

import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.store.FinishedJobStateStore;

import com.hazelcast.map.IMap;
import com.hazelcast.projection.Projections;

import java.util.EnumMap;
import java.util.Map;
import java.util.Set;

/**
 * Stores the finished job records used by 3.1.0 members. The built-in Hazelcast projection runs on
 * partition owners of either version. Each query transfers only the job ID and status of a record.
 */
public class HazelcastFinishedJobStateStore<V> extends HazelcastFinishedJobStore<V>
        implements FinishedJobStateStore<V, JobStatus> {

    public HazelcastFinishedJobStateStore(IMap<Long, V> map) {
        super(map);
    }

    @Override
    public Map<JobStatus, Long> countByStatus(Set<Long> activeJobIds) {
        Map<JobStatus, Long> counts = new EnumMap<>(JobStatus.class);
        // History listings identify a job by the ID in its record, including for legacy map keys.
        for (Object[] record : map.project(Projections.multiAttribute("jobId", "jobStatus"))) {
            if (!activeJobIds.contains(record[0])) {
                counts.merge((JobStatus) record[1], 1L, Long::sum);
            }
        }
        return counts;
    }
}
