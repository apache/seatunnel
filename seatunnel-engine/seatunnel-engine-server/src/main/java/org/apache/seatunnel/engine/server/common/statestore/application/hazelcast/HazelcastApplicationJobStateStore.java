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

package org.apache.seatunnel.engine.server.common.statestore.application.hazelcast;

import org.apache.seatunnel.engine.common.config.spec.JobSpecification;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.server.common.statestore.application.ApplicationJobStateStore;

import com.hazelcast.map.IMap;

import java.util.ArrayList;
import java.util.List;

/** Hazelcast-backed application plans and independently persisted terminal results. */
public final class HazelcastApplicationJobStateStore implements ApplicationJobStateStore {
    private final IMap<String, List<JobSpecification>> plans;
    private final IMap<String, String> results;

    public HazelcastApplicationJobStateStore(
            IMap<String, List<JobSpecification>> plans, IMap<String, String> results) {
        this.plans = plans;
        this.results = results;
    }

    @Override
    public void saveJobs(String applicationId, List<JobSpecification> jobs) {
        plans.set(applicationId, new ArrayList<>(jobs));
        plans.flush();
    }

    @Override
    public List<JobSpecification> getJobs(String applicationId) {
        List<JobSpecification> jobs = plans.get(applicationId);
        if (jobs == null) {
            return List.of();
        }
        return List.copyOf(jobs);
    }

    @Override
    public void recordResult(String applicationId, long jobId, JobStatus status) {
        results.set(resultKey(applicationId, jobId), status.name());
        results.flush();
    }

    @Override
    public JobStatus getResult(String applicationId, long jobId) {
        String status = results.get(resultKey(applicationId, jobId));
        if (status == null) {
            return null;
        }
        return JobStatus.valueOf(status);
    }

    // Savepoint restarts reuse the native job ID in a different application.
    private static String resultKey(String applicationId, long jobId) {
        return applicationId + ":" + jobId;
    }
}
