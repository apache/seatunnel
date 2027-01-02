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

package org.apache.seatunnel.engine.server.common.statestore.application;

import org.apache.seatunnel.engine.common.config.spec.JobSpecification;
import org.apache.seatunnel.engine.common.job.JobStatus;

import java.util.List;

/** Authoritative job plans and terminal states used to resume an application. */
public interface ApplicationJobStateStore {
    /** Publish the complete ordered plan before the first native job starts. */
    void saveJobs(String applicationId, List<JobSpecification> jobs);

    /** Load jobs in submission order. An empty list indicates a missing plan. */
    List<JobSpecification> getJobs(String applicationId);

    /** Record a result without rewriting the configurations of the other jobs. */
    void recordResult(String applicationId, long jobId, JobStatus status);

    /** Return the recorded status, or null if this job did not complete successfully. */
    JobStatus getResult(String applicationId, long jobId);
}
