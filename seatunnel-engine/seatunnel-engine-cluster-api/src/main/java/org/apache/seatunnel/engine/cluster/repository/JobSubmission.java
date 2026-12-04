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

package org.apache.seatunnel.engine.cluster.repository;

import org.apache.seatunnel.api.annotation.Experimental;
import org.apache.seatunnel.engine.cluster.metadata.JobLifecycleState;

import java.util.Objects;

/** An accepted job submission, with its large immutable payload kept outside the log. */
@Experimental
public final class JobSubmission {

    private final long jobId;
    private final String jobName;
    private final long submitTime;
    private final JobLifecycleState initialState;
    private final String jobInformationDigest;

    /**
     * @param jobId id already allocated by the control plane
     * @param jobName display name
     * @param submitTime submission timestamp in epoch millis
     * @param initialState state the job starts in
     * @param jobInformationDigest digest or path of the job information blob
     */
    public JobSubmission(
            long jobId,
            String jobName,
            long submitTime,
            JobLifecycleState initialState,
            String jobInformationDigest) {
        if (jobId <= 0) {
            throw new IllegalArgumentException("jobId must be positive, got " + jobId);
        }
        this.jobId = jobId;
        this.jobName = requireText(jobName, "jobName");
        this.submitTime = submitTime;
        this.initialState = Objects.requireNonNull(initialState, "initialState");
        this.jobInformationDigest = requireText(jobInformationDigest, "jobInformationDigest");
    }

    public long getJobId() {
        return jobId;
    }

    public String getJobName() {
        return jobName;
    }

    public long getSubmitTime() {
        return submitTime;
    }

    public JobLifecycleState getInitialState() {
        return initialState;
    }

    public String getJobInformationDigest() {
        return jobInformationDigest;
    }

    private static String requireText(String value, String name) {
        Objects.requireNonNull(value, name);
        if (value.trim().isEmpty()) {
            throw new IllegalArgumentException(name + " must not be blank");
        }
        return value;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof JobSubmission)) {
            return false;
        }
        JobSubmission that = (JobSubmission) o;
        return jobId == that.jobId
                && submitTime == that.submitTime
                && jobName.equals(that.jobName)
                && initialState == that.initialState
                && jobInformationDigest.equals(that.jobInformationDigest);
    }

    @Override
    public int hashCode() {
        return Objects.hash(jobId, jobName, submitTime, initialState, jobInformationDigest);
    }

    @Override
    public String toString() {
        return "JobSubmission{jobId=" + jobId + ", jobName=" + jobName + "}";
    }
}
