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

package org.apache.seatunnel.engine.core.job;

import org.apache.seatunnel.engine.common.job.JobResult;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.common.utils.PassiveCompletableFuture;

/**
 * A client's handle to a submitted job. The ID identifies the same job across status queries,
 * cancellation and waits for completion.
 */
public interface Job {
    /** Returns the cluster job ID accepted at submission. */
    long getJobId();

    /**
     * Returns a read-only future for the terminal result. Callers may observe it without completing
     * it themselves.
     */
    PassiveCompletableFuture<JobResult> doWaitForJobComplete();

    /** Requests cancellation of this job through its coordinator. */
    void cancelJob();

    /** Queries the current status of the job. */
    JobStatus getJobStatus();

    /**
     * Waits for completion and returns the terminal status.
     *
     * @deprecated Use {@link #waitForJobCompleteV2()} to retain the failure detail.
     */
    @Deprecated
    default JobStatus waitForJobComplete() {
        return waitForJobCompleteV2().getStatus();
    }

    /** Waits for the job to finish and returns its terminal status and recorded failure detail. */
    JobResult waitForJobCompleteV2();
}
