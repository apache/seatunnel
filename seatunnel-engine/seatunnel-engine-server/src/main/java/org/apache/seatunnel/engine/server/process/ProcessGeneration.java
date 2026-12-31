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

package org.apache.seatunnel.engine.server.process;

import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.job.JobInfo;
import org.apache.seatunnel.engine.core.job.JobRunIdentity;
import org.apache.seatunnel.engine.server.execution.SlotAllocation;
import org.apache.seatunnel.engine.server.execution.TaskDeployState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.process.launcher.ProcessLauncher;
import org.apache.seatunnel.engine.server.task.operation.CheckTaskGroupOwnershipOperation.OwnershipClaim;

import java.util.HashMap;
import java.util.Map;

/** One group registry across startup and publication. Only the manager lock mutates it. */
final class ProcessGeneration {
    final long jobId;
    final JobRunIdentity run;
    final String session;
    final Map<TaskGroupLocation, Deployment> groups = new HashMap<>();
    final CompletableFuture<JobProcess> ready = new CompletableFuture<>();
    final ProcessLauncher driver;
    boolean aborted;
    boolean launchApproved;
    JobProcess child;

    Map<TaskGroupLocation, Deployment> detachGroups() {
        Map<TaskGroupLocation, Deployment> snapshot = new HashMap<>(groups);
        groups.clear();
        return snapshot;
    }

    final int frameOffer;

    ProcessGeneration(long jobId, JobRunIdentity run, int frameOffer) {
        this.frameOffer = frameOffer;
        this.jobId = jobId;
        this.run = run;
        String owner =
                run == null
                        ? "direct"
                        : java.util.Objects.toString(
                                run.getRunId(), Long.toString(run.getInitializationTimestamp()));
        this.session = jobId + "/" + owner + "/" + java.util.UUID.randomUUID();
        this.driver = new ProcessLauncher(jobId, session);
    }

    /** A delayed launch may no longer read the configuration of a replacement run. */
    void verifyRegistration(JobInfo job) {
        if (run != null
                && (job == null
                        || job.getReservingMaster() != null
                        || !run.equals(job.identity()))) {
            throw new IllegalStateException("Job registration changed before launching " + session);
        }
    }
    /** A location may be reused after restore while another pipeline keeps this JVM alive. */
    static final class Deployment {
        final long executionId;
        final OwnershipClaim claim;
        final CompletableFuture<TaskDeployState> result = new CompletableFuture<>();
        // Only a periodic send containing this execution can delay its final backup.
        JobProcessMetrics.Backup periodic;
        // Non-null only after the Worker has accepted the exact execution's terminal state.
        JobProcessMetrics.Terminal terminal;
        String failureReason;
        boolean cancelRequested;
        boolean dispatched;

        final SlotAllocation allocation;

        Deployment(long executionId, SlotAllocation allocation, OwnershipClaim claim) {
            this.allocation = allocation;
            this.executionId = executionId;
            this.claim = claim;
        }
    }

    /** Keep the callback identity without retaining deployment futures or metric buffers. */
    static final class RetainedExecution {
        final long executionId;
        final OwnershipClaim claim;

        RetainedExecution(Deployment deployment) {
            executionId = deployment.executionId;
            claim = deployment.claim.forCallback();
        }
    }
}
