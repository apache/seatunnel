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
import org.apache.seatunnel.engine.server.process.launcher.JobProcessLauncher;
import org.apache.seatunnel.engine.server.task.operation.CheckTaskGroupOwnershipOperation.OwnershipClaim;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/** One group registry across startup and publication. Only the manager lock mutates it. */
final class JobProcessGeneration {
    final long jobId;
    final JobRunIdentity run;
    final String session;
    final Map<TaskGroupLocation, Deployment> groups = new HashMap<>();
    final CompletableFuture<JobProcess> ready = new CompletableFuture<>();
    final JobProcessLauncher driver;
    final int heapMb;
    final int frameOffer;
    JobProcess child;
    private Phase phase = Phase.STARTING;
    // A pre-fork memory check may run before the OS gives us a PID.
    boolean launchApproved;

    enum Phase {
        STARTING,
        RUNNING,
        STOPPING,
        TERMINATED
    }

    Phase phase() {
        return phase;
    }

    boolean stopping() {
        return phase == Phase.STOPPING || phase == Phase.TERMINATED;
    }

    void publish(JobProcess process) {
        if (phase != Phase.STARTING || process.generation != this) {
            throw new IllegalStateException("Invalid publication of " + session);
        }
        child = process;
        phase = Phase.RUNNING;
    }

    void stop() {
        if (phase != Phase.TERMINATED) {
            phase = Phase.STOPPING;
        }
    }

    void terminated() {
        phase = Phase.TERMINATED;
    }

    Map<TaskGroupLocation, Deployment> detachGroups() {
        Map<TaskGroupLocation, Deployment> snapshot = new HashMap<>(groups);
        groups.clear();
        return snapshot;
    }

    JobProcessGeneration(long jobId, JobRunIdentity run, int heapMb, int frameOffer) {
        this.heapMb = heapMb;
        this.frameOffer = frameOffer;
        this.jobId = jobId;
        this.run = run;
        String owner =
                run == null
                        ? "direct"
                        : Objects.toString(
                                run.getRunId(), Long.toString(run.getInitializationTimestamp()));
        this.session = jobId + "/" + owner + "/" + UUID.randomUUID();
        this.driver = new JobProcessLauncher(jobId, session);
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
        boolean awaitingReply;
        // Includes parent-side cancellation and process loss, which have no child sample.
        boolean reporting;
        boolean dispatched;

        final SlotAllocation allocation;

        /**
         * A terminal already accepted from this child proves it executed the command. Otherwise a
         * rejected deploy closes the receipt window. Both decisions hold the registry lock.
         */
        TaskDeployState resolveDeploy(TaskDeployState reply) {
            if (terminal != null) {
                return TaskDeployState.success();
            }
            if (!reply.isSuccess()) {
                dispatched = false;
            }
            return reply;
        }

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
