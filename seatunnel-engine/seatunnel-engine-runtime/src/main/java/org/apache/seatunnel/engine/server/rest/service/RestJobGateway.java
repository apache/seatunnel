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

package org.apache.seatunnel.engine.server.rest.service;

import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.job.ExecutionAddress;
import org.apache.seatunnel.engine.core.job.JobDeployment;
import org.apache.seatunnel.engine.core.job.JobGraphInfo;
import org.apache.seatunnel.engine.core.job.JobPipelineCheckpointData;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.serializer.api.DeploymentPayloadCodec;
import org.apache.seatunnel.engine.server.EngineMember;
import org.apache.seatunnel.engine.server.common.statestore.EngineStateStores;
import org.apache.seatunnel.engine.store.JobRegistration;

import java.util.List;

/**
 * Services used to answer job REST requests on any member. Local reads may use job registrations or
 * retained history. Coordinator calls wait for the selected member's response and may fail if
 * leadership changes or communication is interrupted.
 */
public interface RestJobGateway {
    /**
     * Returns the local engine member, or null if it is unavailable or coordinatorOnly requires a
     * role that this member does not hold.
     */
    EngineMember localServer(boolean coordinatorOnly);

    /**
     * Returns the coordinator reader for a member whose store is local to its owner. A null result
     * means this member can read its own stores. The owner is resolved anew for each request.
     */
    default JobInfoQuery remoteJobReader() {
        EngineMember member = localServer(false);
        if (member == null) {
            throw new IllegalStateException(
                    "The engine member is unavailable for reading job state");
        }
        if (member.getSeaTunnelConfig().getEngineConfig().usesNativeMemberServices()
                || member.getClusterBackend().isLocalCoordinator()) {
            return null;
        }
        return member.getRpcServices().observability().jobReader();
    }

    /** Returns the store views used to read running jobs and retained history. */
    EngineStateStores stateStores();

    /** Returns the codec for deployment bytes held in job registrations. */
    DeploymentPayloadCodec payloadCodec();

    /** Decodes the full deployment stored in a job registration. */
    JobDeployment deployment(JobRegistration info);

    /**
     * Reads the job name and creation time for listing jobs. Returns null when the header is
     * unavailable.
     */
    JobHeader header(JobRegistration info);

    /** Resolves the current coordinator's member address for this request. */
    ExecutionAddress coordinatorAddress();

    /** Returns the serialized metrics response for a job from the coordinator. */
    String metrics(long jobId);

    /** Queries the coordinator for the job's current status. */
    JobStatus status(long jobId);

    /** Returns the diagnostic report collected by the coordinator for this job. */
    String diagnostics(long jobId);

    /**
     * Retrieves the plan of a running or retained job. A coordinator may reject an unknown job;
     * callers also handle an empty reply from a peer that has no graph to return.
     */
    JobGraphInfo dag(long jobId);

    /** Lists per-pipeline state available to the requested restore mode. */
    List<JobPipelineCheckpointData> checkpoints(long jobId, RestoreMode mode);

    /** Asks the coordinator to cancel the job using the requested force setting. */
    void cancel(long jobId, boolean force);

    /** Requests a terminal savepoint through the coordinator. */
    void savepoint(long jobId);

    /**
     * Submits the prepared deployment to the coordinator, using the local member when it holds that
     * role. The caller must account for an indeterminate outcome if it loses the reply after
     * dispatch.
     *
     * @param job prepared job including the identity used for submission
     * @param localServer member admitting this request
     */
    void submit(JobDeployment job, EngineMember localServer);
}
