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

package org.apache.seatunnel.engine.server.rest;

import org.apache.seatunnel.shade.com.typesafe.config.Config;

import org.apache.seatunnel.engine.common.config.JobSettings;
import org.apache.seatunnel.engine.core.job.JobDeployment;
import org.apache.seatunnel.engine.core.job.JobPipelineCheckpointData;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.core.parse.JobPlan;
import org.apache.seatunnel.engine.server.EngineMember;
import org.apache.seatunnel.engine.server.MemberJobPlanner;
import org.apache.seatunnel.engine.server.rest.service.RestJobGateway;

import java.util.List;
import java.util.Objects;

/** Prepares a REST submission on either the coordinator or a worker serving the HTTP request. */
public final class RestJobSubmission {
    private RestJobSubmission() {}

    public static JobDeployment buildDeployment(
            EngineMember member,
            JobSettings settings,
            Config definition,
            RestJobGateway jobs,
            RestoreMode restoreMode,
            Long restoreSourceJobId,
            Long requestedJobId) {
        RestoreMode mode = restoreMode == null ? RestoreMode.NONE : restoreMode;
        long jobId = resolveJobId(member, mode, restoreSourceJobId, requestedJobId);
        // The REST deployment header uses the requested name before the parser fills job defaults.
        String jobName = settings.getName();
        JobPlan plan =
                MemberJobPlanner.plan(
                        member,
                        settings,
                        definition,
                        jobId,
                        mode,
                        restoreSourceJobId,
                        () -> loadCheckpoints(member, jobs, mode, restoreSourceJobId));
        return plan.deployment(jobName, mode, restoreSourceJobId, jobs.payloadCodec());
    }

    /** Resolves the submitted ID, retaining the source job ID for savepoint restores. */
    public static long resolveJobId(
            EngineMember member, RestoreMode mode, Long restoreSourceJobId, Long requestedJobId) {
        if (mode == RestoreMode.SAVEPOINT) {
            return Objects.requireNonNull(restoreSourceJobId);
        }
        return requestedJobId == null
                ? member.getClusterBackend().idGenerator().newId()
                : requestedJobId;
    }

    /**
     * Reads from the local coordinator when available, otherwise through the submission gateway.
     */
    public static List<JobPipelineCheckpointData> loadCheckpoints(
            EngineMember member, RestJobGateway jobs, RestoreMode mode, Long restoreSourceJobId) {
        if (member.isMasterNode() && member.getCheckpointService() != null) {
            return member.getCheckpointService()
                    .getLatestCheckpointData(String.valueOf(restoreSourceJobId), mode);
        }
        try {
            return jobs.checkpoints(restoreSourceJobId, mode);
        } catch (Exception e) {
            throw new IllegalStateException(
                    "Failed to get checkpoint data from master node, restoreSourceJobId="
                            + restoreSourceJobId,
                    e);
        }
    }
}
