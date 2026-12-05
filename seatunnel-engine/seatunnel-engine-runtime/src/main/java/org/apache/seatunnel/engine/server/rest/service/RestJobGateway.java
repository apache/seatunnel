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
import org.apache.seatunnel.engine.core.job.JobDAGInfo;
import org.apache.seatunnel.engine.core.job.JobDeployment;
import org.apache.seatunnel.engine.core.job.JobPipelineCheckpointData;
import org.apache.seatunnel.engine.core.job.JobRegistration;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.serializer.api.DeploymentPayloadCodec;
import org.apache.seatunnel.engine.server.EngineMember;
import org.apache.seatunnel.engine.server.common.statestore.EngineStateStores;

import java.util.List;

/** Access to jobs on behalf of an HTTP client connected to any cluster member. */
public interface RestJobGateway {
    EngineMember localServer(boolean coordinatorOnly);

    EngineStateStores stateStores();

    DeploymentPayloadCodec payloadCodec();

    JobDeployment deployment(JobRegistration info);

    JobHeader header(JobRegistration info);

    ExecutionAddress coordinatorAddress();

    String metrics(long jobId);

    JobStatus status(long jobId);

    String diagnostics(long jobId);

    JobDAGInfo dag(long jobId);

    List<JobPipelineCheckpointData> checkpoints(long jobId, RestoreMode mode);

    void cancel(long jobId, boolean force);

    void savepoint(long jobId);

    void submit(JobDeployment job, EngineMember localServer);
}
