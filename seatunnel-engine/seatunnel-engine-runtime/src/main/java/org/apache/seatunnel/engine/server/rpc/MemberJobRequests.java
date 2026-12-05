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

package org.apache.seatunnel.engine.server.rpc;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.seatunnel.shade.com.typesafe.config.Config;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigRenderOptions;

import org.apache.seatunnel.common.utils.JsonUtils;
import org.apache.seatunnel.engine.cluster.MemberEndpoint;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.job.ExecutionAddress;
import org.apache.seatunnel.engine.core.job.JobDeployment;
import org.apache.seatunnel.engine.core.job.JobGraphInfo;
import org.apache.seatunnel.engine.core.job.JobGraphSnapshot;
import org.apache.seatunnel.engine.core.job.JobPipelineCheckpointData;
import org.apache.seatunnel.engine.core.job.JobRegistration;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.protocol.MemberObservationProtocol.Operation;
import org.apache.seatunnel.engine.serializer.api.DeploymentPayloadCodec;
import org.apache.seatunnel.engine.server.EngineMember;
import org.apache.seatunnel.engine.server.common.statestore.EngineStateStores;
import org.apache.seatunnel.engine.server.rest.service.JobHeader;
import org.apache.seatunnel.engine.server.rest.service.JobInfoService;
import org.apache.seatunnel.engine.server.rest.service.RestJobGateway;

import com.google.gson.reflect.TypeToken;
import lombok.AllArgsConstructor;

import java.util.List;
import java.util.Map;
import java.util.function.BooleanSupplier;

/** Forwards definitions to the elected coordinator before it loads connectors or encodes a DAG. */
@AllArgsConstructor
final class MemberJobRequests implements RestJobGateway {
    private final MemberObservabilityGateway remote;
    private final RestJobGateway local;
    private final BooleanSupplier modern;

    JobInfoService service() {
        return new JobInfoService(this) {
            @Override
            protected ObjectNode submitJobInternal(
                    Config config, Map<String, String> parameters, EngineMember member) {
                if (member.isMasterNode() || !modern.getAsBoolean()) {
                    return super.submitJobInternal(config, parameters, member);
                }
                Definition request =
                        new Definition(
                                parameters,
                                config.resolve().root().render(ConfigRenderOptions.concise()));
                String response = remote.coordinator(Operation.SUBMIT, request, String.class);
                return JsonUtils.parseObject(response);
            }
        };
    }

    @Override
    public void submit(JobDeployment job, EngineMember member) {
        // A coordinator transition must fail this attempt rather than forward a half-planned job.
        if (!modern.getAsBoolean()) {
            local.submit(job, member);
            return;
        }
        member.getCoordinatorService()
                .submitDeployment(
                        job.getJobId(), payloadCodec().encode(job), job.isStartWithSavePoint())
                .join();
    }

    @Override
    public JobStatus status(long jobId) {
        if (!modern.getAsBoolean()) {
            return local.status(jobId);
        }

        return remote.coordinator(Operation.STATUS, jobId, JobStatus.class);
    }

    @Override
    public void cancel(long jobId, boolean force) {
        if (!modern.getAsBoolean()) {
            local.cancel(jobId, force);
            return;
        }

        remote.coordinator(Operation.CANCEL, new Cancellation(jobId, force), Void.class);
    }

    @Override
    public void savepoint(long jobId) {
        if (!modern.getAsBoolean()) {
            local.savepoint(jobId);
            return;
        }

        remote.coordinator(Operation.SAVEPOINT, jobId, Void.class);
    }

    @Override
    public String metrics(long jobId) {
        if (!modern.getAsBoolean()) {
            return local.metrics(jobId);
        }

        return remote.coordinator(Operation.METRICS, jobId, String.class);
    }

    @Override
    public String diagnostics(long jobId) {
        if (!modern.getAsBoolean()) {
            return local.diagnostics(jobId);
        }

        return remote.coordinator(Operation.DIAGNOSTICS, jobId, String.class);
    }

    @Override
    public JobGraphInfo dag(long id) {
        if (!modern.getAsBoolean()) {
            return local.dag(id);
        }

        return remote.coordinator(Operation.DAG, id, JobGraphSnapshot.class);
    }

    @Override
    public List<JobPipelineCheckpointData> checkpoints(long id, RestoreMode mode) {
        if (!modern.getAsBoolean()) {
            return local.checkpoints(id, mode);
        }

        return remote.coordinator(
                Operation.CHECKPOINTS,
                new Restore(id, mode),
                new TypeToken<List<JobPipelineCheckpointData>>() {}.getType());
    }

    @Override
    public EngineMember localServer(boolean coordinatorOnly) {
        EngineMember member = remote.localMember();
        return coordinatorOnly && !member.isMasterNode() ? null : member;
    }

    @Override
    public EngineStateStores stateStores() {
        return remote.localMember().getEngineContext().getStateStores();
    }

    @Override
    public DeploymentPayloadCodec payloadCodec() {
        return remote.localMember().getMemberBindings().payloadCodec();
    }

    @Override
    public JobDeployment deployment(JobRegistration registration) {
        return payloadCodec().decode(registration.deploymentBytes(), JobDeployment.class, null);
    }

    @Override
    public JobHeader header(JobRegistration registration) {
        return local.header(registration);
    }

    @Override
    public ExecutionAddress coordinatorAddress() {
        EngineMember member = remote.localMember();
        MemberEndpoint coordinator = member.getClusterBackend().coordinatorEndpoint();
        if (coordinator == null) {
            throw member.getClusterBackend()
                    .coordinatorUnavailable("Coordinator is unavailable for job control");
        }
        return new ExecutionAddress(coordinator.getHost(), coordinator.getPort());
    }

    @AllArgsConstructor
    static final class Cancellation {
        Long jobId;
        Boolean force;
    }

    @AllArgsConstructor
    static final class Restore {
        long jobId;
        RestoreMode mode;
    }

    @AllArgsConstructor
    static final class Definition {
        Map<String, String> parameters;
        String config;
    }
}
