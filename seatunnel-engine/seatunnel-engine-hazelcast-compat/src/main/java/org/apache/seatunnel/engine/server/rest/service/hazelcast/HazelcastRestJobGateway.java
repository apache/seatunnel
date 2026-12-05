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

package org.apache.seatunnel.engine.server.rest.service.hazelcast;

import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.compat.hazelcast.HazelcastDeploymentPayloadCodec;
import org.apache.seatunnel.engine.core.job.ExecutionAddress;
import org.apache.seatunnel.engine.core.job.JobDAGInfo;
import org.apache.seatunnel.engine.core.job.JobDeployment;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;
import org.apache.seatunnel.engine.core.job.JobPipelineCheckpointData;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.serializer.api.DeploymentPayloadCodec;
import org.apache.seatunnel.engine.server.EngineMember;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.common.statestore.EngineStateStores;
import org.apache.seatunnel.engine.server.common.statestore.EngineStateStoresAccess;
import org.apache.seatunnel.engine.server.operation.CancelJobOperation;
import org.apache.seatunnel.engine.server.operation.GetJobCheckpointOperation;
import org.apache.seatunnel.engine.server.operation.GetJobDiagnosticsOperation;
import org.apache.seatunnel.engine.server.operation.GetJobInfoOperation;
import org.apache.seatunnel.engine.server.operation.GetJobMetricsOperation;
import org.apache.seatunnel.engine.server.operation.GetJobStatusOperation;
import org.apache.seatunnel.engine.server.operation.SavePointJobOperation;
import org.apache.seatunnel.engine.server.operation.SubmitJobOperation;
import org.apache.seatunnel.engine.server.rest.service.JobHeader;
import org.apache.seatunnel.engine.server.rest.service.JobInfoQuery;
import org.apache.seatunnel.engine.server.rest.service.RestJobGateway;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;
import org.apache.seatunnel.engine.store.JobRegistration;

import com.hazelcast.cluster.Address;
import com.hazelcast.internal.serialization.Data;
import com.hazelcast.internal.serialization.InternalSerializationService;
import com.hazelcast.spi.impl.NodeEngineImpl;

import java.util.Collections;
import java.util.List;

/** Uses the released member operations and payload layout for HTTP job requests. */
public final class HazelcastRestJobGateway implements RestJobGateway {
    private final NodeEngineImpl nodeEngine;

    public HazelcastRestJobGateway(NodeEngineImpl nodeEngine) {
        this.nodeEngine = nodeEngine;
    }

    @Override
    public SeaTunnelServer localServer(boolean coordinatorOnly) {
        return HazelcastRestServices.findServer(nodeEngine, coordinatorOnly);
    }

    @Override
    public JobInfoQuery remoteJobReader() {
        // The released maps are shared and can also be read during member startup.
        return null;
    }

    @Override
    public EngineStateStores stateStores() {
        return EngineStateStoresAccess.fromNodeEngine(nodeEngine);
    }

    @Override
    public DeploymentPayloadCodec payloadCodec() {
        return new HazelcastDeploymentPayloadCodec(nodeEngine.getSerializationService());
    }

    @Override
    public JobDeployment deployment(JobRegistration info) {
        return payloadCodec().decode(info.deploymentBytes(), JobDeployment.class, null);
    }

    @Override
    public JobHeader header(JobRegistration jobInfo) {
        if (jobInfo == null || jobInfo.deploymentBytes() == null) {
            return null;
        }

        // Fast path: only read jobName/createTime from the beginning of JobImmutableInformation.
        // Avoid deserializing the whole JobImmutableInformation which includes LogicalDag and
        // JobConfig (can be very large).
        try {
            InternalSerializationService serializationService =
                    (InternalSerializationService) nodeEngine.getSerializationService();
            Data data = HazelcastDeploymentPayloadCodec.data(jobInfo.deploymentBytes());
            com.hazelcast.internal.nio.BufferObjectDataInput in =
                    serializationService.createObjectDataInput(data);

            // IdentifiedDataSerializable header: factoryId + classId.
            in.readInt();
            in.readInt();
            in.readLong(); // jobId
            String jobName = in.readString();
            in.readBoolean(); // isStartWithSavePoint
            long createTime = in.readLong();
            return new JobHeader(jobName, createTime);
        } catch (Throwable t) {
            // Fallback to full deserialization for compatibility.
            try {
                Data data = HazelcastDeploymentPayloadCodec.data(jobInfo.deploymentBytes());
                JobImmutableInformation obj = nodeEngine.getSerializationService().toObject(data);
                return obj == null ? null : new JobHeader(obj.getJobName(), obj.getCreateTime());
            } catch (Throwable ignored) {
                return null;
            }
        }
    }

    @Override
    public ExecutionAddress coordinatorAddress() {
        Address address = NodeEngineUtil.requireCoordinator(nodeEngine);
        return new ExecutionAddress(address.getHost(), address.getPort());
    }

    @Override
    public String metrics(long jobId) {
        return NodeEngineUtil.<String>sendOperationToMasterNode(
                        nodeEngine, new GetJobMetricsOperation(jobId))
                .join();
    }

    @Override
    public JobStatus status(long jobId) {
        return JobStatus.values()[
                NodeEngineUtil.<Integer>sendOperationToMasterNode(
                                nodeEngine, new GetJobStatusOperation(jobId))
                        .join()];
    }

    @Override
    public String diagnostics(long jobId) {
        return NodeEngineUtil.<String>sendOperationToMasterNode(
                        nodeEngine, new GetJobDiagnosticsOperation(jobId))
                .join();
    }

    @Override
    public JobDAGInfo dag(long jobId) {
        Object response =
                NodeEngineUtil.sendOperationToMasterNode(nodeEngine, new GetJobInfoOperation(jobId))
                        .join();
        if (response == null) {
            return null;
        }
        if (response instanceof JobDAGInfo) {
            return (JobDAGInfo) response;
        }
        if (response instanceof Data) {
            return nodeEngine.getSerializationService().toObject((Data) response);
        }
        return null;
    }

    @Override
    public List<JobPipelineCheckpointData> checkpoints(long jobId, RestoreMode mode) {
        Object response =
                NodeEngineUtil.sendOperationToMasterNode(
                                nodeEngine, new GetJobCheckpointOperation(jobId, mode))
                        .join();
        return response == null
                ? Collections.emptyList()
                : nodeEngine.getSerializationService().toObject(response);
    }

    @Override
    public void cancel(long jobId, boolean force) {
        NodeEngineUtil.sendOperationToMasterNode(nodeEngine, new CancelJobOperation(jobId, force))
                .join();
    }

    @Override
    public void savepoint(long jobId) {
        NodeEngineUtil.sendOperationToMasterNode(nodeEngine, new SavePointJobOperation(jobId))
                .join();
    }

    @Override
    public void submit(JobDeployment job, EngineMember localServer) {
        Data data =
                nodeEngine.getSerializationService().toData(JobImmutableInformation.forWire(job));
        if (localServer.isMasterNode()) {
            localServer
                    .getCoordinatorService()
                    .submitDeployment(
                            job.getJobId(),
                            HazelcastDeploymentPayloadCodec.bytes(data),
                            job.isStartWithSavePoint())
                    .join();
        } else {
            NodeEngineUtil.sendOperationToMasterNode(
                            nodeEngine,
                            new SubmitJobOperation(
                                    job.getJobId(), data, job.isStartWithSavePoint()))
                    .join();
        }
    }
}
