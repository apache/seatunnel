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

import org.apache.seatunnel.api.common.metrics.RawJobMetrics;
import org.apache.seatunnel.engine.cluster.exception.ClusterUnavailableException;
import org.apache.seatunnel.engine.cluster.rpc.RpcMethod;
import org.apache.seatunnel.engine.cluster.serialization.TaskPayloadSerializer;
import org.apache.seatunnel.engine.server.TaskExecutionService;
import org.apache.seatunnel.engine.server.checkpoint.operation.CheckpointFinishedOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.NotifyTaskStartOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.TaskReportStatusOperation;
import org.apache.seatunnel.engine.server.common.SeaTunnelEngineContext;
import org.apache.seatunnel.engine.server.execution.Task;
import org.apache.seatunnel.engine.server.execution.TaskDeployState;
import org.apache.seatunnel.engine.server.execution.TaskExecutionContext;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskGroupType;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.SyncWorkerProfileOperation;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;
import org.apache.seatunnel.engine.server.task.TaskGroupImmutableInformation;
import org.apache.seatunnel.engine.server.task.operation.CancelTaskOperation;
import org.apache.seatunnel.engine.server.task.operation.CheckTaskGroupIsExecutingOperation;
import org.apache.seatunnel.engine.server.task.operation.CleanTaskGroupContextOperation;
import org.apache.seatunnel.engine.server.task.operation.DeployTaskOperation;
import org.apache.seatunnel.engine.server.task.operation.GetMetricsOperation;
import org.apache.seatunnel.engine.server.task.operation.GetTaskGroupMetricsOperation;
import org.apache.seatunnel.engine.server.task.statemachine.SeaTunnelTaskState;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import com.hazelcast.cluster.Address;
import com.hazelcast.spi.impl.operationservice.Operation;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicReference;

class TaskRpcTransportTest {

    @Test
    void sendsAnRpcOperationThroughTheConfiguredTransport() {
        AtomicReference<RpcOperation> sent = new AtomicReference<>();
        TaskRpcTransport transport =
                coordinatorOnly(
                        operation -> {
                            sent.set(operation);
                            return java.util.concurrent.CompletableFuture.completedFuture(
                                    "accepted");
                        });
        TaskExecutionContext context = context(transport);
        TaskLocation location = new TaskLocation(new TaskGroupLocation(1L, 2, 3L), 4L, 0);
        TaskReportStatusOperation operation =
                new TaskReportStatusOperation(location, SeaTunnelTaskState.RUNNING);

        java.util.concurrent.CompletableFuture<Object> future = context.sendToMaster(operation);

        Assertions.assertEquals("accepted", future.join());
        Assertions.assertSame(operation, sent.get());
        Assertions.assertEquals(CheckpointRpc.TASK_REPORT_STATUS, sent.get().rpcMethod());
        CheckpointRpc.TaskStatusRequest decoded =
                CheckpointRpc.decodeTaskStatusRequest(sent.get().encodeRequest());
        Assertions.assertEquals(location, decoded.getTaskLocation());
        Assertions.assertEquals(SeaTunnelTaskState.RUNNING, decoded.getStatus());
    }

    @Test
    void aPlainOperationWithoutAHazelcastNodeFailsWithAControlPlaneError() {
        TaskExecutionContext context =
                context(
                        coordinatorOnly(
                                operation ->
                                        java.util.concurrent.CompletableFuture.completedFuture(
                                                null)));

        ClusterUnavailableException failure =
                Assertions.assertThrows(
                        ClusterUnavailableException.class,
                        () -> context.sendToMaster(Mockito.mock(Operation.class)));

        Assertions.assertTrue(failure.getMessage().contains("no Hazelcast node"));
    }

    @Test
    void aMemberSendWithoutAHazelcastNodeFailsWithAControlPlaneError() {
        TaskExecutionContext context =
                context(
                        coordinatorOnly(
                                operation ->
                                        java.util.concurrent.CompletableFuture.completedFuture(
                                                null)));

        ClusterUnavailableException failure =
                Assertions.assertThrows(
                        ClusterUnavailableException.class,
                        () ->
                                context.sendToMember(
                                        Mockito.mock(Operation.class),
                                        new Address("127.0.0.1", 5801)));

        Assertions.assertTrue(failure.getMessage().contains("member-directed routing"));
    }

    @Test
    void theGrpcTransportSendsTheFrameAndDecodesTheResponse() throws Exception {
        AtomicReference<RpcMethod> method = new AtomicReference<>();
        AtomicReference<byte[]> payload = new AtomicReference<>();
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try (GrpcTaskRpcTransport transport =
                new GrpcTaskRpcTransport(
                        (invoked, request) -> {
                            method.set(invoked);
                            payload.set(request);
                            return CheckpointRpc.encodeEmptyResponse();
                        },
                        executor,
                        true)) {
            TaskLocation location = new TaskLocation(new TaskGroupLocation(5L, 6, 7L), 8L, 0);
            RpcOperation operation =
                    new TaskReportStatusOperation(location, SeaTunnelTaskState.FAILED);

            Object response = transport.callCoordinator(operation).get();

            Assertions.assertNull(response);
            Assertions.assertEquals(CheckpointRpc.TASK_REPORT_STATUS, method.get());
            Assertions.assertEquals(
                    location,
                    CheckpointRpc.decodeTaskStatusRequest(payload.get()).getTaskLocation());
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void theGrpcTransportWrapsCheckedFailuresAsClusterUnavailable() {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try (GrpcTaskRpcTransport transport =
                new GrpcTaskRpcTransport(
                        (invoked, request) -> {
                            throw new Exception("connection reset");
                        },
                        executor,
                        true)) {
            java.util.concurrent.CompletableFuture<Object> future =
                    transport.callCoordinator(
                            new TaskReportStatusOperation(
                                    new TaskLocation(new TaskGroupLocation(1L, 1, 1L), 1L, 0),
                                    SeaTunnelTaskState.RUNNING));

            ExecutionException failure =
                    Assertions.assertThrows(ExecutionException.class, future::get);
            Assertions.assertInstanceOf(ClusterUnavailableException.class, failure.getCause());
            Assertions.assertTrue(failure.getCause().getMessage().contains("connection reset"));
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void theWorkerGrpcTransportAddressesTheWorkerAndDecodesTheResponse() throws Exception {
        AtomicReference<String> workerAddress = new AtomicReference<>();
        AtomicReference<RpcMethod> method = new AtomicReference<>();
        Address worker = new Address("127.0.0.1", 5804);
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try (GrpcWorkerRpcTransport transport =
                new GrpcWorkerRpcTransport(
                        (address, invoked, request) -> {
                            workerAddress.set(address);
                            method.set(invoked);
                            return ResourceRpc.encodeWorkerProfileResponse(
                                    new WorkerProfile(worker));
                        },
                        executor,
                        true)) {
            Object response = transport.callWorker(worker, new SyncWorkerProfileOperation()).get();

            Assertions.assertEquals("127.0.0.1:5804", workerAddress.get());
            Assertions.assertEquals(ResourceRpc.SYNC_WORKER_PROFILE, method.get());
            Assertions.assertEquals(worker, ((WorkerProfile) response).getAddress());
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void theWorkerGrpcTransportWrapsCheckedFailuresAsClusterUnavailable() throws Exception {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try (GrpcWorkerRpcTransport transport =
                new GrpcWorkerRpcTransport(
                        (address, method, payload) -> {
                            throw new Exception("connection refused");
                        },
                        executor,
                        true)) {
            java.util.concurrent.CompletableFuture<Object> future =
                    transport.callWorker(
                            new Address("127.0.0.1", 5804), new SyncWorkerProfileOperation());

            ExecutionException failure =
                    Assertions.assertThrows(ExecutionException.class, future::get);
            Assertions.assertInstanceOf(ClusterUnavailableException.class, failure.getCause());
            Assertions.assertTrue(failure.getCause().getMessage().contains("connection refused"));
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void theDeployEnvelopeCarriesTheGroupOverEitherControlPlane() throws Exception {
        TaskGroupLocation groupLocation = new TaskGroupLocation(11L, 2, 33L);
        TaskGroupImmutableInformation group =
                new TaskGroupImmutableInformation(
                        11L,
                        44L,
                        TaskGroupType.DEFAULT,
                        groupLocation,
                        "group",
                        Collections.singletonList(new byte[] {1, 2}),
                        Collections.emptyList(),
                        Collections.emptyList());
        SlotProfile slot = new SlotProfile(new Address("127.0.0.1", 5804), 7, null, "sequence");
        DeployTaskOperation operation = new DeployTaskOperation(slot, group, payloadSerializer());

        Assertions.assertEquals(TaskRpc.DEPLOY_TASK, operation.rpcMethod());
        TaskRpc.DeployTaskRequest decoded =
                TaskRpc.decodeDeployTaskRequest(operation.encodeRequest());
        Assertions.assertEquals(groupLocation, decoded.getGroup().getTaskGroupLocation());
        Assertions.assertEquals(44L, decoded.getGroup().getExecutionId());
        Assertions.assertEquals(5804, decoded.getWorker().getPort());
        Assertions.assertEquals(7, decoded.getSlotId());

        TaskDeployState state =
                (TaskDeployState)
                        operation.decodeResponse(
                                TaskRpc.encodeTaskDeployStateResponse(TaskDeployState.success()));
        Assertions.assertTrue(state.isSuccess());
    }

    @Test
    void theCheckAndCancelEnvelopesShareTheWorkerHandlers() {
        TaskGroupLocation location = new TaskGroupLocation(5L, 6, 7L);

        CheckTaskGroupIsExecutingOperation check = new CheckTaskGroupIsExecutingOperation(location);
        Assertions.assertEquals(TaskRpc.TASK_GROUP_EXECUTING, check.rpcMethod());
        Assertions.assertEquals(
                location,
                TaskRpc.decodeTaskGroupExecutingRequest(check.encodeRequest()).getLocation());
        Assertions.assertTrue((Boolean) check.decodeResponse(TaskRpc.encodeBooleanResponse(true)));

        CancelTaskOperation cancel = new CancelTaskOperation(location);
        Assertions.assertEquals(TaskRpc.CANCEL_TASK_GROUP, cancel.rpcMethod());
        Assertions.assertEquals(
                location, TaskRpc.decodeTaskGroupRequest(cancel.encodeRequest()).getLocation());
        Assertions.assertNull(cancel.decodeResponse(TaskRpc.encodeEmptyResponse()));
    }

    @Test
    void theCheckpointCommandEnvelopesShareTheWorkerHandlers() {
        TaskLocation location = new TaskLocation(new TaskGroupLocation(5L, 6, 7L), 8L, 0);

        CheckpointFinishedOperation finished = new CheckpointFinishedOperation(location, 12L, true);
        Assertions.assertEquals(CheckpointRpc.CHECKPOINT_FINISHED, finished.rpcMethod());
        CheckpointRpc.TaskCheckpointRequest decoded =
                CheckpointRpc.decodeTaskCheckpointRequest(finished.encodeRequest());
        Assertions.assertEquals(location, decoded.getTaskLocation());
        Assertions.assertEquals(12L, decoded.getCheckpointId());
        Assertions.assertTrue(decoded.isSuccessful());
        Assertions.assertNull(finished.decodeResponse(CheckpointRpc.encodeEmptyResponse()));

        NotifyTaskStartOperation start = new NotifyTaskStartOperation(location);
        Assertions.assertEquals(TaskRpc.NOTIFY_TASK_START, start.rpcMethod());
        Assertions.assertEquals(location, TaskRpc.decodeTaskLocationRequest(start.encodeRequest()));
        Assertions.assertNull(start.decodeResponse(TaskRpc.encodeEmptyResponse()));
    }

    @Test
    void theMetricsAndCleanupEnvelopesShareTheWorkerHandlers() {
        TaskGroupLocation groupLocation = new TaskGroupLocation(5L, 6, 7L);

        CleanTaskGroupContextOperation clean = new CleanTaskGroupContextOperation(groupLocation);
        Assertions.assertEquals(TaskRpc.CLEAN_TASK_GROUP_CONTEXT, clean.rpcMethod());
        Assertions.assertEquals(
                groupLocation, TaskRpc.decodeTaskGroupRequest(clean.encodeRequest()).getLocation());
        Assertions.assertNull(clean.decodeResponse(TaskRpc.encodeEmptyResponse()));

        Set<Long> jobIds = new HashSet<>(Arrays.asList(1L, 2L));
        GetMetricsOperation metrics = new GetMetricsOperation(jobIds, new String[] {"queue_"});
        Assertions.assertEquals(TaskRpc.COLLECT_JOB_METRICS, metrics.rpcMethod());
        TaskRpc.CollectJobMetricsRequest decoded =
                TaskRpc.decodeCollectJobMetricsRequest(metrics.encodeRequest());
        Assertions.assertEquals(jobIds, decoded.getRunningJobIds());
        Assertions.assertArrayEquals(new String[] {"queue_"}, decoded.getMetricNamePrefixes());
        RawJobMetrics collected =
                (RawJobMetrics)
                        metrics.decodeResponse(
                                TaskRpc.encodeRawJobMetricsResponse(
                                        RawJobMetrics.of(new byte[] {9})));
        Assertions.assertArrayEquals(new byte[] {9}, collected.getBlob());

        GetTaskGroupMetricsOperation groupMetrics =
                new GetTaskGroupMetricsOperation(
                        Collections.singletonList(new TaskGroupLocation(5L, 6, 7L)));
        Assertions.assertEquals(TaskRpc.COLLECT_TASK_GROUP_METRICS, groupMetrics.rpcMethod());
        Assertions.assertEquals(
                new TaskGroupLocation(5L, 6, 7L),
                TaskRpc.decodeCollectTaskGroupMetricsRequest(groupMetrics.encodeRequest()).get(0));
        Assertions.assertArrayEquals(
                new byte[] {9},
                ((RawJobMetrics)
                                groupMetrics.decodeResponse(
                                        TaskRpc.encodeRawJobMetricsResponse(
                                                RawJobMetrics.of(new byte[] {9}))))
                        .getBlob());
    }

    private static TaskPayloadSerializer payloadSerializer() {
        return new TaskPayloadSerializer() {
            @Override
            public byte[] serialize(Object payload) {
                return new byte[0];
            }

            @Override
            public Object deserialize(byte[] payload) {
                return payload;
            }
        };
    }

    private static TaskExecutionContext context(TaskRpcTransport transport) {
        return new TaskExecutionContext(
                Mockito.mock(Task.class),
                null,
                Mockito.mock(SeaTunnelEngineContext.class),
                Mockito.mock(TaskExecutionService.class),
                transport);
    }

    private static TaskRpcTransport coordinatorOnly(
            java.util.function.Function<
                            RpcOperation, java.util.concurrent.CompletableFuture<Object>>
                    coordinatorCall) {
        return new TaskRpcTransport() {
            @Override
            public java.util.concurrent.CompletableFuture<Object> callCoordinator(
                    RpcOperation operation) {
                return coordinatorCall.apply(operation);
            }

            @Override
            public java.util.concurrent.CompletableFuture<Object> callMember(
                    Address member, RpcOperation operation) {
                throw new UnsupportedOperationException(
                        "member-directed routing is not configured in this test");
            }
        };
    }
}
