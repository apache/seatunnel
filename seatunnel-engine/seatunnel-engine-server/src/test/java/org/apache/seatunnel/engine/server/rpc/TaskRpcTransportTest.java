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

import org.apache.seatunnel.engine.cluster.exception.ClusterUnavailableException;
import org.apache.seatunnel.engine.cluster.rpc.RpcMethod;
import org.apache.seatunnel.engine.server.TaskExecutionService;
import org.apache.seatunnel.engine.server.checkpoint.operation.TaskReportStatusOperation;
import org.apache.seatunnel.engine.server.common.SeaTunnelEngineContext;
import org.apache.seatunnel.engine.server.execution.Task;
import org.apache.seatunnel.engine.server.execution.TaskExecutionContext;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.SyncWorkerProfileOperation;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;
import org.apache.seatunnel.engine.server.task.statemachine.SeaTunnelTaskState;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import com.hazelcast.cluster.Address;
import com.hazelcast.spi.impl.operationservice.Operation;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicReference;

class TaskRpcTransportTest {

    @Test
    void sendsAnRpcOperationThroughTheConfiguredTransport() {
        AtomicReference<RpcOperation> sent = new AtomicReference<>();
        TaskRpcTransport transport =
                operation -> {
                    sent.set(operation);
                    return java.util.concurrent.CompletableFuture.completedFuture("accepted");
                };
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
                context(operation -> java.util.concurrent.CompletableFuture.completedFuture(null));

        ClusterUnavailableException failure =
                Assertions.assertThrows(
                        ClusterUnavailableException.class,
                        () -> context.sendToMaster(Mockito.mock(Operation.class)));

        Assertions.assertTrue(failure.getMessage().contains("no Hazelcast node"));
    }

    @Test
    void aMemberSendWithoutAHazelcastNodeFailsWithAControlPlaneError() {
        TaskExecutionContext context =
                context(operation -> java.util.concurrent.CompletableFuture.completedFuture(null));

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

    private static TaskExecutionContext context(TaskRpcTransport transport) {
        return new TaskExecutionContext(
                Mockito.mock(Task.class),
                null,
                Mockito.mock(SeaTunnelEngineContext.class),
                Mockito.mock(TaskExecutionService.class),
                transport);
    }
}
