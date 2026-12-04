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
import org.apache.seatunnel.api.serialization.Serializer;
import org.apache.seatunnel.api.source.SourceEvent;
import org.apache.seatunnel.api.source.SourceSplit;
import org.apache.seatunnel.api.tracing.MDCContext;
import org.apache.seatunnel.common.utils.SerializationUtils;
import org.apache.seatunnel.engine.cluster.rpc.InMemoryRpcDispatcher;
import org.apache.seatunnel.engine.core.job.ConnectorJar;
import org.apache.seatunnel.engine.core.job.ConnectorJarIdentifier;
import org.apache.seatunnel.engine.core.job.ConnectorJarType;
import org.apache.seatunnel.engine.server.CoordinatorService;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.TaskExecutionService;
import org.apache.seatunnel.engine.server.checkpoint.ActionStateKey;
import org.apache.seatunnel.engine.server.checkpoint.ActionSubtaskState;
import org.apache.seatunnel.engine.server.exception.TaskGroupContextNotFoundException;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.Task;
import org.apache.seatunnel.engine.server.execution.TaskDeployState;
import org.apache.seatunnel.engine.server.execution.TaskExecutionContext;
import org.apache.seatunnel.engine.server.execution.TaskExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupContext;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskGroupType;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.master.JobMaster;
import org.apache.seatunnel.engine.server.metrics.TaskMetricsSource;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.service.jar.ServerConnectorPackageClient;
import org.apache.seatunnel.engine.server.service.slot.SlotContext;
import org.apache.seatunnel.engine.server.service.slot.SlotService;
import org.apache.seatunnel.engine.server.task.AbstractTask;
import org.apache.seatunnel.engine.server.task.SinkAggregatedCommitterTask;
import org.apache.seatunnel.engine.server.task.SourceSeaTunnelTask;
import org.apache.seatunnel.engine.server.task.SourceSplitEnumeratorTask;
import org.apache.seatunnel.engine.server.task.TaskGroupImmutableInformation;
import org.apache.seatunnel.engine.server.telemetry.log.TaskLogManagerService;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import com.hazelcast.cluster.Address;

import java.net.URL;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

class TaskRpcServiceTest {

    private InMemoryRpcDispatcher dispatcher;
    private SeaTunnelServer server;
    private CoordinatorService coordinatorService;

    @BeforeEach
    void setUp() {
        dispatcher = new InMemoryRpcDispatcher();
        server = Mockito.mock(SeaTunnelServer.class);
        coordinatorService = Mockito.mock(CoordinatorService.class);
        Mockito.when(server.getCoordinatorService()).thenReturn(coordinatorService);
    }

    @Test
    void registersEveryTaskMethod() {
        TaskRpcService.register(dispatcher, server);

        Assertions.assertTrue(dispatcher.handler(TaskRpc.TASK_GROUP_EXECUTING).isPresent());
        Assertions.assertTrue(dispatcher.handler(TaskRpc.TASK_STATUS_UPDATE).isPresent());
        Assertions.assertTrue(dispatcher.handler(TaskRpc.CANCEL_TASK_GROUP).isPresent());
        Assertions.assertTrue(dispatcher.handler(TaskRpc.CLEAN_TASK_GROUP_CONTEXT).isPresent());
        Assertions.assertTrue(dispatcher.handler(TaskRpc.TASK_GROUP_ADDRESS).isPresent());
        Assertions.assertTrue(dispatcher.handler(TaskRpc.CLOSE_READER).isPresent());
        Assertions.assertTrue(dispatcher.handler(TaskRpc.SOURCE_NO_MORE_ELEMENT).isPresent());
        Assertions.assertTrue(dispatcher.handler(TaskRpc.SOURCE_READER_EVENT).isPresent());
        Assertions.assertTrue(dispatcher.handler(TaskRpc.SOURCE_ENUMERATOR_EVENT).isPresent());
        Assertions.assertTrue(dispatcher.handler(TaskRpc.ASSIGN_SPLIT).isPresent());
        Assertions.assertTrue(dispatcher.handler(TaskRpc.REQUEST_SPLIT).isPresent());
        Assertions.assertTrue(dispatcher.handler(TaskRpc.RESTORED_SPLIT).isPresent());
        Assertions.assertTrue(dispatcher.handler(TaskRpc.SINK_REGISTER).isPresent());
        Assertions.assertTrue(dispatcher.handler(TaskRpc.SOURCE_REGISTER).isPresent());
        Assertions.assertTrue(dispatcher.handler(TaskRpc.CLEAN_LOG).isPresent());
        Assertions.assertTrue(dispatcher.handler(TaskRpc.NOTIFY_TASK_START).isPresent());
        Assertions.assertTrue(dispatcher.handler(TaskRpc.SEND_CONNECTOR_JAR).isPresent());
        Assertions.assertTrue(dispatcher.handler(TaskRpc.DELETE_CONNECTOR_JAR).isPresent());
        Assertions.assertTrue(dispatcher.handler(TaskRpc.NOTIFY_TASK_RESTORE).isPresent());
        Assertions.assertTrue(dispatcher.handler(TaskRpc.DEPLOY_TASK).isPresent());
        Assertions.assertTrue(dispatcher.handler(TaskRpc.COLLECT_JOB_METRICS).isPresent());
        Assertions.assertTrue(dispatcher.handler(TaskRpc.COLLECT_TASK_GROUP_METRICS).isPresent());
    }

    @Test
    void taskLocationAndAddressRoundTrip() {
        TaskLocation location = new TaskLocation(new TaskGroupLocation(7L, 3, 42L), 5L, 2);

        TaskLocation decoded =
                TaskRpc.decodeTaskLocationRequest(TaskRpc.encodeTaskLocationRequest(location));
        Address address =
                TaskRpc.decodeAddressResponse(
                        TaskRpc.encodeAddressResponse(
                                Address.createUnresolvedAddress("127.0.0.1", 5801)));

        Assertions.assertEquals(location.getTaskID(), decoded.getTaskID());
        Assertions.assertEquals(2, decoded.getTaskIndex());
        Assertions.assertEquals(42L, decoded.getTaskGroupLocation().getTaskGroupId());
        Assertions.assertEquals("127.0.0.1", address.getHost());
        Assertions.assertEquals(5801, address.getPort());
        Assertions.assertNull(TaskRpc.decodeAddressResponse(TaskRpc.encodeAddressResponse(null)));
    }

    @Test
    void taskRestoreRequestRoundTripsTheActionState() {
        TaskLocation location = new TaskLocation(new TaskGroupLocation(7L, 3, 42L), 5L, 2);
        List<ActionSubtaskState> states =
                Arrays.asList(
                        new ActionSubtaskState(
                                new ActionStateKey("ActionStateKey - sink"),
                                3,
                                Collections.singletonList(new byte[] {1, 2, 3})));

        TaskRpc.TaskRestoreRequest decoded =
                TaskRpc.decodeTaskRestoreRequest(
                        TaskRpc.encodeTaskRestoreRequest(location, states));

        Assertions.assertEquals(location.getTaskID(), decoded.getTaskLocation().getTaskID());
        Assertions.assertEquals(1, decoded.getStates().size());
        Assertions.assertEquals(
                "ActionStateKey - sink", decoded.getStates().get(0).getStateKey().getName());
        Assertions.assertEquals(3, decoded.getStates().get(0).getIndex());
        Assertions.assertArrayEquals(
                new byte[] {1, 2, 3}, decoded.getStates().get(0).getState().get(0));
    }

    @Test
    void connectorJarRequestRoundTripsJarAndIdentity() {
        ConnectorJar jar =
                ConnectorJar.createConnectorJar(
                        ConnectorJarType.CONNECTOR_PLUGIN_JAR,
                        new byte[] {1, 2, 3},
                        "connector.jar");
        ConnectorJarIdentifier identifier =
                ConnectorJarIdentifier.of(
                        ConnectorJarType.CONNECTOR_PLUGIN_JAR, "connector.jar", "/tmp/storage");

        TaskRpc.ConnectorJarRequest decoded =
                TaskRpc.decodeConnectorJarRequest(
                        TaskRpc.encodeConnectorJarRequest(jar, identifier));

        Assertions.assertArrayEquals(new byte[] {1, 2, 3}, decoded.getConnectorJar().getData());
        Assertions.assertEquals(
                ConnectorJarType.CONNECTOR_PLUGIN_JAR, decoded.getConnectorJar().getType());
        Assertions.assertEquals("connector.jar", decoded.getConnectorJar().getFileName());
        Assertions.assertEquals("connector.jar", decoded.getIdentifier().getFileName());
        Assertions.assertEquals("/tmp/storage", decoded.getIdentifier().getStoragePath());
    }

    @Test
    void connectorJarHandlerStoresTheJarOnTheWorker() {
        TaskExecutionService taskExecutionService = Mockito.mock(TaskExecutionService.class);
        ServerConnectorPackageClient packageClient =
                Mockito.mock(ServerConnectorPackageClient.class);
        Mockito.when(server.getTaskExecutionService()).thenReturn(taskExecutionService);
        Mockito.when(taskExecutionService.getServerConnectorPackageClient())
                .thenReturn(packageClient);
        TaskRpcService.register(dispatcher, server);
        ConnectorJar jar =
                ConnectorJar.createConnectorJar(
                        ConnectorJarType.CONNECTOR_PLUGIN_JAR,
                        new byte[] {1, 2, 3},
                        "connector.jar");
        ConnectorJarIdentifier identifier =
                ConnectorJarIdentifier.of(
                        ConnectorJarType.CONNECTOR_PLUGIN_JAR, "connector.jar", "/tmp/storage");

        TaskRpc.decodeEmptyResponse(
                dispatcher.invoke(
                        TaskRpc.SEND_CONNECTOR_JAR,
                        TaskRpc.encodeConnectorJarRequest(jar, identifier)));

        Mockito.verify(packageClient)
                .storageConnectorJarFile(Mockito.eq(jar.getData()), Mockito.any());
    }

    @Test
    void connectorJarDeletionRoundTripsTheIdentity() {
        ConnectorJarIdentifier identifier =
                ConnectorJarIdentifier.of(
                        ConnectorJarType.CONNECTOR_PLUGIN_JAR, "connector.jar", "/tmp/storage");

        ConnectorJarIdentifier decoded =
                TaskRpc.decodeDeleteConnectorJarRequest(
                        TaskRpc.encodeDeleteConnectorJarRequest(identifier));

        Assertions.assertEquals("connector.jar", decoded.getFileName());
        Assertions.assertEquals("/tmp/storage", decoded.getStoragePath());
        Assertions.assertEquals(ConnectorJarType.CONNECTOR_PLUGIN_JAR, decoded.getType());
    }

    @Test
    void connectorJarDeletionHandlerRemovesTheJarOnTheWorker() {
        TaskExecutionService taskExecutionService = Mockito.mock(TaskExecutionService.class);
        ServerConnectorPackageClient packageClient =
                Mockito.mock(ServerConnectorPackageClient.class);
        Mockito.when(server.getTaskExecutionService()).thenReturn(taskExecutionService);
        Mockito.when(taskExecutionService.getServerConnectorPackageClient())
                .thenReturn(packageClient);
        TaskRpcService.register(dispatcher, server);
        ConnectorJarIdentifier identifier =
                ConnectorJarIdentifier.of(
                        ConnectorJarType.CONNECTOR_PLUGIN_JAR, "connector.jar", "/tmp/storage");

        TaskRpc.decodeEmptyResponse(
                dispatcher.invoke(
                        TaskRpc.DELETE_CONNECTOR_JAR,
                        TaskRpc.encodeDeleteConnectorJarRequest(identifier)));

        Mockito.verify(packageClient).deleteConnectorJar(Mockito.any(ConnectorJarIdentifier.class));
    }

    @Test
    void notifyTaskStartHandlerStartsTheTaskCall() throws Exception {
        TaskExecutionService taskExecutionService = Mockito.mock(TaskExecutionService.class);
        Mockito.when(server.getTaskExecutionService()).thenReturn(taskExecutionService);
        AbstractTask task = Mockito.mock(AbstractTask.class);
        TaskLocation location = new TaskLocation(new TaskGroupLocation(7L, 3, 42L), 5L, 2);
        Mockito.when(taskExecutionService.getTask(location)).thenReturn(task);
        TaskRpcService.register(dispatcher, server);

        TaskRpc.decodeEmptyResponse(
                dispatcher.invoke(
                        TaskRpc.NOTIFY_TASK_START, TaskRpc.encodeTaskLocationRequest(location)));

        Mockito.verify(task).startCall();
    }

    @Test
    void cleanLogHandlerDelegatesToTheLogManager() {
        TaskLogManagerService logManager = Mockito.mock(TaskLogManagerService.class);
        Mockito.when(server.getTaskLogManagerService()).thenReturn(logManager);
        TaskRpcService.register(dispatcher, server);

        TaskRpc.decodeEmptyResponse(
                dispatcher.invoke(TaskRpc.CLEAN_LOG, TaskRpc.encodeJobIdRequest(7L)));

        Mockito.verify(logManager).clean(7L);
    }

    @Test
    void sourceNoMoreElementRequestRoundTripsBothTasks() {
        TaskLocation current = new TaskLocation(new TaskGroupLocation(7L, 3, 42L), 5L, 1);
        TaskLocation enumerator = new TaskLocation(new TaskGroupLocation(7L, 3, 42L), 6L, 0);

        TaskRpc.SourceNoMoreElementRequest decoded =
                TaskRpc.decodeSourceNoMoreElementRequest(
                        TaskRpc.encodeSourceNoMoreElementRequest(current, enumerator));

        Assertions.assertEquals(current.getTaskID(), decoded.getCurrentTask().getTaskID());
        Assertions.assertEquals(enumerator.getTaskID(), decoded.getEnumeratorTask().getTaskID());
        Assertions.assertEquals(1, decoded.getCurrentTask().getTaskIndex());
    }

    @Test
    void closeReaderHandlerClosesTheTask() throws Exception {
        TaskExecutionService taskExecutionService = Mockito.mock(TaskExecutionService.class);
        Mockito.when(server.getTaskExecutionService()).thenReturn(taskExecutionService);
        Task task = Mockito.mock(Task.class);
        TaskLocation location = new TaskLocation(new TaskGroupLocation(7L, 3, 42L), 5L, 2);
        Mockito.when(taskExecutionService.getTask(location)).thenReturn(task);
        TaskRpcService.register(dispatcher, server);

        TaskRpc.decodeEmptyResponse(
                dispatcher.invoke(
                        TaskRpc.CLOSE_READER, TaskRpc.encodeTaskLocationRequest(location)));

        Mockito.verify(task).close();
    }

    @Test
    void sourceNoMoreElementHandlerNotifiesTheEnumerator() throws Exception {
        TaskExecutionService taskExecutionService = Mockito.mock(TaskExecutionService.class);
        Mockito.when(server.getTaskExecutionService()).thenReturn(taskExecutionService);
        TaskGroupContext groupContext = Mockito.mock(TaskGroupContext.class);
        TaskLocation current = new TaskLocation(new TaskGroupLocation(7L, 3, 42L), 5L, 1);
        TaskLocation enumerator = new TaskLocation(new TaskGroupLocation(7L, 3, 42L), 6L, 0);
        SourceSplitEnumeratorTask<?> enumeratorTask = Mockito.mock(SourceSplitEnumeratorTask.class);
        Mockito.when(taskExecutionService.getExecutionContext(enumerator.getTaskGroupLocation()))
                .thenReturn(groupContext);
        Mockito.when(groupContext.getClassLoader(enumerator.getTaskID()))
                .thenReturn(getClass().getClassLoader());
        Mockito.when(taskExecutionService.getTask(enumerator)).thenReturn(enumeratorTask);
        TaskRpcService.register(dispatcher, server);

        TaskRpc.decodeEmptyResponse(
                dispatcher.invoke(
                        TaskRpc.SOURCE_NO_MORE_ELEMENT,
                        TaskRpc.encodeSourceNoMoreElementRequest(current, enumerator)));

        Mockito.verify(enumeratorTask).readerFinished(current);
    }

    @Test
    void sourceEventRequestRoundTripsBothTasksAndBytes() {
        TaskLocation target = new TaskLocation(new TaskGroupLocation(7L, 3, 42L), 6L, 0);
        TaskLocation current = new TaskLocation(new TaskGroupLocation(7L, 3, 42L), 5L, 1);
        byte[] event = SerializationUtils.serialize(new TestSourceEvent());

        TaskRpc.SourceEventRequest decoded =
                TaskRpc.decodeSourceEventRequest(
                        TaskRpc.encodeSourceEventRequest(target, current, event));

        Assertions.assertEquals(target, decoded.getTaskLocation());
        Assertions.assertEquals(current, decoded.getCurrentTaskLocation());
        Assertions.assertArrayEquals(event, decoded.getSourceEvent());
    }

    @Test
    void sourceReaderEventHandlerForwardsTheEventToTheEnumerator() throws Exception {
        TaskExecutionService taskExecutionService = Mockito.mock(TaskExecutionService.class);
        Mockito.when(server.getTaskExecutionService()).thenReturn(taskExecutionService);
        TaskGroupContext groupContext = Mockito.mock(TaskGroupContext.class);
        TaskLocation current = new TaskLocation(new TaskGroupLocation(7L, 3, 42L), 5L, 1);
        TaskLocation enumerator = new TaskLocation(new TaskGroupLocation(7L, 3, 42L), 6L, 0);
        SourceSplitEnumeratorTask<?> enumeratorTask = Mockito.mock(SourceSplitEnumeratorTask.class);
        Mockito.when(taskExecutionService.getTask(enumerator)).thenReturn((Task) enumeratorTask);
        Mockito.when(enumeratorTask.getTaskID()).thenReturn(enumerator.getTaskID());
        Mockito.when(taskExecutionService.getExecutionContext(enumerator.getTaskGroupLocation()))
                .thenReturn(groupContext);
        Mockito.when(groupContext.getClassLoader(enumerator.getTaskID()))
                .thenReturn(getClass().getClassLoader());
        TaskRpcService.register(dispatcher, server);

        TaskRpc.decodeEmptyResponse(
                dispatcher.invoke(
                        TaskRpc.SOURCE_READER_EVENT,
                        TaskRpc.encodeSourceEventRequest(
                                enumerator,
                                current,
                                SerializationUtils.serialize(new TestSourceEvent()))));

        Mockito.verify(enumeratorTask)
                .handleSourceEvent(
                        Mockito.eq(current.getTaskIndex()), Mockito.any(SourceEvent.class));
    }

    @Test
    void sourceEnumeratorEventHandlerForwardsTheEventToTheReader() throws Exception {
        TaskExecutionService taskExecutionService = Mockito.mock(TaskExecutionService.class);
        Mockito.when(server.getTaskExecutionService()).thenReturn(taskExecutionService);
        TaskGroupContext groupContext = Mockito.mock(TaskGroupContext.class);
        TaskLocation enumerator = new TaskLocation(new TaskGroupLocation(7L, 3, 42L), 6L, 0);
        TaskLocation reader = new TaskLocation(new TaskGroupLocation(7L, 3, 42L), 5L, 1);
        SourceSeaTunnelTask<?, ?> readerTask = Mockito.mock(SourceSeaTunnelTask.class);
        Mockito.when(taskExecutionService.getTask(reader)).thenReturn((Task) readerTask);
        Mockito.when(readerTask.getTaskID()).thenReturn(reader.getTaskID());
        Mockito.when(taskExecutionService.getExecutionContext(reader.getTaskGroupLocation()))
                .thenReturn(groupContext);
        Mockito.when(groupContext.getClassLoader(reader.getTaskID()))
                .thenReturn(getClass().getClassLoader());
        TaskRpcService.register(dispatcher, server);

        TaskRpc.decodeEmptyResponse(
                dispatcher.invoke(
                        TaskRpc.SOURCE_ENUMERATOR_EVENT,
                        TaskRpc.encodeSourceEventRequest(
                                reader,
                                enumerator,
                                SerializationUtils.serialize(new TestSourceEvent()))));

        Mockito.verify(readerTask).receivedSourceEvent(Mockito.any(SourceEvent.class));
    }

    @Test
    void splitRequestsRoundTripTheirFields() {
        TaskLocation reader = new TaskLocation(new TaskGroupLocation(7L, 3, 42L), 5L, 1);
        TaskLocation enumerator = new TaskLocation(new TaskGroupLocation(7L, 3, 42L), 6L, 0);

        TaskRpc.SplitAssignmentRequest assignment =
                TaskRpc.decodeSplitAssignmentRequest(
                        TaskRpc.encodeSplitAssignmentRequest(
                                reader, Arrays.asList(new byte[] {1}, new byte[] {2, 3})));
        TaskRpc.RequestSplitRequest request =
                TaskRpc.decodeRequestSplitRequest(
                        TaskRpc.encodeRequestSplitRequest(reader, enumerator));
        TaskRpc.RestoredSplitRequest restored =
                TaskRpc.decodeRestoredSplitRequest(
                        TaskRpc.encodeRestoredSplitRequest(
                                enumerator, Arrays.asList(new byte[] {4}), 2));

        Assertions.assertEquals(reader, assignment.getTaskLocation());
        Assertions.assertArrayEquals(new byte[] {1}, assignment.getSplits().get(0));
        Assertions.assertArrayEquals(new byte[] {2, 3}, assignment.getSplits().get(1));
        Assertions.assertEquals(reader, request.getTaskLocation());
        Assertions.assertEquals(enumerator, request.getEnumeratorTask());
        Assertions.assertEquals(enumerator, restored.getTaskLocation());
        Assertions.assertArrayEquals(new byte[] {4}, restored.getSplits().get(0));
        Assertions.assertEquals(2, restored.getSubtaskIndex());
    }

    @SuppressWarnings("unchecked")
    @Test
    void assignSplitHandlerDeserializesAndDeliversTheSplits() throws Exception {
        TaskExecutionService taskExecutionService = Mockito.mock(TaskExecutionService.class);
        Mockito.when(server.getTaskExecutionService()).thenReturn(taskExecutionService);
        TaskGroupContext groupContext = Mockito.mock(TaskGroupContext.class);
        TaskLocation reader = new TaskLocation(new TaskGroupLocation(7L, 3, 42L), 5L, 1);
        SourceSeaTunnelTask readerTask = Mockito.mock(SourceSeaTunnelTask.class);
        Serializer<SourceSplit> splitSerializer = Mockito.mock(Serializer.class);
        SourceSplit split = Mockito.mock(SourceSplit.class);
        Mockito.when(taskExecutionService.getTask(reader)).thenReturn((Task) readerTask);
        Mockito.when(readerTask.getTaskID()).thenReturn(reader.getTaskID());
        Mockito.when(taskExecutionService.getExecutionContext(reader.getTaskGroupLocation()))
                .thenReturn(groupContext);
        Mockito.when(groupContext.getClassLoader(reader.getTaskID()))
                .thenReturn(getClass().getClassLoader());
        Mockito.when(readerTask.getSplitSerializer()).thenReturn(splitSerializer);
        Mockito.when(splitSerializer.deserialize(Mockito.any())).thenReturn(split);
        TaskRpcService.register(dispatcher, server);

        TaskRpc.decodeEmptyResponse(
                dispatcher.invoke(
                        TaskRpc.ASSIGN_SPLIT,
                        TaskRpc.encodeSplitAssignmentRequest(
                                reader, Collections.singletonList(new byte[] {1}))));

        Mockito.verify(readerTask)
                .receivedSourceSplit(Mockito.eq(Collections.singletonList(split)));
    }

    @Test
    void requestSplitHandlerAsksTheEnumerator() throws Exception {
        TaskExecutionService taskExecutionService = Mockito.mock(TaskExecutionService.class);
        Mockito.when(server.getTaskExecutionService()).thenReturn(taskExecutionService);
        TaskGroupContext groupContext = Mockito.mock(TaskGroupContext.class);
        TaskLocation reader = new TaskLocation(new TaskGroupLocation(7L, 3, 42L), 5L, 1);
        TaskLocation enumerator = new TaskLocation(new TaskGroupLocation(7L, 3, 42L), 6L, 0);
        SourceSplitEnumeratorTask<?> enumeratorTask = Mockito.mock(SourceSplitEnumeratorTask.class);
        Mockito.when(taskExecutionService.getTask(enumerator)).thenReturn((Task) enumeratorTask);
        Mockito.when(taskExecutionService.getExecutionContext(enumerator.getTaskGroupLocation()))
                .thenReturn(groupContext);
        Mockito.when(groupContext.getClassLoader(reader.getTaskID()))
                .thenReturn(getClass().getClassLoader());
        TaskRpcService.register(dispatcher, server);

        TaskRpc.decodeEmptyResponse(
                dispatcher.invoke(
                        TaskRpc.REQUEST_SPLIT,
                        TaskRpc.encodeRequestSplitRequest(reader, enumerator)));

        Mockito.verify(enumeratorTask).requestSplit(reader.getTaskIndex());
    }

    @SuppressWarnings("unchecked")
    @Test
    void restoredSplitHandlerAddsTheSplitsBack() throws Exception {
        TaskExecutionService taskExecutionService = Mockito.mock(TaskExecutionService.class);
        Mockito.when(server.getTaskExecutionService()).thenReturn(taskExecutionService);
        TaskGroupContext groupContext = Mockito.mock(TaskGroupContext.class);
        TaskLocation enumerator = new TaskLocation(new TaskGroupLocation(7L, 3, 42L), 6L, 0);
        SourceSplitEnumeratorTask enumeratorTask = Mockito.mock(SourceSplitEnumeratorTask.class);
        Serializer<SourceSplit> splitSerializer = Mockito.mock(Serializer.class);
        SourceSplit split = Mockito.mock(SourceSplit.class);
        Mockito.when(taskExecutionService.getTask(enumerator)).thenReturn((Task) enumeratorTask);
        Mockito.when(enumeratorTask.getTaskID()).thenReturn(enumerator.getTaskID());
        Mockito.when(taskExecutionService.getExecutionContext(enumerator.getTaskGroupLocation()))
                .thenReturn(groupContext);
        Mockito.when(groupContext.getClassLoader(enumerator.getTaskID()))
                .thenReturn(getClass().getClassLoader());
        Mockito.when(enumeratorTask.getSplitSerializer()).thenReturn(splitSerializer);
        Mockito.when(splitSerializer.deserialize(Mockito.any())).thenReturn(split);
        TaskRpcService.register(dispatcher, server);

        TaskRpc.decodeEmptyResponse(
                dispatcher.invoke(
                        TaskRpc.RESTORED_SPLIT,
                        TaskRpc.encodeRestoredSplitRequest(
                                enumerator, Collections.singletonList(new byte[] {1}), 2)));

        Mockito.verify(enumeratorTask)
                .addSplitsBack(Mockito.eq(Collections.singletonList(split)), Mockito.eq(2));
    }

    @Test
    void registerRequestsRoundTripTasksAndCallerAddress() {
        TaskLocation writer = new TaskLocation(new TaskGroupLocation(7L, 3, 42L), 5L, 1);
        TaskLocation committer = new TaskLocation(new TaskGroupLocation(7L, 3, 42L), 6L, 0);
        Address caller = Address.createUnresolvedAddress("127.0.0.1", 5801);

        TaskRpc.SinkRegisterRequest sink =
                TaskRpc.decodeSinkRegisterRequest(
                        TaskRpc.encodeSinkRegisterRequest(writer, committer, caller));
        TaskRpc.SourceRegisterRequest source =
                TaskRpc.decodeSourceRegisterRequest(
                        TaskRpc.encodeSourceRegisterRequest(writer, committer, caller));

        Assertions.assertEquals(writer, sink.getWriterTask());
        Assertions.assertEquals(committer, sink.getCommitterTask());
        Assertions.assertEquals("127.0.0.1", sink.getCallerAddress().getHost());
        Assertions.assertEquals(5801, sink.getCallerAddress().getPort());
        Assertions.assertEquals(writer, source.getReaderTask());
        Assertions.assertEquals(committer, source.getEnumeratorTask());
        Assertions.assertEquals("127.0.0.1", source.getCallerAddress().getHost());
        Assertions.assertEquals(5801, source.getCallerAddress().getPort());
    }

    @Test
    void sinkRegisterHandlerRegistersTheWriterWithItsMember() throws Exception {
        TaskExecutionService taskExecutionService = Mockito.mock(TaskExecutionService.class);
        Mockito.when(server.getTaskExecutionService()).thenReturn(taskExecutionService);
        TaskLocation writer = new TaskLocation(new TaskGroupLocation(7L, 3, 42L), 5L, 1);
        TaskLocation committer = new TaskLocation(new TaskGroupLocation(7L, 3, 42L), 6L, 0);
        SinkAggregatedCommitterTask<?, ?> committerTask =
                Mockito.mock(SinkAggregatedCommitterTask.class);
        Mockito.when(taskExecutionService.getTask(committer)).thenReturn((Task) committerTask);
        Address caller = Address.createUnresolvedAddress("127.0.0.1", 5801);
        TaskRpcService.register(dispatcher, server);

        TaskRpc.decodeEmptyResponse(
                dispatcher.invoke(
                        TaskRpc.SINK_REGISTER,
                        TaskRpc.encodeSinkRegisterRequest(writer, committer, caller)));

        ArgumentCaptor<Address> addressCaptor = ArgumentCaptor.forClass(Address.class);
        Mockito.verify(committerTask)
                .receivedWriterRegister(Mockito.eq(writer), addressCaptor.capture());
        Assertions.assertEquals("127.0.0.1", addressCaptor.getValue().getHost());
        Assertions.assertEquals(5801, addressCaptor.getValue().getPort());
    }

    @Test
    void sourceRegisterHandlerRegistersTheReaderWithItsMember() throws Exception {
        TaskExecutionService taskExecutionService = Mockito.mock(TaskExecutionService.class);
        Mockito.when(server.getTaskExecutionService()).thenReturn(taskExecutionService);
        TaskGroupContext groupContext = Mockito.mock(TaskGroupContext.class);
        TaskLocation reader = new TaskLocation(new TaskGroupLocation(7L, 3, 42L), 5L, 1);
        TaskLocation enumerator = new TaskLocation(new TaskGroupLocation(7L, 3, 42L), 6L, 0);
        SourceSplitEnumeratorTask<?> enumeratorTask = Mockito.mock(SourceSplitEnumeratorTask.class);
        TaskExecutionContext taskContext = Mockito.mock(TaskExecutionContext.class);
        Mockito.when(taskExecutionService.getTask(enumerator)).thenReturn((Task) enumeratorTask);
        Mockito.when(taskExecutionService.getExecutionContext(enumerator.getTaskGroupLocation()))
                .thenReturn(groupContext);
        Mockito.when(groupContext.getClassLoader(enumerator.getTaskID()))
                .thenReturn(getClass().getClassLoader());
        Mockito.when(enumeratorTask.getExecutionContext()).thenReturn(taskContext);
        Mockito.when(taskContext.getTaskExecutionService()).thenReturn(taskExecutionService);
        Mockito.doAnswer(
                        invocation -> {
                            invocation.getArgument(1, Runnable.class).run();
                            return null;
                        })
                .when(taskExecutionService)
                .asyncExecuteFunction(
                        Mockito.eq(enumerator.getTaskGroupLocation()), Mockito.any(Runnable.class));
        Address caller = Address.createUnresolvedAddress("127.0.0.1", 5801);
        TaskRpcService.register(dispatcher, server);

        TaskRpc.decodeEmptyResponse(
                dispatcher.invoke(
                        TaskRpc.SOURCE_REGISTER,
                        TaskRpc.encodeSourceRegisterRequest(reader, enumerator, caller)));

        ArgumentCaptor<Address> addressCaptor = ArgumentCaptor.forClass(Address.class);
        Mockito.verify(enumeratorTask).receivedReader(Mockito.eq(reader), addressCaptor.capture());
        Assertions.assertEquals("127.0.0.1", addressCaptor.getValue().getHost());
        Assertions.assertEquals(5801, addressCaptor.getValue().getPort());
    }

    private static final class TestSourceEvent implements SourceEvent {
        private static final long serialVersionUID = 1L;
    }

    @Test
    void taskGroupAddressHandlerAsksTheJobMaster() {
        JobMaster jobMaster = Mockito.mock(JobMaster.class);
        Mockito.when(coordinatorService.getJobMaster(7L)).thenReturn(jobMaster);
        TaskGroupLocation group = new TaskGroupLocation(7L, 3, 42L);
        TaskLocation location = new TaskLocation(group, 5L, 2);
        Mockito.when(jobMaster.queryTaskGroupAddress(group))
                .thenReturn(Address.createUnresolvedAddress("127.0.0.1", 5801));
        TaskRpcService.register(dispatcher, server);

        Address address =
                TaskRpc.decodeAddressResponse(
                        dispatcher.invoke(
                                TaskRpc.TASK_GROUP_ADDRESS,
                                TaskRpc.encodeTaskLocationRequest(location)));

        Assertions.assertEquals(5801, address.getPort());
        Mockito.verify(jobMaster).queryTaskGroupAddress(group);
    }

    @Test
    void cancelAndCleanHandlersDelegateToTheTaskExecutionService() {
        TaskExecutionService taskExecutionService = Mockito.mock(TaskExecutionService.class);
        Mockito.when(server.getTaskExecutionService()).thenReturn(taskExecutionService);
        TaskRpcService.register(dispatcher, server);
        TaskGroupLocation location = new TaskGroupLocation(7L, 3, 42L);

        dispatcher.invoke(TaskRpc.CANCEL_TASK_GROUP, TaskRpc.encodeTaskGroupRequest(location));
        dispatcher.invoke(
                TaskRpc.CLEAN_TASK_GROUP_CONTEXT, TaskRpc.encodeTaskGroupRequest(location));

        Mockito.verify(taskExecutionService).cancelTaskGroup(location);
        Mockito.verify(taskExecutionService).notifyCleanTaskGroupContext(location);
    }

    @Test
    void taskStatusUpdateRoundTripsTheStateAndTracingContext() {
        TaskGroupLocation location = new TaskGroupLocation(7L, 3, 42L);
        TaskExecutionState state = new TaskExecutionState(location, ExecutionState.FAILED, "boom");

        TaskRpc.TaskStatusUpdateRequest decoded =
                TaskRpc.decodeTaskStatusUpdateRequest(TaskRpc.encodeTaskStatusUpdateRequest(state));

        Assertions.assertEquals(location, decoded.getState().getTaskGroupLocation());
        Assertions.assertEquals(ExecutionState.FAILED, decoded.getState().getExecutionState());
        Assertions.assertEquals("boom", decoded.getState().getThrowableMsg());
        Assertions.assertNotNull(decoded.getContext());
    }

    @Test
    void statusUpdateHandlerDelegatesToTheCoordinator() {
        TaskRpcService.register(dispatcher, server);
        TaskGroupLocation location = new TaskGroupLocation(7L, 3, 42L);
        TaskExecutionState state = new TaskExecutionState(location, ExecutionState.FINISHED);
        AtomicReference<TaskExecutionState> reported = new AtomicReference<>();
        Mockito.doAnswer(
                        invocation -> {
                            reported.set(invocation.getArgument(0));
                            return null;
                        })
                .when(coordinatorService)
                .updateTaskExecutionState(Mockito.any());

        byte[] response =
                dispatcher.invoke(
                        TaskRpc.TASK_STATUS_UPDATE, TaskRpc.encodeTaskStatusUpdateRequest(state));
        TaskRpc.decodeEmptyResponse(response);

        Assertions.assertEquals(location, reported.get().getTaskGroupLocation());
        Assertions.assertEquals(ExecutionState.FINISHED, reported.get().getExecutionState());
    }

    @Test
    void executingHandlerAnswersFromTheTaskExecutionService() {
        TaskExecutionService taskExecutionService = Mockito.mock(TaskExecutionService.class);
        Mockito.when(server.getTaskExecutionService()).thenReturn(taskExecutionService);
        TaskRpcService.register(dispatcher, server);
        TaskGroupLocation running = new TaskGroupLocation(7L, 3, 42L);
        TaskGroupLocation unknown = new TaskGroupLocation(7L, 3, 43L);
        Mockito.when(taskExecutionService.getActiveExecutionContext(running))
                .thenReturn(Mockito.mock(TaskGroupContext.class));
        Mockito.when(taskExecutionService.getActiveExecutionContext(unknown))
                .thenThrow(new TaskGroupContextNotFoundException(unknown.toString()));

        Assertions.assertTrue(invokeExecutingCheck(running));
        Assertions.assertFalse(invokeExecutingCheck(unknown));
    }

    @Test
    void executingHandlerRunsInsideTheCallerTracingContext() {
        TaskExecutionService taskExecutionService = Mockito.mock(TaskExecutionService.class);
        Mockito.when(server.getTaskExecutionService()).thenReturn(taskExecutionService);
        TaskRpcService.register(dispatcher, server);
        TaskGroupLocation location = new TaskGroupLocation(7L, 3, 42L);
        AtomicReference<String> traceId = new AtomicReference<>();
        Mockito.when(taskExecutionService.getActiveExecutionContext(location))
                .thenAnswer(
                        invocation -> {
                            traceId.set(MDCContext.current().toString());
                            return Mockito.mock(TaskGroupContext.class);
                        });

        MDCContext context = MDCContext.of(11L, 22L, 33L);
        byte[] request;
        try (MDCContext ignored = context.activate()) {
            request = TaskRpc.encodeTaskGroupExecutingRequest(location);
        }
        dispatcher.invoke(TaskRpc.TASK_GROUP_EXECUTING, request);

        Assertions.assertEquals("11/22/33", traceId.get());
    }

    @Test
    void deployTaskRoundTripsAndReachesTheTaskExecutionService() throws Exception {
        TaskExecutionService taskExecutionService = Mockito.mock(TaskExecutionService.class);
        SlotContext slotContext = Mockito.mock(SlotContext.class);
        Mockito.when(slotContext.getTaskExecutionService()).thenReturn(taskExecutionService);
        SlotService slotService = Mockito.mock(SlotService.class);
        Mockito.when(slotService.getSlotContext(Mockito.any())).thenReturn(slotContext);
        Mockito.when(server.getSlotService()).thenReturn(slotService);
        Mockito.when(
                        taskExecutionService.deployTask(
                                Mockito.any(TaskGroupImmutableInformation.class)))
                .thenReturn(TaskDeployState.success());

        TaskGroupLocation location = new TaskGroupLocation(11L, 1, 2L);
        TaskGroupImmutableInformation group =
                new TaskGroupImmutableInformation(
                        11L,
                        3L,
                        TaskGroupType.INTERMEDIATE_BLOCKING_QUEUE,
                        location,
                        "deploy-group",
                        Collections.singletonList(new byte[] {1, 2, 3}),
                        Collections.singletonList(
                                Collections.singleton(new URL("file:///tmp/task.jar"))),
                        Collections.singletonList(
                                Collections.singleton(
                                        ConnectorJarIdentifier.of(
                                                ConnectorJarType.CONNECTOR_PLUGIN_JAR,
                                                "connector.jar",
                                                "/tmp/connector.jar"))));
        SlotProfile slot = new SlotProfile(new Address("localhost", 5701), 7, null, "sequence");

        byte[] request = TaskRpc.encodeDeployTaskRequest(group, slot);
        TaskRpc.DeployTaskRequest decoded = TaskRpc.decodeDeployTaskRequest(request);
        Assertions.assertEquals(11L, decoded.getGroup().getJobId());
        Assertions.assertEquals(3L, decoded.getGroup().getExecutionId());
        Assertions.assertEquals(
                TaskGroupType.INTERMEDIATE_BLOCKING_QUEUE, decoded.getGroup().getTaskGroupType());
        Assertions.assertArrayEquals(
                new byte[] {1, 2, 3}, decoded.getGroup().getTasksData().get(0));
        Assertions.assertEquals(
                new URL("file:///tmp/task.jar"),
                decoded.getGroup().getJars().get(0).iterator().next());
        Assertions.assertEquals(5701, decoded.getWorker().getPort());
        Assertions.assertEquals(7, decoded.getSlotId());

        TaskRpcService.register(dispatcher, server);
        TaskDeployState response =
                TaskRpc.decodeTaskDeployStateResponse(
                        dispatcher.invoke(TaskRpc.DEPLOY_TASK, request));

        Assertions.assertTrue(response.isSuccess());
        ArgumentCaptor<TaskGroupImmutableInformation> captor =
                ArgumentCaptor.forClass(TaskGroupImmutableInformation.class);
        Mockito.verify(taskExecutionService).deployTask(captor.capture());
        Assertions.assertEquals(11L, captor.getValue().getJobId());
        Assertions.assertEquals("deploy-group", captor.getValue().getTaskGroupName());
        Assertions.assertArrayEquals(new byte[] {1, 2, 3}, captor.getValue().getTasksData().get(0));
    }

    @Test
    void deployTaskResponseKeepsAFailureMessage() {
        TaskDeployState failed = new TaskDeployState(false, "boom");

        TaskDeployState decoded =
                TaskRpc.decodeTaskDeployStateResponse(
                        TaskRpc.encodeTaskDeployStateResponse(failed));

        Assertions.assertFalse(decoded.isSuccess());
        Assertions.assertEquals("boom", decoded.getThrowableMsg());
    }

    @Test
    void jobMetricsRequestRoundTripsAndReachesTheMetricsSource() throws Exception {
        TaskMetricsSource source = Mockito.mock(TaskMetricsSource.class);
        Mockito.when(source.collectJobMetrics(Mockito.anySet(), Mockito.any()))
                .thenReturn(RawJobMetrics.of(new byte[] {4, 5, 6}));
        Mockito.when(server.getTaskMetricsSource()).thenReturn(source);

        Set<Long> jobIds = new HashSet<>(Arrays.asList(1L, 2L));
        String[] prefixes = {"intermediate_queue_", null};
        byte[] request = TaskRpc.encodeCollectJobMetricsRequest(jobIds, prefixes);

        TaskRpc.CollectJobMetricsRequest decoded = TaskRpc.decodeCollectJobMetricsRequest(request);
        Assertions.assertEquals(jobIds, decoded.getRunningJobIds());
        Assertions.assertArrayEquals(prefixes, decoded.getMetricNamePrefixes());
        Assertions.assertNull(
                TaskRpc.decodeCollectJobMetricsRequest(
                                TaskRpc.encodeCollectJobMetricsRequest(jobIds, null))
                        .getMetricNamePrefixes());

        TaskRpcService.register(dispatcher, server);
        RawJobMetrics metrics =
                TaskRpc.decodeRawJobMetricsResponse(
                        dispatcher.invoke(TaskRpc.COLLECT_JOB_METRICS, request));

        Assertions.assertArrayEquals(new byte[] {4, 5, 6}, metrics.getBlob());
        Mockito.verify(source).collectJobMetrics(jobIds, prefixes);
    }

    @Test
    void taskGroupMetricsRequestRoundTripsAndReachesTheMetricsSource() throws Exception {
        TaskMetricsSource source = Mockito.mock(TaskMetricsSource.class);
        Mockito.when(source.collectTaskGroupMetrics(Mockito.anyList()))
                .thenReturn(RawJobMetrics.of(new byte[] {7, 8}));
        Mockito.when(server.getTaskMetricsSource()).thenReturn(source);

        List<TaskGroupLocation> locations =
                Arrays.asList(new TaskGroupLocation(5L, 1, 2L), new TaskGroupLocation(6L, 3, 4L));
        byte[] request = TaskRpc.encodeCollectTaskGroupMetricsRequest(locations);
        Assertions.assertEquals(locations, TaskRpc.decodeCollectTaskGroupMetricsRequest(request));

        TaskRpcService.register(dispatcher, server);
        RawJobMetrics metrics =
                TaskRpc.decodeRawJobMetricsResponse(
                        dispatcher.invoke(TaskRpc.COLLECT_TASK_GROUP_METRICS, request));

        Assertions.assertArrayEquals(new byte[] {7, 8}, metrics.getBlob());
        Mockito.verify(source).collectTaskGroupMetrics(locations);
    }

    private boolean invokeExecutingCheck(TaskGroupLocation location) {
        return TaskRpc.decodeBooleanResponse(
                dispatcher.invoke(
                        TaskRpc.TASK_GROUP_EXECUTING,
                        TaskRpc.encodeTaskGroupExecutingRequest(location)));
    }
}
