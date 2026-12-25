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

package org.apache.seatunnel.engine.server.checkpoint;

import org.apache.seatunnel.api.serialization.Serializer;
import org.apache.seatunnel.api.sink.SeaTunnelSink;
import org.apache.seatunnel.api.sink.SinkAggregatedCommitter;
import org.apache.seatunnel.engine.checkpoint.storage.PipelineState;
import org.apache.seatunnel.engine.checkpoint.storage.exception.CheckpointStorageException;
import org.apache.seatunnel.engine.checkpoint.storage.hdfs.HdfsStorage;
import org.apache.seatunnel.engine.common.config.server.CheckpointConfig;
import org.apache.seatunnel.engine.common.config.server.CheckpointStorageConfig;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointIDCounter;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointType;
import org.apache.seatunnel.engine.core.dag.actions.SinkAction;
import org.apache.seatunnel.engine.server.CoordinatorService;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.TaskExecutionService;
import org.apache.seatunnel.engine.server.checkpoint.operation.CheckpointBarrierTriggerOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.CheckpointFinishedOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.TaskAcknowledgeOperation;
import org.apache.seatunnel.engine.server.execution.Task;
import org.apache.seatunnel.engine.server.execution.TaskExecutionContext;
import org.apache.seatunnel.engine.server.execution.TaskGroupContext;
import org.apache.seatunnel.engine.server.execution.TaskGroupDefaultImpl;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.master.JobMaster;
import org.apache.seatunnel.engine.server.task.SinkAggregatedCommitterTask;
import org.apache.seatunnel.engine.server.task.operation.TaskOperation;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.FilterFileSystem;
import org.apache.hadoop.fs.LocalFileSystem;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;
import org.mockito.Mockito;

import com.hazelcast.map.IMap;
import com.hazelcast.spi.impl.operationservice.Operation;
import com.hazelcast.spi.impl.operationservice.impl.InvocationFuture;

import java.io.IOException;
import java.lang.reflect.Field;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.concurrent.AbstractExecutorService;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;

/** A component test: operations are dispatched in process, without starting a cluster. */
@Execution(ExecutionMode.SAME_THREAD)
@DisabledOnOs(OS.WINDOWS) // The HDFS local-file provider requires Hadoop's Windows utilities.
class CheckpointStorageRetryTest {

    @Test
    void checkpointStorageWorksWithPercentAndSpace(@TempDir Path temp) throws Exception {
        Path root = Files.createDirectory(temp.resolve("checkpoint % space"));
        reportedListingFailureDoesNotFailCompletionAndNextCompletionDeletesSameFile(root);
        try (Stream<Path> children = Files.list(temp)) {
            Assertions.assertEquals(1L, children.count());
        }
    }

    @Test
    @SuppressWarnings({"unchecked", "rawtypes"})
    void reportedListingFailureDoesNotFailCompletionAndNextCompletionDeletesSameFile(
            @TempDir Path root) throws Exception {
        Configuration configuration = new Configuration(false);
        // Construct directly rather than registering a unique entry in Hadoop's global cache.
        // The try also covers a failure while initializing the partially constructed filesystem.
        try (LocalFileSystem ownedFs = new LocalFileSystem()) {
            ownedFs.setConf(configuration);
            ownedFs.initialize(URI.create("file:///"), configuration);
            List<String> events = new ArrayList<>();
            FaultingFileSystem fs =
                    new FaultingFileSystem(
                            ownedFs, new org.apache.hadoop.fs.Path(root.resolve("1").toString()));
            RecordingStorage storage = new RecordingStorage(root, fs, events);
            CheckpointStorageConfig storageConfig = new CheckpointStorageConfig();
            storageConfig.setMaxRetainedCheckpoints(1);
            CheckpointConfig config = new CheckpointConfig();
            config.setStorage(storageConfig);
            config.setCheckpointInterval(10);
            config.setCheckpointMinPause(-1);
            // The test drives triggers explicitly; do not create timeout tasks.
            config.setCheckpointEnable(false);

            TaskGroupLocation groupLocation = new TaskGroupLocation(1L, 1, 1L);
            TaskLocation location = new TaskLocation(groupLocation, 1L, 0);
            SinkAction sink = Mockito.mock(SinkAction.class);
            SeaTunnelSink sinkSpi = Mockito.mock(SeaTunnelSink.class);
            Mockito.when(sink.getParallelism()).thenReturn(1);
            Mockito.when(sink.getName()).thenReturn("retry-test-sink");
            Mockito.when(sink.getSink()).thenReturn(sinkSpi);
            Serializer<String> serializer =
                    new Serializer<String>() {
                        @Override
                        public byte[] serialize(String value) {
                            return value.getBytes(StandardCharsets.UTF_8);
                        }

                        @Override
                        public String deserialize(byte[] value) {
                            return new String(value, StandardCharsets.UTF_8);
                        }
                    };
            Mockito.when(sinkSpi.getCommitInfoSerializer()).thenReturn(Optional.of(serializer));
            Mockito.when(sinkSpi.getAggregatedCommitInfoSerializer())
                    .thenReturn(Optional.of(serializer));
            SinkAggregatedCommitterTask<String, String> task =
                    new SinkAggregatedCommitterTask<>(
                            1L, location, sink, new CommitRecorder(events));
            TaskExecutionContext taskContext = Mockito.mock(TaskExecutionContext.class);
            TaskExecutionService worker = Mockito.mock(TaskExecutionService.class);
            Mockito.when(taskContext.getTaskExecutionService()).thenReturn(worker);
            task.setTaskExecutionContext(taskContext);
            Queue<Runnable> dispatch = new ArrayDeque<>();
            Mockito.doAnswer(
                            invocation -> {
                                dispatch.add(invocation.getArgument(1));
                                return null;
                            })
                    .when(worker)
                    .asyncExecuteFunction(Mockito.eq(groupLocation), Mockito.any(Runnable.class));
            TaskGroupDefaultImpl group =
                    new TaskGroupDefaultImpl(
                            groupLocation, "retry-test", Collections.<Task>singleton(task));
            ConcurrentHashMap<Long, ClassLoader> loaders = new ConcurrentHashMap<>();
            loaders.put(location.getTaskID(), Thread.currentThread().getContextClassLoader());
            TaskGroupContext groupContext =
                    new TaskGroupContext(1L, group, loaders, new ConcurrentHashMap<>());
            SeaTunnelServer server = Mockito.mock(SeaTunnelServer.class);
            Mockito.when(server.getTaskExecutionService()).thenReturn(worker);
            Mockito.when(worker.getExecutionContext(groupLocation)).thenReturn(groupContext);
            InvocationFuture<?> completedInvocation = completedInvocation();
            CheckpointManager manager = Mockito.mock(CheckpointManager.class);
            Mockito.doAnswer(
                            invocation -> {
                                TaskOperation operation = invocation.getArgument(0);
                                Assertions.assertTrue(
                                        operation instanceof CheckpointBarrierTriggerOperation
                                                || operation
                                                        instanceof CheckpointFinishedOperation);
                                operation.setService(server);
                                operation.run();
                                return completedInvocation;
                            })
                    .when(manager)
                    .sendOperationToMemberNode(Mockito.any(TaskOperation.class));
            CheckpointPlan plan =
                    CheckpointPlan.builder()
                            .pipelineId(1)
                            .pipelineSubtasks(Collections.singleton(location))
                            .startingSubtasks(Collections.singleton(location))
                            .pipelineActions(Collections.singletonMap(ActionStateKey.of(sink), 1))
                            .build();
            CheckpointIDCounter counter = Mockito.mock(CheckpointIDCounter.class);
            AtomicLong nextId = new AtomicLong(1);
            Mockito.when(counter.getAndIncrement())
                    .thenAnswer(invocation -> nextId.getAndIncrement());
            IMap<Object, Object> stateMap = Mockito.mock(IMap.class);
            InlineExecutor executor = new InlineExecutor();
            TestCoordinator coordinator = null;
            boolean taskInitialized = false;
            try {
                task.init();
                taskInitialized = true;
                coordinator =
                        new TestCoordinator(
                                manager, storage, config, plan, counter, executor, stateMap);
                TestCoordinator current = coordinator;
                CoordinatorService coordinatorService = Mockito.mock(CoordinatorService.class);
                JobMaster job = Mockito.mock(JobMaster.class);
                Mockito.when(server.getCoordinatorService()).thenReturn(coordinatorService);
                Mockito.when(coordinatorService.getJobMaster(1L)).thenReturn(job);
                Mockito.when(job.getCheckpointManager()).thenReturn(manager);
                Mockito.when(manager.getCheckpointCoordinator(location.getPipelineId()))
                        .thenReturn(current);
                Mockito.doCallRealMethod()
                        .when(manager)
                        .acknowledgeTask(Mockito.any(TaskAcknowledgeOperation.class));
                Mockito.doAnswer(
                                invocation -> {
                                    Operation operation = invocation.getArgument(0);
                                    Assertions.assertTrue(
                                            operation instanceof TaskAcknowledgeOperation);
                                    TaskAcknowledgeOperation ack =
                                            (TaskAcknowledgeOperation) operation;
                                    long id = ack.getBarrier().getId();
                                    Assertions.assertEquals(1, ack.getStates().size());
                                    Assertions.assertEquals(
                                            "token-" + id,
                                            new String(
                                                    ack.getStates().get(0).getState().get(0),
                                                    StandardCharsets.UTF_8));
                                    events.add("ack:" + id);
                                    ack.setService(server);
                                    ack.run();
                                    return completedInvocation;
                                })
                        .when(taskContext)
                        .sendToMaster(Mockito.any(Operation.class));
                ((AtomicBoolean) field(current, "isAllTaskReady")).set(true);
                AtomicLong latestTriggerTimestamp =
                        (AtomicLong) field(current, "latestTriggerTimestamp");
                AtomicInteger pendingCount = (AtomicInteger) field(current, "pendingCounter");
                Map<Long, PendingCheckpoint> pending =
                        (Map<Long, PendingCheckpoint>) field(current, "pendingCheckpoints");

                Path firstFile = null;
                byte[] firstBytes = null;
                for (long id = 1; id <= 3; id++) {
                    // Fake writer input, but the real task generates the ACK and receives the
                    // real CheckpointFinishedOperation through the in-process transport above.
                    task.receivedWriterCommitInfo(id, "token-" + id);
                    latestTriggerTimestamp.set(0);
                    current.tryTriggerPendingCheckpoint(CheckpointType.CHECKPOINT_TYPE);
                    Assertions.assertEquals(1, pendingCount.get());
                    PendingCheckpoint checkpoint = pending.get(id);
                    Assertions.assertNotNull(checkpoint);
                    Assertions.assertEquals(1, dispatch.size());
                    dispatch.remove().run();
                    Assertions.assertEquals(
                            id,
                            checkpoint
                                    .getCompletableFuture()
                                    .get(2, TimeUnit.SECONDS)
                                    .getCheckpointId());
                    Assertions.assertFalse(current.waitCheckpointCoordinatorComplete().isDone());
                    Assertions.assertEquals(0, pendingCount.get());
                    Assertions.assertFalse(pending.containsKey(id));
                    Assertions.assertTrue(events.contains("ack:" + id));
                    Assertions.assertTrue(events.contains("commit:token-" + id));
                    Path file = storage.files.get(id);
                    Assertions.assertNotNull(file);
                    if (id == 1) {
                        firstFile = file;
                        Assertions.assertTrue(Files.isRegularFile(firstFile));
                        firstBytes = Files.readAllBytes(firstFile);
                    } else if (id == 2) {
                        Assertions.assertNotNull(storage.reportedFailure);
                        Assertions.assertTrue(
                                storage.reportedFailure.getCause() instanceof IOException);
                        Assertions.assertEquals(
                                Collections.singletonList(Collections.singletonList("1")),
                                storage.batches);
                        Assertions.assertTrue(Files.isRegularFile(firstFile));
                        Assertions.assertArrayEquals(firstBytes, Files.readAllBytes(firstFile));
                        Assertions.assertTrue(Files.isRegularFile(file));
                        Assertions.assertTrue(
                                events.indexOf("commit:token-2")
                                        < events.indexOf("reported-list-failure"));
                    } else {
                        Assertions.assertFalse(
                                Files.exists(firstFile),
                                "the exact file retained after failure must be deleted on retry");
                        Assertions.assertFalse(Files.exists(storage.files.get(2L)));
                        Assertions.assertTrue(Files.isRegularFile(file));
                        Assertions.assertEquals(
                                Arrays.asList(
                                        Collections.singletonList("1"), Arrays.asList("1", "2")),
                                storage.batches);
                    }
                }
            } finally {
                try {
                    if (coordinator != null) {
                        ScheduledExecutorService scheduler =
                                (ScheduledExecutorService) field(coordinator, "scheduler");
                        scheduler.shutdownNow();
                        Assertions.assertTrue(scheduler.awaitTermination(2, TimeUnit.SECONDS));
                    }
                } finally {
                    try {
                        executor.shutdownNow();
                        Assertions.assertTrue(executor.isTerminated());
                    } finally {
                        // init creates no external resources until it finishes, and this recorder
                        // owns no resources. Avoid close() against a partially initialized task.
                        if (taskInitialized) {
                            task.close();
                        }
                    }
                }
            }
        }
    }

    /** The real HdfsStorage performs all persistence and pruning; only listStatus is faulted. */
    private static final class RecordingStorage extends HdfsStorage {
        private final Path root;
        private final FaultingFileSystem testFs;
        private final List<String> events;
        private final Map<Long, Path> files = new HashMap<>();
        private final List<List<String>> batches = new ArrayList<>();
        private CheckpointStorageException reportedFailure;

        RecordingStorage(Path root, FaultingFileSystem fs, List<String> events)
                throws CheckpointStorageException {
            // Hadoop Path(String) encodes the path itself; do not pass an escaped URI.
            super(Collections.singletonMap("namespace", root.toString()));
            this.root = root;
            this.testFs = fs;
            this.events = events;
            this.fs = fs;
        }

        @Override
        public void initStorage(Map<String, String> configuration) {
            // HdfsStorage normally obtains a filesystem through the cache/factory. Inject the
            // test-owned instance instead, without touching shared storage or global configuration.
            setStorageNameSpace(configuration.get("namespace"));
        }

        @Override
        public String storeCheckPoint(PipelineState state) throws CheckpointStorageException {
            String name = super.storeCheckPoint(state);
            files.put(state.getCheckpointId(), root.resolve(state.getJobId()).resolve(name));
            return name;
        }

        @Override
        public void deleteCheckpoint(String job, String pipeline, List<String> ids)
                throws CheckpointStorageException {
            batches.add(new ArrayList<>(ids));
            testFs.inDelete = true;
            try {
                super.deleteCheckpoint(job, pipeline, ids);
            } catch (CheckpointStorageException e) {
                reportedFailure = e;
                events.add("reported-list-failure");
                throw e;
            } finally {
                testFs.inDelete = false;
            }
        }
    }

    private static final class FaultingFileSystem extends FilterFileSystem {
        private final org.apache.hadoop.fs.Path jobDirectory;
        private boolean inDelete;
        private boolean failOnce = true;

        FaultingFileSystem(FileSystem delegate, org.apache.hadoop.fs.Path jobDirectory) {
            super(delegate);
            this.jobDirectory = jobDirectory;
        }

        @Override
        public FileStatus[] listStatus(org.apache.hadoop.fs.Path path) throws IOException {
            if (inDelete && failOnce && jobDirectory.equals(path)) {
                failOnce = false;
                throw new IOException("injected listing failure during retention delete");
            }
            return super.listStatus(path);
        }
    }

    private static final class TestCoordinator extends CheckpointCoordinator {
        TestCoordinator(
                CheckpointManager manager,
                RecordingStorage storage,
                CheckpointConfig config,
                CheckpointPlan plan,
                CheckpointIDCounter counter,
                InlineExecutor executor,
                IMap<Object, Object> stateMap) {
            super(
                    manager, storage, config, 1L, plan, counter, null, executor, stateMap, false,
                    null);
        }

        @Override
        protected void scheduleTriggerPendingCheckpoint(CheckpointType type, long delay) {
            // No timer threads: the test drives each trigger, and timeout creation is disabled.
        }
    }

    private static final class InlineExecutor extends AbstractExecutorService {
        private final Thread owner = Thread.currentThread();
        private boolean shutdown;
        private int active;

        @Override
        public void execute(Runnable runnable) {
            Assertions.assertSame(
                    owner, Thread.currentThread(), "callback escaped the test thread");
            if (shutdown) {
                throw new RejectedExecutionException();
            }
            active++;
            try {
                runnable.run();
            } finally {
                active--;
            }
        }

        @Override
        public void shutdown() {
            shutdown = true;
        }

        @Override
        public List<Runnable> shutdownNow() {
            shutdown();
            return Collections.emptyList();
        }

        @Override
        public boolean isShutdown() {
            return shutdown;
        }

        @Override
        public boolean isTerminated() {
            return shutdown && active == 0;
        }

        @Override
        public boolean awaitTermination(long timeout, TimeUnit unit) {
            return isTerminated();
        }
    }

    private static InvocationFuture<?> completedInvocation() {
        InvocationFuture<?> result =
                Mockito.mock(InvocationFuture.class, Mockito.CALLS_REAL_METHODS);
        result.obtrudeValue(null);
        Assertions.assertTrue(result.isDone());
        return result;
    }

    private static Object field(CheckpointCoordinator coordinator, String name) throws Exception {
        Field field = CheckpointCoordinator.class.getDeclaredField(name);
        field.setAccessible(true);
        return field.get(coordinator);
    }

    private static final class CommitRecorder implements SinkAggregatedCommitter<String, String> {
        private final List<String> events;

        CommitRecorder(List<String> events) {
            this.events = events;
        }

        @Override
        public List<String> commit(List<String> values) {
            values.forEach(value -> events.add("commit:" + value));
            return Collections.emptyList();
        }

        @Override
        public String combine(List<String> values) {
            return String.join(",", values);
        }

        @Override
        public void abort(List<String> values) {}

        @Override
        public void close() {}
    }
}
