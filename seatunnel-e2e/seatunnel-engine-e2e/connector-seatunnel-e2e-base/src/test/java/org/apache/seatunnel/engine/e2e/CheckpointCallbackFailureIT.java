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

package org.apache.seatunnel.engine.e2e;

import org.apache.seatunnel.common.utils.SeaTunnelException;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.server.ThreadShareMode;
import org.apache.seatunnel.engine.common.exception.SeaTunnelEngineException;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointType;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.TaskExecutionService;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointBarrier;
import org.apache.seatunnel.engine.server.checkpoint.operation.CheckpointEndOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.CheckpointFinishedOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.NotifyTaskRestoreOperation;
import org.apache.seatunnel.engine.server.exception.TaskGroupContextNotFoundException;
import org.apache.seatunnel.engine.server.execution.ProgressState;
import org.apache.seatunnel.engine.server.execution.Task;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskGroupType;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.task.TaskGroupImmutableInformation;
import org.apache.seatunnel.engine.server.task.operation.TaskOperation;
import org.apache.seatunnel.engine.server.task.operation.sink.SinkPrepareCommitOperation;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import com.hazelcast.spi.impl.NodeEngine;

import javax.tools.ToolProvider;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A remote checkpoint failure must complete the master's RPC without the connector on its
 * classpath.
 */
class CheckpointCallbackFailureIT {
    @Test
    void masterReceivesWorkerOnlyFailures(@TempDir Path plugin) throws Exception {
        // Compile outside the test classpath. Only the deployed task gets this directory.
        Path source = plugin.resolve("WorkerFailure.java");
        Files.writeString(
                source,
                "package plugin; public class WorkerFailure extends Exception {"
                        + " public WorkerFailure(String message) { super(message); } }");
        assertEquals(
                0,
                ToolProvider.getSystemJavaCompiler()
                        .run(
                                null,
                                null,
                                null,
                                "-proc:none",
                                "-d",
                                plugin.toString(),
                                source.toString()));
        assertThrows(ClassNotFoundException.class, () -> Class.forName("plugin.WorkerFailure"));

        String cluster =
                TestUtils.getClusterName("CheckpointCallbackFailureIT_" + System.nanoTime());
        HazelcastInstanceImpl master =
                SeaTunnelServerStarter.createMasterHazelcastInstance(config(cluster));
        HazelcastInstanceImpl worker = null;
        try {
            worker = SeaTunnelServerStarter.createWorkerHazelcastInstance(config(cluster));
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> master.getCluster().getMembers().size() == 2);
            NodeEngine coordinator = master.node.getNodeEngine();
            NodeEngine node = worker.node.getNodeEngine();
            SeaTunnelServer server = node.getService(SeaTunnelServer.SERVICE_NAME);
            TaskExecutionService tasks = server.getTaskExecutionService();
            TaskGroupLocation group = new TaskGroupLocation(1L, 1, 1);
            TaskLocation task = new TaskLocation(group, 1L, 0);
            TaskGroupImmutableInformation deployment =
                    new TaskGroupImmutableInformation(
                            group.getJobId(),
                            1L,
                            TaskGroupType.DEFAULT,
                            group,
                            "checkpoint-callback",
                            List.of(
                                    node.getSerializationService()
                                            .toData(new FailingTask(task.getTaskID()))),
                            List.of(Set.of(plugin.toUri().toURL())),
                            List.of(Set.of()));
            assertTrue(tasks.deployTask(deployment).isSuccess());
            try {
                for (TaskOperation operation :
                        List.of(
                                new CheckpointFinishedOperation(task, 1L, true),
                                new CheckpointFinishedOperation(task, 2L, false),
                                new CheckpointEndOperation(task, 3L, true))) {
                    SeaTunnelEngineException error =
                            assertInstanceOf(
                                    SeaTunnelEngineException.class,
                                    remoteFailure(coordinator, node, operation));
                    assertTrue(error.getMessage().contains("plugin.WorkerFailure: checkpoint "));
                }
            } finally {
                tasks.cancelTaskGroup(group);
            }

            // The worker has finished, but this standalone deployment has no master-side terminal
            // record. A late restore must still fail before cleanup removes the retained context.
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> tasks.isTaskGroupEnded(group));
            Throwable restore =
                    remoteFailure(
                            coordinator, node, new NotifyTaskRestoreOperation(task, List.of()));
            assertInstanceOf(SeaTunnelException.class, restore);
            assertInstanceOf(TaskGroupContextNotFoundException.class, restore.getCause());

            // Once cleaned, the old checkpoint must fail instead of waiting for a new deployment.
            tasks.notifyCleanTaskGroupContext(group);
            CheckpointBarrier barrier =
                    new CheckpointBarrier(
                            4L, System.currentTimeMillis(), CheckpointType.CHECKPOINT_TYPE);
            assertInstanceOf(
                    TaskGroupContextNotFoundException.class,
                    remoteFailure(
                            coordinator,
                            node,
                            new SinkPrepareCommitOperation<>(barrier, task, null)));
            for (TaskOperation operation :
                    List.of(
                            new CheckpointFinishedOperation(task, barrier.getId(), true),
                            new CheckpointEndOperation(task, barrier.getId(), true))) {
                Throwable failure = remoteFailure(coordinator, node, operation);
                assertInstanceOf(SeaTunnelEngineException.class, failure);
                assertTrue(failure.getMessage().contains("task group " + group + " not found"));
            }
        } finally {
            if (worker != null) {
                worker.shutdown();
            }
            master.shutdown();
        }
    }

    private static Throwable remoteFailure(
            NodeEngine caller, NodeEngine worker, TaskOperation operation) {
        // Match the coordinator's wait, with a deadline shorter than the lookup retry budget.
        CompletableFuture<Void> reply =
                CompletableFuture.allOf(
                        NodeEngineUtil.sendOperationToMemberNode(
                                caller, operation, worker.getThisAddress()));
        return assertThrows(ExecutionException.class, () -> reply.get(10, TimeUnit.SECONDS))
                .getCause();
    }

    private static SeaTunnelConfig config(String cluster) {
        SeaTunnelConfig config = ConfigProvider.locateAndGetSeaTunnelConfig();
        config.getHazelcastConfig().setClusterName(cluster);
        config.getEngineConfig().getHttpConfig().setEnabled(false);
        config.getEngineConfig().setTaskExecutionThreadShareMode(ThreadShareMode.OFF);
        return config;
    }

    private static final class FailingTask implements Task {
        private final long id;

        private FailingTask(long id) {
            this.id = id;
        }

        @Override
        public Long getTaskID() {
            return id;
        }

        @Override
        public ProgressState call() throws InterruptedException {
            // Stay active until the test cancels the blocking task after the last reply.
            new CountDownLatch(1).await(1, TimeUnit.MINUTES);
            return ProgressState.DONE;
        }

        @Override
        public void notifyCheckpointComplete(long checkpointId) throws Exception {
            throw failure(checkpointId);
        }

        @Override
        public void notifyCheckpointAborted(long checkpointId) throws Exception {
            throw failure(checkpointId);
        }

        @Override
        public void notifyCheckpointEnd(long checkpointId) throws Exception {
            throw failure(checkpointId);
        }

        private Exception failure(long checkpointId) throws ReflectiveOperationException {
            return Thread.currentThread()
                    .getContextClassLoader()
                    .loadClass("plugin.WorkerFailure")
                    .asSubclass(Exception.class)
                    .getConstructor(String.class)
                    .newInstance("checkpoint " + checkpointId);
        }
    }
}
