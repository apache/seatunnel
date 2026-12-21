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

import org.apache.seatunnel.common.utils.ReflectionUtils;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.common.runtime.ExecutionMode;
import org.apache.seatunnel.engine.core.dag.logical.LogicalDag;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.TestUtils;
import org.apache.seatunnel.engine.server.checkpoint.operation.CheckpointFinishedOperation;
import org.apache.seatunnel.engine.server.dag.physical.PhysicalVertex;
import org.apache.seatunnel.engine.server.dag.physical.SubPlan;
import org.apache.seatunnel.engine.server.master.JobMaster;
import org.apache.seatunnel.engine.server.task.operation.TaskOperation;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.Mockito;

import com.hazelcast.cluster.Address;
import com.hazelcast.config.Config;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import com.hazelcast.internal.serialization.Data;
import com.hazelcast.spi.impl.operationservice.impl.InvocationFuture;

import java.nio.file.Path;
import java.util.Collections;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import static org.awaitility.Awaitility.await;

/**
 * Covers the loss of the worker that hosts a streaming pipeline while the master is sending the
 * completion notification of a periodic checkpoint.
 */
public class CheckpointNotifyDepartedWorkerTest {
    @TempDir private Path checkpoints;

    /**
     * The retry budget of the engine tests: a notification sent to a member that already left is
     * retried for several minutes before the invocation fails.
     */
    private static final int INVOCATION_RETRY_COUNT = 200;

    private static final int INVOCATION_RETRY_PAUSE_MILLIS = 2000;

    /**
     * The master must not wait for the notification retries of the departed worker before it
     * restores the pipeline on the surviving worker and completes a new checkpoint there.
     */
    @Test
    public void testWorkerLossDuringCompletionNotificationDoesNotDelayFailover() throws Exception {
        String clusterName =
                TestUtils.getClusterName("CheckpointNotifyDepartedWorkerTest_" + System.nanoTime());
        int port = TestUtils.getAvailablePort(100);
        HazelcastInstanceImpl master = null;
        HazelcastInstanceImpl departingWorker = null;
        HazelcastInstanceImpl survivingWorker = null;
        CountDownLatch resumeNotification = new CountDownLatch(1);
        CheckpointManager pausingManager = null;
        SeaTunnelServer server = null;
        JobMaster jobMaster = null;
        JobStatus finalStatus = null;
        try {
            master =
                    SeaTunnelServerStarter.createMasterHazelcastInstance(
                            buildConfig(clusterName, port));
            departingWorker =
                    SeaTunnelServerStarter.createWorkerHazelcastInstance(
                            buildConfig(clusterName, port));
            HazelcastInstanceImpl masterInstance = master;
            awaitClusterSize(masterInstance, 2);

            server = master.node.nodeEngine.getService(SeaTunnelServer.SERVICE_NAME);
            long jobId = master.getFlakeIdGenerator("notify-departed-worker").newId();
            submitStreamingJob(master, server, jobId);
            jobMaster = server.getCoordinatorService().getJobMaster(jobId);
            awaitJobRunning(server, jobId);

            // The second worker joins after the deployment, so every task group runs on the first.
            survivingWorker =
                    SeaTunnelServerStarter.createWorkerHazelcastInstance(
                            buildConfig(clusterName, port));
            awaitClusterSize(masterInstance, 3);

            SubPlan pipeline = jobMaster.getPhysicalPlan().getPipelineList().get(0);
            Address departingAddress = departingWorker.getCluster().getLocalMember().getAddress();
            Address survivingAddress = survivingWorker.getCluster().getLocalMember().getAddress();
            assertDeployedOn(pipeline, departingAddress);

            CheckpointCoordinator coordinator =
                    jobMaster
                            .getCheckpointManager()
                            .getCheckpointCoordinator(pipeline.getPipelineId());
            CountDownLatch notificationStarted = new CountDownLatch(1);
            AtomicLong acknowledged = new AtomicLong(-1);
            pausingManager =
                    pauseNextCompletionNotification(
                            jobMaster.getCheckpointManager(),
                            coordinator,
                            notificationStarted,
                            resumeNotification,
                            acknowledged);
            Assertions.assertTrue(
                    notificationStarted.await(60, TimeUnit.SECONDS),
                    "no periodic checkpoint reached its completion notification");
            long notifiedCheckpointId = latestCompletedCheckpointId(coordinator);

            departingWorker.getLifecycleService().terminate();
            awaitClusterSize(masterInstance, 2);
            // From here on the notification is sent to a member that already left the cluster.
            resumeNotification.countDown();

            await().atMost(60, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertTrue(
                                            pipeline.getPipelineRestoreNum() >= 1,
                                            "the pipeline is still "
                                                    + pipeline.getPipelineState()
                                                    + " and was not restored"));
            awaitJobRunning(server, jobId);
            await().atMost(60, TimeUnit.SECONDS)
                    .untilAsserted(() -> assertDeployedOn(pipeline, survivingAddress));
            await().atMost(60, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertTrue(
                                            acknowledged.get() > notifiedCheckpointId,
                                            "no worker acknowledged a newer checkpoint after restore"));
            Assertions.assertEquals(
                    JobStatus.RUNNING, server.getCoordinatorService().getJobStatus(jobId));
        } finally {
            resumeNotification.countDown();
            try {
                if (jobMaster != null) {
                    // Let the job shut down its checkpoint scheduler while the cluster is still up.
                    server.getCoordinatorService()
                            .cancelJob(jobMaster.getJobId())
                            .get(60, TimeUnit.SECONDS);
                    finalStatus =
                            jobMaster
                                    .getJobMasterCompleteFuture()
                                    .get(60, TimeUnit.SECONDS)
                                    .getStatus();
                }
            } finally {
                for (HazelcastInstanceImpl instance :
                        new HazelcastInstanceImpl[] {survivingWorker, departingWorker, master}) {
                    if (instance != null) {
                        instance.getLifecycleService().terminate();
                    }
                }
                if (pausingManager != null) {
                    // Inline mocks keep their target reachable until they are cleared.
                    Mockito.framework().clearInlineMock(pausingManager);
                }
            }
        }
        Assertions.assertEquals(JobStatus.CANCELED, finalStatus);
    }

    /**
     * Parks the coordinator thread right before it sends the next checkpoint completion
     * notification, which is the point where it already holds the coordinator monitor.
     */
    private static CheckpointManager pauseNextCompletionNotification(
            CheckpointManager checkpointManager,
            CheckpointCoordinator coordinator,
            CountDownLatch notificationStarted,
            CountDownLatch resumeNotification,
            AtomicLong acknowledged) {
        AtomicBoolean pauseOnce = new AtomicBoolean(true);
        CheckpointManager pausingManager = Mockito.spy(checkpointManager);
        Mockito.doAnswer(
                        invocation -> {
                            if (invocation.getArgument(0) instanceof CheckpointFinishedOperation
                                    && pauseOnce.compareAndSet(true, false)) {
                                notificationStarted.countDown();
                                resumeNotification.await(5, TimeUnit.MINUTES);
                            }
                            InvocationFuture<?> reply =
                                    (InvocationFuture<?>) invocation.callRealMethod();
                            TaskOperation operation = invocation.getArgument(0);
                            if (operation instanceof CheckpointFinishedOperation) {
                                long checkpointId =
                                        ((CheckpointFinishedOperation) operation).getCheckpointId();
                                reply.thenRun(
                                        () ->
                                                acknowledged.accumulateAndGet(
                                                        checkpointId, Math::max));
                            }
                            return reply;
                        })
                .when(pausingManager)
                .sendOperationToMemberNode(Mockito.any(TaskOperation.class));
        ReflectionUtils.setField(
                coordinator, CheckpointCoordinator.class, "checkpointManager", pausingManager);
        return pausingManager;
    }

    private static long latestCompletedCheckpointId(CheckpointCoordinator coordinator) {
        return ReflectionUtils.getField(coordinator, "latestCompletedCheckpoint")
                .map(CompletedCheckpoint.class::cast)
                .map(CompletedCheckpoint::getCheckpointId)
                .orElse(-1L);
    }

    private static void assertDeployedOn(SubPlan pipeline, Address address) {
        for (PhysicalVertex vertex : pipeline.getCoordinatorVertexList()) {
            Assertions.assertEquals(address, vertex.getCurrentExecutionAddress());
        }
        for (PhysicalVertex vertex : pipeline.getPhysicalVertexList()) {
            Assertions.assertEquals(address, vertex.getCurrentExecutionAddress());
        }
    }

    private static void awaitClusterSize(HazelcastInstanceImpl instance, int size) {
        await().atMost(60, TimeUnit.SECONDS)
                .until(() -> instance.getCluster().getMembers().size() == size);
    }

    private static void awaitJobRunning(SeaTunnelServer server, long jobId) {
        await().atMost(120, TimeUnit.SECONDS)
                .until(
                        () ->
                                JobStatus.RUNNING.equals(
                                        server.getCoordinatorService().getJobStatus(jobId)));
    }

    private static void submitStreamingJob(
            HazelcastInstanceImpl master, SeaTunnelServer server, long jobId) {
        LogicalDag logicalDag =
                TestUtils.createTestLogicalPlan(
                        "stream_fake_to_console_with_checkpoint.conf",
                        String.valueOf(jobId),
                        jobId);
        JobImmutableInformation jobImmutableInformation =
                new JobImmutableInformation(
                        jobId,
                        "Test",
                        false,
                        master.node.nodeEngine.getSerializationService(),
                        logicalDag,
                        Collections.emptyList(),
                        Collections.emptyList());
        Data data =
                master.node.nodeEngine.getSerializationService().toData(jobImmutableInformation);
        server.getCoordinatorService().submitJob(jobId, data, false).join();
    }

    private SeaTunnelConfig buildConfig(String clusterName, int port) {
        Config hazelcastConfig =
                Config.loadFromString(
                        "hazelcast:\n"
                                + "  cluster-name: seatunnel\n"
                                + "  network:\n"
                                + "    join:\n"
                                + "      tcp-ip:\n"
                                + "        enabled: true\n"
                                + "        member-list:\n"
                                + "          - 127.0.0.1\n"
                                + "    port:\n"
                                + "      auto-increment: true\n"
                                + "      port-count: 100\n"
                                + "      port: "
                                + port
                                + "\n"
                                + "  properties:\n"
                                + "    hazelcast.invocation.max.retry.count: "
                                + INVOCATION_RETRY_COUNT
                                + "\n"
                                + "    hazelcast.invocation.retry.pause.millis: "
                                + INVOCATION_RETRY_PAUSE_MILLIS
                                + "\n"
                                + "    hazelcast.tcp.join.port.try.count: 100\n"
                                + "    hazelcast.logging.type: log4j2\n"
                                + "    hazelcast.operation.generic.thread.count: 50\n");
        hazelcastConfig.setClusterName(clusterName);
        SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        seaTunnelConfig.setHazelcastConfig(hazelcastConfig);
        // This in-process cluster needs a shared writable directory, including on Windows.
        seaTunnelConfig
                .getEngineConfig()
                .getCheckpointConfig()
                .getStorage()
                .setStorage("localfile");
        seaTunnelConfig
                .getEngineConfig()
                .getCheckpointConfig()
                .getStorage()
                .setStoragePluginConfig(
                        Collections.singletonMap("namespace", checkpoints.toString()));
        seaTunnelConfig.getEngineConfig().setStateCleanupDelayMillis(0L);
        seaTunnelConfig.getEngineConfig().setMode(ExecutionMode.LOCAL);
        return seaTunnelConfig;
    }
}
