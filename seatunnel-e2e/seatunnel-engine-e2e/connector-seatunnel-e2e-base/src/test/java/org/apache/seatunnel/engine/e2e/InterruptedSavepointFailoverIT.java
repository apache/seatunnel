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

import org.apache.seatunnel.common.config.Common;
import org.apache.seatunnel.common.config.DeployMode;
import org.apache.seatunnel.engine.client.SeaTunnelClient;
import org.apache.seatunnel.engine.client.job.ClientJobProxy;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.common.utils.PassiveCompletableFuture;
import org.apache.seatunnel.engine.core.job.JobPipelineCheckpointData;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.server.CoordinatorService;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.checkpoint.StateStoreCheckpointIDCounter;
import org.apache.seatunnel.engine.server.common.statestore.counter.CounterStateStore;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import lombok.extern.slf4j.Slf4j;

import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Guards the engine contract for a savepoint that is in flight when the active master is lost.
 *
 * <p>A stop-with-savepoint moves the job into {@link JobStatus#DOING_SAVEPOINT}, then fans the
 * request out to every pipeline's {@code CheckpointCoordinator} and waits for the final
 * checkpoints. That state is persisted in {@code runningJobStateIMap}, so a master switch while the
 * savepoint barriers are still travelling through the DAG is a genuinely reachable boundary: the
 * surviving master finds a non-terminal job whose persisted status is {@code DOING_SAVEPOINT} and
 * has no savepoint-in-progress bookkeeping of its own, because the coordinators that held it died
 * with the previous master.
 *
 * <p>The contract this test pins down is that such an interruption must not leak into the recovered
 * job: (1) the surviving master must take the job over and drive it back to {@code RUNNING} instead
 * of leaving it in {@code DOING_SAVEPOINT} or {@code PENDING}; (2) the interrupted savepoint must
 * never be published as stored savepoint data, so a later restore cannot pick up a torn recovery
 * point; (3) periodic checkpointing must resume on the new master with a checkpoint id newer than
 * the last completed one; and (4) the job must stay operable, i.e. it can still be cancelled to a
 * terminal state afterwards.
 *
 * <p>Existing coverage misses this boundary. {@code SavepointRestoreIT}, {@code
 * SavepointClusterRestartRestoreIT}, {@code MultiPipelineSavepointRestoreIT} and {@code
 * SavepointBusySourceBarrierIT} only ever observe a savepoint that runs to completion on a healthy
 * master. {@code SavepointPreconditionRecoveryIT} covers a savepoint rejected before it starts, and
 * {@code CheckpointCoordinatorFailoverIT} covers master switches around checkpoints and the close
 * handshake, but never while the job is {@code DOING_SAVEPOINT}. The unit-level {@code
 * SavePointBusySourceTest} stays inside one in-process server and never switches masters.
 *
 * <p>The savepoint is triggered through the active master's {@link CoordinatorService#savePoint},
 * which is the exact server-side path the client's savepoint operation invokes. The client request
 * itself is deliberately not used here: when its target member disappears Hazelcast may complete
 * the invocation exceptionally at an arbitrary point, which would make the test race the client's
 * transport instead of the engine's failover handling. Everything else (job submission, checkpoint
 * observation, savepoint data, cancellation) goes through the real {@link SeaTunnelClient}.
 */
@Slf4j
public class InterruptedSavepointFailoverIT {

    private static final String CONF_FILE = "stream_fake_to_slow_inmemory_savepoint_failover.conf";

    /** The job has exactly one FakeSource -> InMemory pipeline, so its id is always 1. */
    private static final int PIPELINE_ID = 1;

    /** Generous bound for job state transitions and checkpoint progress on slow CI runners. */
    private static final long STATE_TIMEOUT_SECONDS = 180;

    @Test
    public void testSavepointInterruptedByMasterFailoverIsNotPublished() throws Exception {
        String testCaseName = "testSavepointInterruptedByMasterFailoverIsNotPublished";
        String testClusterName = "InterruptedSavepointFailoverIT_" + testCaseName;

        HazelcastInstanceImpl masterNode1 = null;
        HazelcastInstanceImpl masterNode2 = null;
        HazelcastInstanceImpl workerNode = null;
        SeaTunnelClient engineClient = null;

        SeaTunnelConfig masterNode1Config = getSeaTunnelConfig(testClusterName);
        SeaTunnelConfig masterNode2Config = getSeaTunnelConfig(testClusterName);
        SeaTunnelConfig workerNodeConfig = getSeaTunnelConfig(testClusterName);

        try {
            masterNode1 = SeaTunnelServerStarter.createMasterHazelcastInstance(masterNode1Config);
            masterNode2 = SeaTunnelServerStarter.createMasterHazelcastInstance(masterNode2Config);
            workerNode = SeaTunnelServerStarter.createWorkerHazelcastInstance(workerNodeConfig);

            HazelcastInstanceImpl finalMaster1 = masterNode1;
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            3, finalMaster1.getCluster().getMembers().size()));

            Common.setDeployMode(DeployMode.CLUSTER);
            JobConfig jobConfig = new JobConfig();
            jobConfig.setName(testCaseName);

            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(TestUtils.getClusterName(testClusterName));
            engineClient = new SeaTunnelClient(clientConfig);
            final SeaTunnelClient client = engineClient;
            ClientJobProxy jobProxy =
                    client.createExecutionContext(
                                    TestUtils.getResource(CONF_FILE), jobConfig, masterNode1Config)
                            .execute();
            long jobId = jobProxy.getJobId();

            // 1. The job runs and has completed at least one periodic checkpoint, so the
            //    savepoint below is taken on top of a known recovery point.
            Awaitility.await()
                    .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(200, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(JobStatus.RUNNING, jobProxy.getJobStatus());
                                Assertions.assertNotNull(
                                        latestCheckpoint(client, jobId),
                                        "a periodic checkpoint should complete before the"
                                                + " savepoint is requested");
                            });
            long lastCompletedCheckpointId = latestCheckpoint(client, jobId).getCheckpointId();

            // 2. Request the savepoint through the active master's coordinator service, which is
            //    the server-side entry point of the client's savepoint operation.
            CoordinatorService coordinatorService = getCoordinatorService(masterNode1);
            PassiveCompletableFuture<Void> savepointFuture = coordinatorService.savePoint(jobId);

            // 3. Wait until the savepoint is genuinely in flight: the job is DOING_SAVEPOINT, the
            //    per-pipeline checkpoint id counter has moved past the last completed checkpoint
            //    (the savepoint checkpoint was allocated), and the request cannot have finished.
            Awaitility.await()
                    .atMost(60, TimeUnit.SECONDS)
                    .pollInterval(100, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(
                                        JobStatus.DOING_SAVEPOINT, jobProxy.getJobStatus());
                                Assertions.assertTrue(
                                        checkpointCounter(finalMaster1, jobId)
                                                > lastCompletedCheckpointId,
                                        "the savepoint must allocate a checkpoint id newer than"
                                                + " the last completed checkpoint");
                                Assertions.assertFalse(
                                        savepointFuture.isDone(),
                                        "the savepoint request must not have completed yet");
                            });
            long checkpointCounterAfterSavepointTrigger = checkpointCounter(masterNode1, jobId);
            Assertions.assertTrue(
                    savepointData(client, jobId).isEmpty(),
                    "an in-flight savepoint must not be readable as a stored savepoint yet");

            log.info(
                    "Killing the active master while the savepoint request is still pending:"
                            + " jobId={}, lastCompletedCheckpointId={}, checkpointCounter={},"
                            + " savepointRequestDone={}",
                    jobId,
                    lastCompletedCheckpointId,
                    checkpointCounterAfterSavepointTrigger,
                    savepointFuture.isDone());
            masterNode1.shutdown();
            masterNode1 = null;

            // 4. The surviving master takes the cluster over; the dedicated worker keeps running.
            HazelcastInstanceImpl finalMaster2 = masterNode2;
            Awaitility.await()
                    .atMost(60, TimeUnit.SECONDS)
                    .pollInterval(500, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            2, finalMaster2.getCluster().getMembers().size()));

            // 5. The recovered job must leave DOING_SAVEPOINT and run again instead of getting
            //    stuck in the interrupted savepoint state.
            Awaitility.await()
                    .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(500, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            JobStatus.RUNNING, jobProxy.getJobStatus()));

            // 6. The interrupted savepoint must not be published.
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .pollInterval(500, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                List<JobPipelineCheckpointData> storedSavepoints =
                                        savepointData(client, jobId);
                                Assertions.assertNotNull(
                                        storedSavepoints,
                                        "savepoint data should be readable after the failover");
                                Assertions.assertTrue(
                                        storedSavepoints.isEmpty(),
                                        "the interrupted savepoint must not be stored");
                            });

            // 7. Checkpointing must resume on the new master.
            Awaitility.await()
                    .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(500, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                JobPipelineCheckpointData latest = latestCheckpoint(client, jobId);
                                Assertions.assertNotNull(
                                        latest,
                                        "a checkpoint should complete after the master switch");
                                Assertions.assertTrue(
                                        latest.getCheckpointId() > lastCompletedCheckpointId,
                                        "checkpoint ids must continue past the last completed"
                                                + " checkpoint");
                            });

            // 8. The recovered job must stay operable: it can still be cancelled to a terminal
            //    state, and the interrupted savepoint still must not surface afterwards.
            client.getJobClient().cancelJob(jobId);
            Awaitility.await()
                    .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(500, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            JobStatus.CANCELED, jobProxy.waitForJobComplete()));
            Assertions.assertTrue(
                    savepointData(client, jobId).isEmpty(),
                    "cancelling the recovered job must not expose the interrupted savepoint");
        } finally {
            if (engineClient != null) {
                engineClient.close();
            }
            if (masterNode1 != null) {
                masterNode1.shutdown();
            }
            if (masterNode2 != null) {
                masterNode2.shutdown();
            }
            if (workerNode != null) {
                workerNode.shutdown();
            }
        }
    }

    private static SeaTunnelConfig getSeaTunnelConfig(String testClusterName) {
        SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        seaTunnelConfig
                .getHazelcastConfig()
                .setClusterName(TestUtils.getClusterName(testClusterName));
        seaTunnelConfig.getEngineConfig().getHttpConfig().setEnabled(false);
        return seaTunnelConfig;
    }

    private static CoordinatorService getCoordinatorService(HazelcastInstanceImpl masterNode) {
        SeaTunnelServer server =
                masterNode.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
        return server.getCoordinatorService();
    }

    /**
     * Returns the latest restore-eligible checkpoint of the job's single pipeline, or {@code null}
     * while it is unavailable (for example while the cluster is electing a new master). Returning
     * {@code null} instead of throwing keeps this helper usable inside an Awaitility block:
     * Awaitility only retries on {@link AssertionError}, so a transport exception would otherwise
     * abort the poll on its first invocation.
     */
    private static JobPipelineCheckpointData latestCheckpoint(SeaTunnelClient client, long jobId) {
        try {
            List<JobPipelineCheckpointData> checkpoints =
                    client.getJobClient().getCheckpointData(jobId, RestoreMode.CHECKPOINT);
            return checkpoints == null || checkpoints.isEmpty() ? null : checkpoints.get(0);
        } catch (Exception e) {
            log.debug("Checkpoint data is not available yet: {}", e.getMessage());
            return null;
        }
    }

    private static List<JobPipelineCheckpointData> savepointData(
            SeaTunnelClient client, long jobId) {
        try {
            return client.getJobClient().getCheckpointData(jobId, RestoreMode.SAVEPOINT);
        } catch (Exception e) {
            log.debug("Savepoint data is not available yet: {}", e.getMessage());
            return null;
        }
    }

    /**
     * Reads the per-pipeline checkpoint id counter. The savepoint allocates its id from this
     * counter at trigger time, so a value newer than the last completed checkpoint proves the
     * interrupted savepoint really reached the coordinator instead of merely flipping the job
     * status.
     */
    private static long checkpointCounter(HazelcastInstanceImpl masterNode, long jobId) {
        SeaTunnelServer server =
                masterNode.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
        CounterStateStore<String> checkpointCounterStore =
                server.getEngineContext().getStateStores().checkpointCounterStore();
        Long counter =
                checkpointCounterStore.get(
                        StateStoreCheckpointIDCounter.convertLongIntToBase64(jobId, PIPELINE_ID));
        return counter == null ? 0L : counter;
    }
}
