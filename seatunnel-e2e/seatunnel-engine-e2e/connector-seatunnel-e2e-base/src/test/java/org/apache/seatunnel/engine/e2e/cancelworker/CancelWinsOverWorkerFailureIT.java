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

package org.apache.seatunnel.engine.e2e.cancelworker;

import org.apache.seatunnel.common.config.Common;
import org.apache.seatunnel.common.config.DeployMode;
import org.apache.seatunnel.engine.client.SeaTunnelClient;
import org.apache.seatunnel.engine.client.job.ClientJobProxy;
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.server.ScheduleStrategy;
import org.apache.seatunnel.engine.common.job.JobResult;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.job.PipelineStatus;
import org.apache.seatunnel.engine.e2e.TestUtils;
import org.apache.seatunnel.engine.server.CoordinatorService;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.dag.physical.TaskGroupVertex;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.dag.physical.SubPlan;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.master.JobMaster;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManager;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.cluster.Address;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import com.hazelcast.map.IMap;
import com.hazelcast.spi.impl.NodeEngineImpl;
import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/**
 * Guards the Zeta cancellation contract against a worker failure that races it.
 *
 * <p><b>The contract.</b> When an operator cancels a job, that cancellation is the terminal intent
 * and must not be overwritten by an unrelated worker failure that happens while the cancellation is
 * still being delivered. The fixture runs on a separated cluster of one master and <b>three workers
 * with one fixed slot each</b>, so the job's three task groups (one FakeSource split-enumerator
 * group plus the two chained source+sink groups of a two-parallelism pipeline) are forced onto
 * three distinct workers. The sink writers park inside {@code write()} and swallow interrupts, so
 * no chained task can acknowledge the cancel:
 *
 * <ol>
 *   <li>a graceful cancel is issued, the job reaches {@code CANCELING}, the pipeline reaches {@code
 *       CANCELING}, and both chained writers are provably still parked — the cancellation window is
 *       open;
 *   <li>the worker owning one of the two chained task groups is shut down, so the master books that
 *       vertex as {@code FAILED} through {@code CoordinatorService#failedTaskOnMemberRemoved} while
 *       the other chained writer is still parked and the cancellation is still in flight;
 *   <li>for a whole stability window the pipeline must stay {@code CANCELING} and the job must stay
 *       {@code CANCELING}; neither may degrade to {@code FAILING}/{@code FAILED};
 *   <li>after the surviving writer is released the job must resolve to {@code CANCELED} — through
 *       the live {@code JobMaster} completion future (with no failure error) and, once the
 *       coordinator has released the JobMaster, through finished-job history;
 *   <li>the cancelled job must release every slot it still owned, so a capacity probe that needs
 *       one fixed slot on each of the two surviving workers can start.
 * </ol>
 *
 * <p><b>Why this is a boundary with real regression risk.</b> The pipeline end state is computed
 * from task counters when the last vertex reports. A worker loss increments the failed counter
 * while the cancellation is still in flight, so a naive end-state computation turns the pipeline
 * {@code FAILED} and the whole job {@code FAILED} even though the user cancelled it. That is
 * apache/seatunnel#12353: the user-triggered cancellation is silently replaced by a failure, the
 * job history records a failure that never happened, and the failed status is restore-eligible,
 * which can keep a cancelled job trying to come back. The fix (apache/seatunnel#12377) records the
 * cancel request before the cancel loop can block and makes the end-state computation give the
 * cancel precedence; the upstream change shipped only unit tests ({@code
 * StateTransitionCleanupTest}, {@code SubPlanTest}), so this E2E pins the observable contract.
 *
 * <p><b>Why the existing coverage does not reach it.</b> {@code ForceCancelUnresponsiveTaskIT} ends
 * an unresponsive job through the force-stop path on a single node and never loses a worker. {@code
 * ClusterFaultToleranceIT}, {@code SplitClusterFaultToleranceIT} and the worker-restart ITs kill
 * workers of jobs that are running normally and then expect a restore; they never cancel first.
 * {@code CancelDuringDeployIT}, {@code CancelMasterFailoverIT} and {@code
 * SplitClusterTerminalZombieJobMasterSwitchIT} race the cancel against master loss, deployment, or
 * a terminal zombie job, not against the failure of a worker that hosts a still-running chained
 * task. No existing E2E asserts that a user cancellation survives a worker failure.
 */
@Slf4j
public class CancelWinsOverWorkerFailureIT {

    private static final String HOLD_JOB_CONF =
            "cancel-worker-failure/stream_fake_to_cancel_worker_hold_sink.conf";

    private static final String CAPACITY_PROBE_CONF =
            "cancel-worker-failure/stream_fake_to_console_capacity_probe.conf";

    /** One chained source+sink task group per source partition. */
    private static final int PARALLELISM = 2;

    /** Fixed capacity of each worker; one slot forces every task group onto its own worker. */
    private static final int SLOT_NUM = 1;

    private static final int WORKER_COUNT = 3;

    /** Two chained task groups plus the FakeSource split-enumerator coordinator group. */
    private static final int EXPECTED_TASK_GROUPS = PARALLELISM + 1;

    private static final long STATE_TIMEOUT_SECONDS = 90;

    private static final long TERMINAL_TIMEOUT_SECONDS = 120;

    /**
     * How long the {@code CANCELING} pipeline must hold after the worker loss before the test
     * accepts that the failure callback was processed and still did not overwrite the cancellation.
     */
    private static final long CANCEL_WINS_STABILITY_SECONDS = 3;

    /**
     * Finished-job history retention for this fixture. The terminal record of the cancelled job is
     * read back after the coordinator released the JobMaster, which the module default of one
     * minute can easily exceed on a slow CI run.
     */
    private static final int HISTORY_EXPIRE_MINUTES = 30;

    @Test
    public void testCancellationSurvivesWorkerLoss() throws Exception {
        String testClusterName =
                TestUtils.getClusterName(
                        "CancelWinsOverWorkerFailureIT_" + System.currentTimeMillis());

        HazelcastInstanceImpl masterNode = null;
        List<HazelcastInstanceImpl> workers = new ArrayList<>();
        SeaTunnelClient engineClient = null;

        try {
            SeaTunnelConfig masterConfig = nodeConfig(testClusterName);
            masterNode = SeaTunnelServerStarter.createMasterHazelcastInstance(masterConfig);
            for (int i = 0; i < WORKER_COUNT; i++) {
                workers.add(
                        SeaTunnelServerStarter.createWorkerHazelcastInstance(
                                nodeConfig(testClusterName)));
            }

            HazelcastInstanceImpl finalMaster = masterNode;
            Awaitility.await()
                    .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            WORKER_COUNT + 1,
                                            finalMaster.getCluster().getMembers().size(),
                                            "the separated cluster must have one master and "
                                                    + WORKER_COUNT
                                                    + " workers"));

            NodeEngineImpl nodeEngine = masterNode.node.nodeEngine;
            SeaTunnelServer seaTunnelServer = nodeEngine.getService(SeaTunnelServer.SERVICE_NAME);
            CoordinatorService coordinatorService = seaTunnelServer.getCoordinatorService();
            Awaitility.await()
                    .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertTrue(
                                            coordinatorService.isCoordinatorActive(),
                                            "the master must activate its coordinator service"));

            Map<Address, HazelcastInstanceImpl> workerByAddress = new LinkedHashMap<>();
            for (HazelcastInstanceImpl worker : workers) {
                workerByAddress.put(worker.node.address, worker);
            }
            ResourceManager resourceManager = coordinatorService.getResourceManager();
            Awaitility.await()
                    .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(
                                        WORKER_COUNT,
                                        resourceManager.getRegisterWorker().size(),
                                        "every worker must register with the resource manager");
                                for (Address workerAddress : workerByAddress.keySet()) {
                                    WorkerProfile workerProfile =
                                            resourceManager.getRegisterWorker().get(workerAddress);
                                    Assertions.assertNotNull(
                                            workerProfile,
                                            "worker " + workerAddress + " must be registered");
                                    Assertions.assertEquals(
                                            SLOT_NUM,
                                            workerProfile.getUnassignedSlots().length,
                                            "worker "
                                                    + workerAddress
                                                    + " must expose its whole fixed slot pool");
                                    Assertions.assertEquals(
                                            0,
                                            workerProfile.getAssignedSlots().length,
                                            "no slot may be assigned before the fixture job starts");
                                }
                            });

            Common.setDeployMode(DeployMode.CLIENT);
            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(testClusterName);
            engineClient = new SeaTunnelClient(clientConfig);

            CancelWorkerRaceHoldSink.reset();
            JobConfig jobConfig = new JobConfig();
            jobConfig.setName("CancelWinsOverWorkerFailureIT_hold");
            ClientJobProxy jobProxy =
                    engineClient
                            .createExecutionContext(
                                    TestUtils.getResource(HOLD_JOB_CONF), jobConfig, masterConfig)
                            .execute();
            long jobId = jobProxy.getJobId();

            Awaitility.await()
                    .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(200, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            JobStatus.RUNNING,
                                            jobProxy.getJobStatus(),
                                            "the fixture job must reach RUNNING before the cancel "
                                                    + "premise exists"));
            Awaitility.await()
                    .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(50, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(
                                        PARALLELISM,
                                        CancelWorkerRaceHoldSink.writers(),
                                        "both chained source+sink task groups must have created "
                                                + "their sink writer");
                                Assertions.assertTrue(
                                        CancelWorkerRaceHoldSink.receivedRows() > 0,
                                        "the fixture sink must have received rows before it is "
                                                + "armed");
                            });

            JobMaster jobMaster = coordinatorService.getJobMaster(jobId);
            Assertions.assertNotNull(
                    jobMaster,
                    "the fixture job must be owned by a live JobMaster before the cancel");
            List<SubPlan> pipelines = jobMaster.getPhysicalPlan().getPipelineList();
            Assertions.assertEquals(
                    1, pipelines.size(), "the fixture job must contain exactly one pipeline");
            SubPlan pipeline = pipelines.get(0);
            Assertions.assertEquals(
                    PipelineStatus.RUNNING,
                    pipeline.getPipelineState(),
                    "the fixture pipeline must be RUNNING before the cancel");

            IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> ownedSlotProfilesIMap =
                    masterNode.getMap(Constant.IMAP_OWNED_SLOT_PROFILES);
            PipelineLocation pipelineLocation = pipeline.getPipelineLocation();
            Map<TaskGroupLocation, SlotProfile> slotProfiles =
                    ownedSlotProfilesIMap.get(pipelineLocation);
            Assertions.assertNotNull(
                    slotProfiles,
                    "a RUNNING pipeline must have its slot ownership record in the distributed "
                            + "map");
            Assertions.assertEquals(
                    EXPECTED_TASK_GROUPS,
                    slotProfiles.size(),
                    "the fixture job must own the split-enumerator group plus one slot per chained "
                            + "task group");

            List<TaskGroupVertex> chainedVertices =
                    new ArrayList<>(pipeline.getPhysicalVertexList());
            Assertions.assertEquals(
                    PARALLELISM,
                    chainedVertices.size(),
                    "the two-parallelism fixture must deploy one chained task group per source "
                            + "partition");
            Map<TaskGroupLocation, TaskGroupVertex> vertexByTaskGroup =
                    chainedVertices.stream()
                            .collect(
                                    Collectors.toMap(
                                            TaskGroupVertex::getTaskGroupLocation,
                                            vertex -> vertex));
            Map<Address, Integer> chainedTasksByWorker = new HashMap<>();
            for (TaskGroupVertex vertex : chainedVertices) {
                SlotProfile slotProfile = slotProfiles.get(vertex.getTaskGroupLocation());
                Assertions.assertNotNull(
                        slotProfile,
                        "every chained task group must own a slot while the pipeline is RUNNING");
                Assertions.assertTrue(
                        workerByAddress.containsKey(slotProfile.getWorker()),
                        "the chained task group must be placed on one of the workers, not on "
                                + slotProfile.getWorker());
                chainedTasksByWorker.merge(slotProfile.getWorker(), 1, Integer::sum);
            }
            Assertions.assertEquals(
                    PARALLELISM,
                    chainedTasksByWorker.size(),
                    "one slot per worker must force the two chained task groups onto two "
                            + "different workers: "
                            + chainedTasksByWorker);
            Address lostWorkerAddress =
                    chainedTasksByWorker.keySet().stream()
                            .findFirst()
                            .orElseThrow(
                                    () ->
                                            new AssertionError(
                                                    "no worker owns a chained task group"));
            HazelcastInstanceImpl lostWorker = workerByAddress.get(lostWorkerAddress);
            List<TaskGroupLocation> chainedTaskGroupsOnLostWorker =
                    chainedVertices.stream()
                            .map(TaskGroupVertex::getTaskGroupLocation)
                            .filter(
                                    taskGroup ->
                                            lostWorkerAddress.equals(
                                                    slotProfiles.get(taskGroup).getWorker()))
                            .collect(Collectors.toList());
            List<Address> survivingWorkerAddresses =
                    workerByAddress.keySet().stream()
                            .filter(address -> !address.equals(lostWorkerAddress))
                            .collect(Collectors.toList());
            TaskGroupVertex survivingChainedVertex =
                    chainedVertices.stream()
                            .filter(
                                    vertex ->
                                            !lostWorkerAddress.equals(
                                                    slotProfiles
                                                            .get(vertex.getTaskGroupLocation())
                                                            .getWorker()))
                            .findFirst()
                            .orElseThrow(
                                    () ->
                                            new AssertionError(
                                                    "one chained task group must survive the "
                                                            + "worker loss"));

            CompletableFuture<JobResult> liveCompletionFuture =
                    jobMaster.getJobMasterCompleteFuture();

            // Park every chained writer inside write(): the cooperative cancel can no longer be
            // acknowledged, so the job can only leave CANCELING through the end-state computation.
            CancelWorkerRaceHoldSink.arm();
            Awaitility.await()
                    .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(50, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertTrue(
                                        CancelWorkerRaceHoldSink.isArmed(),
                                        "the fixture sink must be armed");
                                Assertions.assertEquals(
                                        PARALLELISM,
                                        CancelWorkerRaceHoldSink.blockedWriters(),
                                        "every chained sink writer must be parked inside write() "
                                                + "before the cancel is issued");
                            });

            CompletableFuture<Void> cancelRequest = CompletableFuture.runAsync(jobProxy::cancelJob);
            cancelRequest.get(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS);

            Awaitility.await()
                    .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(50, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(
                                        JobStatus.CANCELING,
                                        jobProxy.getJobStatus(),
                                        "the cancelled job must enter CANCELING");
                                Assertions.assertEquals(
                                        PipelineStatus.CANCELING,
                                        pipeline.getPipelineState(),
                                        "the pipeline must be inside the cancel handshake while "
                                                + "its writers are still parked");
                                Assertions.assertEquals(
                                        0,
                                        CancelWorkerRaceHoldSink.exitedWriters(),
                                        "no parked writer may have left write() yet");
                            });

            // Lose the worker that owns one chained task group while the cancellation is in
            // flight; the other chained writer stays parked on a different worker.
            lostWorker.shutdown();
            Awaitility.await()
                    .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(100, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            WORKER_COUNT,
                                            finalMaster.getCluster().getMembers().size(),
                                            "the cluster must observe the worker loss"));

            // The master must book the member loss as a task failure on the lost vertex, which is
            // the counter that used to overwrite the cancellation.
            Awaitility.await()
                    .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(100, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                for (TaskGroupLocation taskGroup : chainedTaskGroupsOnLostWorker) {
                                    Assertions.assertEquals(
                                            ExecutionState.FAILED,
                                            vertexByTaskGroup.get(taskGroup).getExecutionState(),
                                            "the master must book the worker loss of "
                                                    + taskGroup
                                                    + " as a task failure while the cancellation "
                                                    + "is still in flight");
                                }
                                // The surviving chained task must still be unable to complete, so
                                // the cancellation window stays open across the worker loss.
                                Assertions.assertTrue(
                                        survivingChainedVertex.getExecutionState()
                                                        == ExecutionState.RUNNING
                                                || survivingChainedVertex.getExecutionState()
                                                        == ExecutionState.CANCELING,
                                        "the surviving chained task must still be parked, but it "
                                                + "reported "
                                                + survivingChainedVertex.getExecutionState());
                                Assertions.assertEquals(
                                        0,
                                        CancelWorkerRaceHoldSink.exitedWriters(),
                                        "no parked writer may have left write() during the worker "
                                                + "loss");
                            });

            // Contract: the cancellation that was already in flight must win over the failure the
            // worker loss produced.
            Awaitility.await()
                    .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(50, TimeUnit.MILLISECONDS)
                    .during(CANCEL_WINS_STABILITY_SECONDS, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                PipelineStatus pipelineState = pipeline.getPipelineState();
                                Assertions.assertNotEquals(
                                        PipelineStatus.FAILED,
                                        pipelineState,
                                        "a worker failure must not overwrite the cancellation that "
                                                + "was already in flight: the pipeline turned FAILED");
                                Assertions.assertNotEquals(
                                        PipelineStatus.FAILING,
                                        pipelineState,
                                        "a worker failure must not overwrite the cancellation that "
                                                + "was already in flight: the pipeline turned FAILING");
                                JobStatus jobStatus = jobProxy.getJobStatus();
                                Assertions.assertNotEquals(
                                        JobStatus.FAILED,
                                        jobStatus,
                                        "a worker failure must not overwrite the cancellation that "
                                                + "was already in flight: the job turned FAILED");
                                Assertions.assertNotEquals(
                                        JobStatus.FAILING,
                                        jobStatus,
                                        "a worker failure must not overwrite the cancellation that "
                                                + "was already in flight: the job turned FAILING");
                                Assertions.assertEquals(
                                        PipelineStatus.CANCELING,
                                        pipelineState,
                                        "the pipeline must stay CANCELING while its surviving task "
                                                + "is still parked");
                                Assertions.assertEquals(
                                        JobStatus.CANCELING,
                                        jobStatus,
                                        "the job must stay CANCELING while its surviving task is "
                                                + "still parked");
                            });

            // Let the surviving parked writer finish so the cancelled task can complete.
            CancelWorkerRaceHoldSink.release();
            Awaitility.await()
                    .atMost(TERMINAL_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(100, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            JobStatus.CANCELED,
                                            jobProxy.getJobStatus(),
                                            "a job cancelled before its worker was lost must end "
                                                    + "CANCELED, not FAILED"));

            JobResult liveJobResult =
                    liveCompletionFuture.get(TERMINAL_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            Assertions.assertEquals(
                    JobStatus.CANCELED,
                    liveJobResult.getStatus(),
                    "the live JobMaster completion future of the cancelled job must resolve to "
                            + "CANCELED");
            Assertions.assertNull(
                    liveJobResult.getError(),
                    "the cancellation must not be recorded with a failure error: "
                            + liveJobResult.getError());

            Assertions.assertEquals(
                    JobStatus.CANCELED,
                    jobProxy.waitForJobComplete(),
                    "the client completion future of the cancelled job must resolve to CANCELED");

            // Once the terminal state is persisted the coordinator releases the JobMaster; the next
            // status read then comes from finished-job history and must still be CANCELED.
            Awaitility.await()
                    .atMost(TERMINAL_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(200, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertNull(
                                            coordinatorService.getJobMaster(jobId),
                                            "the coordinator must release the JobMaster of the "
                                                    + "terminal cancelled job"));
            Assertions.assertEquals(
                    JobStatus.CANCELED,
                    jobProxy.getJobStatus(),
                    "finished-job history must keep reporting CANCELED after the JobMaster was "
                            + "released");

            // Every slot the cancelled job still owned must be back in the pool.
            Awaitility.await()
                    .atMost(TERMINAL_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(200, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertTrue(
                                            ownedSlotProfilesIMap.keySet().stream()
                                                    .noneMatch(
                                                            location ->
                                                                    location.getJobId() == jobId),
                                            "the cancelled job must own no pipeline slots after it "
                                                    + "reached CANCELED"));
            Assertions.assertFalse(
                    resourceManager.getRegisterWorker().containsKey(lostWorkerAddress),
                    "the lost worker must be deregistered from the resource manager");
            Awaitility.await()
                    .atMost(TERMINAL_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(200, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                for (Address survivingWorkerAddress : survivingWorkerAddresses) {
                                    WorkerProfile workerProfile =
                                            resourceManager
                                                    .getRegisterWorker()
                                                    .get(survivingWorkerAddress);
                                    Assertions.assertNotNull(
                                            workerProfile,
                                            "surviving worker "
                                                    + survivingWorkerAddress
                                                    + " must stay registered");
                                    Assertions.assertEquals(
                                            0,
                                            workerProfile.getAssignedSlots().length,
                                            "the cancelled job must return the fixed slot of "
                                                    + survivingWorkerAddress);
                                }
                            });

            JobConfig probeJobConfig = new JobConfig();
            probeJobConfig.setName("CancelWinsOverWorkerFailureIT_capacity_probe");
            ClientJobProxy probeJobProxy =
                    engineClient
                            .createExecutionContext(
                                    TestUtils.getResource(CAPACITY_PROBE_CONF),
                                    probeJobConfig,
                                    masterConfig)
                            .execute();
            Awaitility.await()
                    .atMost(TERMINAL_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(200, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            JobStatus.RUNNING,
                                            probeJobProxy.getJobStatus(),
                                            "a job that needs both surviving fixed slots must start "
                                                    + "after the cancelled job released them; a "
                                                    + "PENDING probe means slots leaked"));
            probeJobProxy.cancelJob();
            Awaitility.await()
                    .atMost(TERMINAL_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(100, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            JobStatus.CANCELED,
                                            probeJobProxy.getJobStatus(),
                                            "the capacity probe must cancel cleanly"));
        } finally {
            CancelWorkerRaceHoldSink.release();
            if (engineClient != null) {
                engineClient.close();
            }
            shutdownQuietly(masterNode);
            for (HazelcastInstanceImpl worker : workers) {
                shutdownQuietly(worker);
            }
        }
    }

    private static SeaTunnelConfig nodeConfig(String clusterName) {
        SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        seaTunnelConfig.getHazelcastConfig().setClusterName(clusterName);
        seaTunnelConfig.getEngineConfig().getHttpConfig().setEnabled(false);
        seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setDynamicSlot(false);
        seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setSlotNum(SLOT_NUM);
        // With the module default (REJECT) an unschedulable job is failed instead of queued, which
        // would turn a leaked slot into a FAILED probe rather than an observable PENDING one.
        seaTunnelConfig.getEngineConfig().setScheduleStrategy(ScheduleStrategy.WAIT);
        seaTunnelConfig.getEngineConfig().setHistoryJobExpireMinutes(HISTORY_EXPIRE_MINUTES);
        return seaTunnelConfig;
    }

    private static void shutdownQuietly(HazelcastInstanceImpl node) {
        if (node == null) {
            return;
        }
        try {
            node.shutdown();
        } catch (Throwable ignored) {
            log.info("Node {} was already shut down", node.getName());
        }
    }
}
