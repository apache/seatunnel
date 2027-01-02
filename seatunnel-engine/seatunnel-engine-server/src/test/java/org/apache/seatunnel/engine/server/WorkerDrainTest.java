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
package org.apache.seatunnel.engine.server;

import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.dag.logical.LogicalDag;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;
import org.apache.seatunnel.engine.core.job.PipelineStatus;
import org.apache.seatunnel.engine.server.dag.physical.PhysicalVertex;
import org.apache.seatunnel.engine.server.dag.physical.SubPlan;
import org.apache.seatunnel.engine.server.master.JobMaster;
import org.apache.seatunnel.engine.server.resourcemanager.AbstractResourceManager;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManagerFactory;
import org.apache.seatunnel.engine.server.resourcemanager.WorkerPlacement;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;
import org.apache.seatunnel.engine.server.rest.service.DrainWorkerService;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.cluster.Address;
import com.hazelcast.config.NetworkConfig;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import com.hazelcast.internal.json.JsonObject;
import com.hazelcast.internal.serialization.Data;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static org.awaitility.Awaitility.await;

/** Drains a worker in a cluster of one master and separate workers in one JVM. */
class WorkerDrainTest {

    private static final String STREAM_JOB = "stream_fake_to_console_with_checkpoint.conf";

    /** One retry, 8 s apart: time to stop a worker between the stop and the restore. */
    private static final String SLOW_RETRY_JOB =
            "stream_fake_to_console_with_checkpoint_slow_retry.conf";

    private final int firstPort = TestUtils.getAvailablePort(8);
    private final List<HazelcastInstanceImpl> instances = new ArrayList<>();

    @AfterEach
    void shutdown() {
        // The master goes last, see MemberVersionJoinTest.
        for (int i = instances.size() - 1; i >= 0; i--) {
            HazelcastInstanceImpl instance = instances.get(i);
            try {
                if (instance.node.isRunning()) {
                    instance.shutdown();
                }
            } catch (RuntimeException e) {
                // keep shutting down the other members
            }
        }
    }

    @Test
    void testDrainMovesThePipelineWithoutCountingARestore() {
        String clusterName = TestUtils.getClusterName("WorkerDrainTest_move");
        HazelcastInstanceImpl master = start(clusterName, true);
        HazelcastInstanceImpl first = start(clusterName, false);
        HazelcastInstanceImpl second = start(clusterName, false);
        awaitWorkers(master, 2);

        long jobId = System.currentTimeMillis();
        SubPlan pipeline = startStreamingJob(master, jobId);
        JobMaster jobMaster = coordinator(master).getJobMaster(jobId);
        Address drained = workersOf(jobMaster, pipeline).iterator().next();
        Address other =
                drained.equals(first.node.getThisAddress())
                        ? second.node.getThisAddress()
                        : first.node.getThisAddress();

        JsonObject result = coordinator(master).drainWorker(drained, true);

        Assertions.assertTrue(result.get("draining").asBoolean());
        JsonObject moved = result.get("pipelines").asArray().get(0).asObject();
        Assertions.assertEquals(1, result.get("pipelines").asArray().size());
        Assertions.assertEquals(String.valueOf(jobId), moved.get("jobId").asString());
        Assertions.assertEquals(
                "RESTORE_STARTED", moved.get("action").asString(), result.toString());

        await().atMost(120, TimeUnit.SECONDS)
                .ignoreExceptions()
                .untilAsserted(
                        () -> {
                            Assertions.assertEquals(
                                    PipelineStatus.RUNNING, pipeline.getPipelineState());
                            Assertions.assertEquals(
                                    Collections.singleton(other), workersOf(jobMaster, pipeline));
                        });
        Assertions.assertEquals(0, pipeline.getPipelineRestoreNum());
        Assertions.assertTrue(pipeline.getRestoreCauses().isEmpty());
        Assertions.assertEquals(JobStatus.RUNNING, coordinator(master).getJobStatus(jobId));
        await().atMost(30, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            WorkerProfile profile = workerProfile(master, drained);
                            Assertions.assertTrue(WorkerPlacement.isDraining(profile));
                            Assertions.assertEquals(0, profile.getAssignedSlots().length);
                        });

        Assertions.assertFalse(
                coordinator(master).drainWorker(drained, false).get("draining").asBoolean());
        Assertions.assertFalse(WorkerPlacement.isDraining(workerProfile(master, drained)));
    }

    @Test
    void testDrainingWorkerGetsNoNewSlots() {
        String clusterName = TestUtils.getClusterName("WorkerDrainTest_placement");
        HazelcastInstanceImpl master = start(clusterName, true);
        HazelcastInstanceImpl first = start(clusterName, false);
        HazelcastInstanceImpl second = start(clusterName, false);
        awaitWorkers(master, 2);

        JsonObject result = coordinator(master).drainWorker(first.node.getThisAddress(), true);
        Assertions.assertEquals(0, result.get("pipelines").asArray().size());
        SeaTunnelServer drainedServer =
                first.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
        Assertions.assertNull(
                drainedServer
                        .getSlotService()
                        .requestSlot(1L, new ResourceProfile())
                        .getSlotProfile());

        long jobId = System.currentTimeMillis();
        SubPlan pipeline = startStreamingJob(master, jobId);

        Assertions.assertEquals(
                Collections.singleton(second.node.getThisAddress()),
                workersOf(coordinator(master).getJobMaster(jobId), pipeline));
    }

    @Test
    void testPipelineStaysWhenNoOtherWorkerHasRoom() throws InterruptedException {
        String clusterName = TestUtils.getClusterName("WorkerDrainTest_no_room");
        HazelcastInstanceImpl master = start(clusterName, true);
        HazelcastInstanceImpl only = start(clusterName, false);
        awaitWorkers(master, 1);

        long jobId = System.currentTimeMillis();
        SubPlan pipeline = startStreamingJob(master, jobId);
        Address worker = only.node.getThisAddress();

        JsonObject result = coordinator(master).drainWorker(worker, true);

        JsonObject skipped = result.get("pipelines").asArray().get(0).asObject();
        Assertions.assertEquals("SKIPPED", skipped.get("action").asString());
        Assertions.assertTrue(
                skipped.get("reason").asString().contains("free slots"), result.toString());
        // Nothing may be stopped in the background either.
        Thread.sleep(3000);
        Assertions.assertEquals(PipelineStatus.RUNNING, pipeline.getPipelineState());
        Assertions.assertEquals(0, pipeline.getPipelineRestoreNum());
        Assertions.assertEquals(
                Collections.singleton(worker),
                workersOf(coordinator(master).getJobMaster(jobId), pipeline));
    }

    @Test
    void testOnlyAsManyPipelinesAsFitAreMoved() {
        String clusterName = TestUtils.getClusterName("WorkerDrainTest_shared_room");
        HazelcastInstanceImpl master = start(clusterName, true, null, null);
        HazelcastInstanceImpl crowded = start(clusterName, false, null, 20);
        awaitWorkers(master, 1);
        long firstJobId = System.currentTimeMillis();
        SubPlan first = startStreamingJob(master, firstJobId);
        SubPlan second = startStreamingJob(master, firstJobId + 1);
        int slotsOfOnePipeline =
                first.getCoordinatorVertexList().size() + first.getPhysicalVertexList().size();
        // Room for one of the two pipelines.
        HazelcastInstanceImpl small = start(clusterName, false, null, slotsOfOnePipeline);
        awaitWorkers(master, 2);

        JsonObject result = coordinator(master).drainWorker(crowded.node.getThisAddress(), true);

        List<String> actions = new ArrayList<>();
        result.get("pipelines")
                .asArray()
                .forEach(pipeline -> actions.add(pipeline.asObject().get("action").asString()));
        actions.sort(String::compareTo);
        Assertions.assertEquals(List.of("RESTORE_STARTED", "SKIPPED"), actions, result.toString());
        await().atMost(120, TimeUnit.SECONDS)
                .ignoreExceptions()
                .untilAsserted(
                        () -> {
                            Assertions.assertEquals(
                                    PipelineStatus.RUNNING, first.getPipelineState());
                            Assertions.assertEquals(
                                    PipelineStatus.RUNNING, second.getPipelineState());
                            Set<Address> workers =
                                    workersOf(coordinator(master).getJobMaster(firstJobId), first);
                            workers.addAll(
                                    workersOf(
                                            coordinator(master).getJobMaster(firstJobId + 1),
                                            second));
                            Assertions.assertEquals(
                                    Set.of(
                                            crowded.node.getThisAddress(),
                                            small.node.getThisAddress()),
                                    workers);
                        });
        Assertions.assertEquals(0, first.getPipelineRestoreNum());
        Assertions.assertEquals(0, second.getPipelineRestoreNum());
    }

    @Test
    void testDrainedPipelineGoesToAWorkerOfTheMasterVersion() {
        String clusterName = TestUtils.getClusterName("WorkerDrainTest_versions");
        HazelcastInstanceImpl master = start(clusterName, true, "3.3.0");
        HazelcastInstanceImpl oldWorker = start(clusterName, false, "3.2.0");
        awaitWorkers(master, 1);

        // With no worker on the version of the master yet, the old one is used.
        long jobId = System.currentTimeMillis();
        SubPlan pipeline = startStreamingJob(master, jobId);
        JobMaster jobMaster = coordinator(master).getJobMaster(jobId);
        Assertions.assertEquals(
                Collections.singleton(oldWorker.node.getThisAddress()),
                workersOf(jobMaster, pipeline));

        start(clusterName, false, "3.2.0");
        HazelcastInstanceImpl newWorker = start(clusterName, false, "3.3.0");
        awaitWorkers(master, 3);

        coordinator(master).drainWorker(oldWorker.node.getThisAddress(), true);

        await().atMost(120, TimeUnit.SECONDS)
                .ignoreExceptions()
                .untilAsserted(
                        () -> {
                            Assertions.assertEquals(
                                    PipelineStatus.RUNNING, pipeline.getPipelineState());
                            Assertions.assertEquals(
                                    Collections.singleton(newWorker.node.getThisAddress()),
                                    workersOf(jobMaster, pipeline));
                        });
        Assertions.assertEquals(0, pipeline.getPipelineRestoreNum());
    }

    @Test
    void testPipelineWaitsWhenTheOnlyTargetWorkerIsLostAfterTheStop() {
        String clusterName = TestUtils.getClusterName("WorkerDrainTest_target_lost");
        HazelcastInstanceImpl master = start(clusterName, true, "3.3.0");
        HazelcastInstanceImpl oldWorker = start(clusterName, false, "3.2.0");
        SubPlan pipeline = stopForAMoveAndLoseTheTarget(clusterName, master, oldWorker);
        JobMaster jobMaster = pipeline.getJobMaster();
        long checkpointId = pipeline.getPlannedMoveCheckpointId();
        Assertions.assertTrue(checkpointId > 0);

        // The same request again tells where the pipeline stands and starts nothing.
        JsonObject again = coordinator(master).drainWorker(oldWorker.node.getThisAddress(), true);
        Assertions.assertEquals(1, again.get("pipelines").asArray().size(), again.toString());
        JsonObject waiting = again.get("pipelines").asArray().get(0).asObject();
        Assertions.assertEquals("WAITING_FOR_WORKER", waiting.get("action").asString());
        Assertions.assertEquals(checkpointId, waiting.get("checkpointId").asLong());
        // Nothing is kept on the drained worker.
        WorkerProfile drained = workerProfile(master, oldWorker.node.getThisAddress());
        Assertions.assertEquals(0, drained.getAssignedSlots().length);

        // Retry: a worker that accepts slots appears.
        HazelcastInstanceImpl replacement = start(clusterName, false, "3.3.0");
        awaitRunningOn(pipeline, jobMaster, replacement);
        Assertions.assertEquals(0, pipeline.getPipelineRestoreNum());
        Assertions.assertEquals(SubPlan.PlannedMove.MOVED, pipeline.getPlannedMove());
        // Checkpoints go on after the one of the drain.
        await().atMost(60, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertTrue(
                                        jobMaster
                                                        .getCheckpointManager()
                                                        .getCheckpointCoordinator(
                                                                pipeline.getPipelineId())
                                                        .getCheckpointIdCounter()
                                                        .get()
                                                > checkpointId + 1));
        // Ending the drain forgets the finished move.
        coordinator(master).drainWorker(oldWorker.node.getThisAddress(), false);
        Assertions.assertNull(pipeline.getPlannedMove());
        Assertions.assertEquals(
                0,
                workerProfile(master, oldWorker.node.getThisAddress()).getAssignedSlots().length);
    }

    @Test
    void testWaitingPipelineReturnsWhenTheWorkerStopsDraining() {
        String clusterName = TestUtils.getClusterName("WorkerDrainTest_undrain");
        HazelcastInstanceImpl master = start(clusterName, true, "3.3.0");
        HazelcastInstanceImpl oldWorker = start(clusterName, false, "3.2.0");
        SubPlan pipeline = stopForAMoveAndLoseTheTarget(clusterName, master, oldWorker);

        coordinator(master).drainWorker(oldWorker.node.getThisAddress(), false);

        awaitRunningOn(pipeline, pipeline.getJobMaster(), oldWorker);
        Assertions.assertEquals(0, pipeline.getPipelineRestoreNum());
    }

    @Test
    void testPipelineKeepsRunningWhenTheRoomIsGoneAfterTheCheckpoint() {
        String clusterName = TestUtils.getClusterName("WorkerDrainTest_recheck");
        HazelcastInstanceImpl master = start(clusterName, true);
        HazelcastInstanceImpl worker = start(clusterName, false);
        awaitWorkers(master, 1);
        SubPlan pipeline = startStreamingJob(master, System.currentTimeMillis());

        Assertions.assertFalse(
                pipeline.plannedRestore("test", worker.node.getThisAddress(), () -> false));

        Assertions.assertEquals(PipelineStatus.RUNNING, pipeline.getPipelineState());
        Assertions.assertNull(pipeline.getPlannedMove());
        Assertions.assertEquals(0, pipeline.getPipelineRestoreNum());
    }

    /**
     * Runs a job on {@code oldWorker}, adds one worker of the master's version, drains {@code
     * oldWorker} and stops the new worker once the pipeline is stopped. Returns when the pipeline
     * has waited for a worker for longer than job.retry.times restores would take.
     */
    private SubPlan stopForAMoveAndLoseTheTarget(
            String clusterName, HazelcastInstanceImpl master, HazelcastInstanceImpl oldWorker) {
        awaitWorkers(master, 1);
        long jobId = System.currentTimeMillis();
        SubPlan pipeline = startStreamingJob(master, jobId, SLOW_RETRY_JOB);
        JobMaster jobMaster = coordinator(master).getJobMaster(jobId);
        HazelcastInstanceImpl newWorker = start(clusterName, false, "3.3.0");
        awaitWorkers(master, 2);

        coordinator(master).drainWorker(oldWorker.node.getThisAddress(), true);
        // The pipeline is stopped and waits before it asks for slots; the target goes now.
        await().atMost(60, TimeUnit.SECONDS)
                .pollInterval(50, TimeUnit.MILLISECONDS)
                .until(() -> !PipelineStatus.RUNNING.equals(pipeline.getPipelineState()));
        // While it is stopped, the same request reports the move and starts nothing.
        JsonObject underWay =
                coordinator(master).drainWorker(oldWorker.node.getThisAddress(), true);
        Assertions.assertEquals(
                "RESTORING",
                underWay.get("pipelines").asArray().get(0).asObject().get("action").asString(),
                underWay.toString());
        newWorker.shutdown();
        awaitWorkers(master, 1);

        await().atMost(60, TimeUnit.SECONDS)
                .until(
                        () ->
                                SubPlan.PlannedMove.WAITING_FOR_WORKER.equals(
                                        pipeline.getPlannedMove()));
        await().during(25, TimeUnit.SECONDS)
                .atMost(45, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertEquals(JobStatus.RUNNING, jobMaster.getJobStatus());
                            Assertions.assertEquals(0, pipeline.getPipelineRestoreNum());
                            Assertions.assertEquals(
                                    SubPlan.PlannedMove.WAITING_FOR_WORKER,
                                    pipeline.getPlannedMove());
                        });
        return pipeline;
    }

    private static void awaitRunningOn(
            SubPlan pipeline, JobMaster jobMaster, HazelcastInstanceImpl worker) {
        await().atMost(120, TimeUnit.SECONDS)
                .ignoreExceptions()
                .untilAsserted(
                        () -> {
                            Assertions.assertEquals(
                                    PipelineStatus.RUNNING, pipeline.getPipelineState());
                            Assertions.assertEquals(
                                    Collections.singleton(worker.node.getThisAddress()),
                                    workersOf(jobMaster, pipeline));
                        });
    }

    @Test
    void testRestCallOnAWorkerIsForwardedToTheMaster() {
        String clusterName = TestUtils.getClusterName("WorkerDrainTest_rest");
        HazelcastInstanceImpl master = start(clusterName, true);
        HazelcastInstanceImpl first = start(clusterName, false);
        HazelcastInstanceImpl second = start(clusterName, false);
        awaitWorkers(master, 2);
        Address target = second.node.getThisAddress();
        String worker = target.getHost() + ":" + target.getPort();
        DrainWorkerService service = new DrainWorkerService(first.node.getNodeEngine());

        JsonObject result = service.drainWorker(body("{\"worker\": \"" + worker + "\"}"));

        Assertions.assertEquals(worker, result.get("worker").asString());
        Assertions.assertTrue(result.get("draining").asBoolean());
        Assertions.assertTrue(WorkerPlacement.isDraining(workerProfile(master, target)));

        result = service.drainWorker(body("{\"worker\": \"" + worker + "\", \"draining\": false}"));
        Assertions.assertFalse(result.get("draining").asBoolean());
        Assertions.assertFalse(WorkerPlacement.isDraining(workerProfile(master, target)));

        Address masterAddress = master.node.getThisAddress();
        for (String invalid :
                new String[] {
                    "{}",
                    "{\"worker\": 5801}",
                    "{\"worker\": \"example.invalid:5801\"}",
                    "{\"worker\": \"" + worker + "\", \"draining\": \"yes\"}",
                    "{\"worker\": \""
                            + masterAddress.getHost()
                            + ":"
                            + masterAddress.getPort()
                            + "\"}"
                }) {
            Assertions.assertThrows(
                    IllegalArgumentException.class,
                    () -> service.drainWorker(body(invalid)),
                    invalid);
        }
    }

    private static byte[] body(String json) {
        return json.getBytes(StandardCharsets.UTF_8);
    }

    @Test
    void testAddressThatIsNotAWorkerIsRefused() {
        String clusterName = TestUtils.getClusterName("WorkerDrainTest_unknown");
        HazelcastInstanceImpl master = start(clusterName, true);
        start(clusterName, false);
        awaitWorkers(master, 1);

        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> coordinator(master).drainWorker(master.node.getThisAddress(), true));
    }

    private SubPlan startStreamingJob(HazelcastInstanceImpl master, long jobId) {
        return startStreamingJob(master, jobId, STREAM_JOB);
    }

    private SubPlan startStreamingJob(HazelcastInstanceImpl master, long jobId, String job) {
        LogicalDag dag = TestUtils.createTestLogicalPlan(job, String.valueOf(jobId), jobId);
        JobImmutableInformation information =
                new JobImmutableInformation(
                        jobId,
                        "Test",
                        false,
                        master.node.getNodeEngine().getSerializationService(),
                        dag,
                        Collections.emptyList(),
                        Collections.emptyList());
        Data data = master.node.getNodeEngine().getSerializationService().toData(information);
        coordinator(master).submitJob(jobId, data, false).join();
        JobMaster jobMaster = coordinator(master).getJobMaster(jobId);
        Assertions.assertEquals(1, jobMaster.getPhysicalPlan().getPipelineList().size());
        SubPlan pipeline = jobMaster.getPhysicalPlan().getPipelineList().get(0);
        await().atMost(120, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        PipelineStatus.RUNNING, pipeline.getPipelineState()));
        return pipeline;
    }

    private static Set<Address> workersOf(JobMaster jobMaster, SubPlan pipeline) {
        Set<Address> workers = new HashSet<>();
        List<PhysicalVertex> vertices = new ArrayList<>(pipeline.getCoordinatorVertexList());
        vertices.addAll(pipeline.getPhysicalVertexList());
        vertices.forEach(
                vertex ->
                        workers.add(
                                jobMaster.queryTaskGroupAddress(vertex.getTaskGroupLocation())));
        return workers;
    }

    private static CoordinatorService coordinator(HazelcastInstanceImpl master) {
        SeaTunnelServer server =
                master.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
        return server.getCoordinatorService();
    }

    private static WorkerProfile workerProfile(HazelcastInstanceImpl master, Address worker) {
        return ((AbstractResourceManager) coordinator(master).getResourceManager())
                .getRegisterWorker()
                .get(worker);
    }

    private static void awaitWorkers(HazelcastInstanceImpl master, int count) {
        await().atMost(60, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        count,
                                        coordinator(master)
                                                .getResourceManager()
                                                .workerCount(Collections.emptyMap())));
    }

    private HazelcastInstanceImpl start(String clusterName, boolean master) {
        return start(clusterName, master, null);
    }

    /** @param version SeaTunnel version the member reports, or null for the version of the build */
    private HazelcastInstanceImpl start(String clusterName, boolean master, String version) {
        return start(clusterName, master, version, null);
    }

    /** @param fixedSlots number of fixed slots of a worker, or null for dynamic slots */
    private HazelcastInstanceImpl start(
            String clusterName, boolean master, String version, Integer fixedSlots) {
        SeaTunnelConfig config = ConfigProvider.locateAndGetSeaTunnelConfig();
        config.getHazelcastConfig().setClusterName(clusterName);
        NetworkConfig network = config.getHazelcastConfig().getNetworkConfig();
        network.setPort(firstPort).setPortCount(8).setPortAutoIncrement(true);
        network.getJoin()
                .getTcpIpConfig()
                .setMembers(List.of("127.0.0.1:" + firstPort, "127.0.0.1:" + (firstPort + 1)));
        config.getEngineConfig()
                .setClusterRole(
                        master ? EngineConfig.ClusterRole.MASTER : EngineConfig.ClusterRole.WORKER);
        config.getHazelcastConfig().setLiteMember(!master);
        if (fixedSlots != null) {
            config.getEngineConfig().getSlotServiceConfig().setDynamicSlot(false);
            config.getEngineConfig().getSlotServiceConfig().setSlotNum(fixedSlots);
        }
        HazelcastInstanceImpl instance =
                version == null
                        ? SeaTunnelServerStarter.createHazelcastInstance(
                                config, null, new ResourceManagerFactory())
                        : SeaTunnelServerStarter.createHazelcastInstance(
                                config, null, new ResourceManagerFactory(), version);
        instances.add(instance);
        return instance;
    }
}
