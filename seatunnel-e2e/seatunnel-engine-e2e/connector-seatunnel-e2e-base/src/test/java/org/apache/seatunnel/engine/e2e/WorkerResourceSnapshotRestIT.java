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
import org.apache.seatunnel.engine.client.job.ClientJobExecutionEnvironment;
import org.apache.seatunnel.engine.client.job.ClientJobProxy;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.server.ScheduleStrategy;
import org.apache.seatunnel.engine.common.exception.SeaTunnelEngineException;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.job.JobRunIdentity;
import org.apache.seatunnel.engine.server.CoordinatorService;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.dag.physical.SubPlan;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.master.JobMaster;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManager;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManagerFactory;
import org.apache.seatunnel.engine.server.resourcemanager.StandaloneResourceManager;
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.ConfirmSlotOperation;
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.ReleaseSlotOperation;
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.RequestSlotOperation;
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.WorkerHeartbeatOperation;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotRequestId;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;
import org.apache.seatunnel.engine.server.rest.RestConstant;
import org.apache.seatunnel.engine.server.service.slot.SlotAndWorkerProfile;
import org.apache.seatunnel.engine.server.service.slot.WrongTargetSlotException;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.cluster.Address;
import com.hazelcast.cluster.Member;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import com.hazelcast.internal.json.Json;
import com.hazelcast.internal.json.JsonObject;
import com.hazelcast.internal.json.JsonValue;
import com.hazelcast.spi.impl.NodeEngine;
import com.hazelcast.spi.impl.operationservice.Operation;
import lombok.extern.slf4j.Slf4j;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Field;
import java.net.HttpURLConnection;
import java.net.ServerSocket;
import java.net.SocketTimeoutException;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * End-to-end regression coverage for the worker resource snapshot REST contract on a split Zeta
 * cluster ({@code GET /resource/workers}).
 *
 * <p>The endpoint is the only operator-facing answer to "which worker has capacity right now, and
 * which job is holding the slots that are gone?". Unlike the pending-queue diagnostics, it is
 * served through a small forwarding layer: the active master answers locally, every other member
 * must forward the read to the current master, and a read that races a master transition must
 * degrade to {@code available = false} instead of throwing. The documented interpretation of the
 * payload is all-or-nothing: {@code available = false} means "retry", while {@code available =
 * true} means the worker list is the truth, with {@code usedSlots} and {@code runningJobIds}
 * describing the slots that are actually owned at that moment.
 *
 * <p>Three independent pieces can silently rot, and none of them is covered by the unit test that
 * stubs the resource manager:
 *
 * <ul>
 *   <li>forwarding: every non-master member must return the master's snapshot, so an operator can
 *       query any node without knowing which one is active;
 *   <li>ownership projection: {@code usedSlots}/{@code runningJobIds} must follow real slot
 *       assignment, must not count a queued job that owns nothing, and must forget a job as soon as
 *       its slots are released;
 *   <li>failover: after a master switch the surviving nodes must keep answering, first with {@code
 *       available = false} while there is no master to read, then with the pool rebuilt from the
 *       worker heartbeat and the assignments made on the new master.
 * </ul>
 *
 * <p>The test builds a real three-member split cluster (two masters, one fixed-slot worker), a
 * STREAMING {@code FakeSource -> Console} fixture that occupies the whole pool, a second identical
 * job that can only queue, and a real master shutdown. Every assertion is about resource
 * accounting, job admission and failover; the connectors are only fixtures and no connector,
 * transform or SQL semantics are asserted.
 */
@Slf4j
public class WorkerResourceSnapshotRestIT {

    private static final String HOLDER_CONF = "worker-resource/stream_fake_to_console_holder.conf";

    /** Two masters and one worker must converge before the test starts. */
    private static final long CLUSTER_READY_TIMEOUT_SECONDS = 60;

    /** Jetty has to be reachable on every member before the REST assertions start. */
    private static final long JETTY_READY_TIMEOUT_SECONDS = 60;

    /** Bound for every slot-accounting change to become visible through the REST snapshot. */
    private static final long SNAPSHOT_TIMEOUT_SECONDS = 90;

    /** Bound for the job to reach RUNNING after submission or after a master failover. */
    private static final long JOB_STATE_TIMEOUT_SECONDS = 180;

    /** A fixed slot pool of this size is exactly the footprint of one fixture pipeline. */
    private static final int FIXED_SLOT_NUM = 2;

    /**
     * Poll interval of the failover probe, and pacing of the decisive degraded read loop between
     * two reads. The master transition window is a scheduling window rather than a guarantee, so
     * both loops sample it densely: a coarse poll grid can step over the window and turn a healthy
     * switch into a false test failure.
     */
    private static final long FAILOVER_PROBE_INTERVAL_MILLIS = 25;

    /**
     * Bound for observing the degraded snapshot while the standby has no coordinator to read from.
     * The election and coordinator initialization take longer than this in practice.
     */
    private static final long DEGRADED_SNAPSHOT_TIMEOUT_SECONDS = 30;

    /** Bound for a cancel RPC so a stalled reply cannot outlive the bounded status wait. */
    private static final long CANCEL_TIMEOUT_SECONDS = 60;

    /**
     * Connect and read deadline of one degraded read. The fixture gate keeps the promoted member
     * without an active coordinator, so a forwarded read may spend the coordinator's own three 500
     * ms activation waits before it answers; the deadline must cover that without hiding a hang.
     */
    private static final int DEGRADED_PROBE_TIMEOUT_MILLIS = 6000;

    /**
     * Replay an actual inbound heartbeat after a smaller worker takes over the same address. Read
     * the registry immediately so a subsequent healthy heartbeat cannot hide a regression.
     */
    @Test
    public void delayedHeartbeatCannotReopenSlotsAfterWorkerRestart() throws Exception {
        String cluster = TestUtils.getClusterName("DelayedWorkerHeartbeat");
        int port = getAvailablePort();
        SeaTunnelConfig masterConfig = buildNodeConfig(cluster, port);
        CompletableFuture<WorkerHeartbeatOperation> received = new CompletableFuture<>();
        masterConfig
                .getHazelcastConfig()
                .setManagedContext(
                        object -> {
                            if (object instanceof WorkerHeartbeatOperation) {
                                received.complete((WorkerHeartbeatOperation) object);
                            }
                            return object;
                        });
        HazelcastInstanceImpl master = null;
        HazelcastInstanceImpl worker = null;
        try {
            master = SeaTunnelServerStarter.createMasterHazelcastInstance(masterConfig);
            awaitJetty(port);
            SeaTunnelConfig config = buildNodeConfig(cluster, getAvailablePort());
            config.getEngineConfig().setJobProcessLimit(2);
            config.getEngineConfig().getSlotServiceConfig().setSlotNum(4);
            worker = SeaTunnelServerStarter.createWorkerHazelcastInstance(config);
            Member old = worker.getCluster().getLocalMember();
            Address address = old.getAddress();
            awaitView(port, address.toString(), 4, 4, 0, Collections.emptyList());
            WorkerHeartbeatOperation delayed = received.get(30, TimeUnit.SECONDS);
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> old.getUuid().equals(delayed.getCallerUuid()));
            SeaTunnelServer server =
                    master.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
            ResourceManager manager = server.getCoordinatorService().getResourceManager();
            worker.shutdown();
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> !manager.getRegisterWorker().containsKey(address));

            SeaTunnelConfig replacement = buildNodeConfig(cluster, getAvailablePort());
            replacement
                    .getHazelcastConfig()
                    .getNetworkConfig()
                    .setPort(address.getPort())
                    .setPortAutoIncrement(false);
            replacement
                    .getHazelcastConfig()
                    .getNetworkConfig()
                    .getJoin()
                    .getTcpIpConfig()
                    .setMembers(
                            Collections.singletonList(
                                    "localhost:"
                                            + master.getCluster()
                                                    .getLocalMember()
                                                    .getAddress()
                                                    .getPort()));
            replacement.getEngineConfig().setJobProcessLimit(1);
            replacement.getEngineConfig().getSlotServiceConfig().setSlotNum(2);
            worker = SeaTunnelServerStarter.createWorkerHazelcastInstance(replacement);
            Member current = worker.getCluster().getLocalMember();
            Assertions.assertEquals(address, current.getAddress());
            Assertions.assertNotEquals(old.getUuid(), current.getUuid());
            awaitView(port, address.toString(), 2, 2, 0, Collections.emptyList());
            SlotProfile grant = requestProcessSlot(manager, 91L).get(30, TimeUnit.SECONDS);
            Assertions.assertNotNull(grant);
            awaitView(port, address.toString(), 2, 1, 1, Collections.singletonList(91L));

            delayed.run();
            WorkerProfile observed = manager.getRegisterWorker().get(address);
            log.info(
                    "Rejoined {} from {} to {}, after delayed heartbeat: {}, free slots: {}",
                    address,
                    old.getUuid(),
                    current.getUuid(),
                    observed.processSummary(),
                    observed.getUnassignedSlots().length);
            Assertions.assertEquals(
                    current.getUuid().toString(), observed.processSummary().get("workerId"));
            Assertions.assertEquals(1, observed.getUnassignedSlots().length);
            Assertions.assertArrayEquals(new SlotProfile[] {grant}, observed.getAssignedSlots());
            Assertions.assertFalse(observed.accepts(92L));
            manager.releaseResource(91L, grant).get(30, TimeUnit.SECONDS);
            awaitView(port, address.toString(), 2, 2, 0, Collections.emptyList());
            Assertions.assertTrue(manager.getRegisterWorker().get(address).accepts(92L));
            worker.shutdown();
            worker = null;
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> !manager.getRegisterWorker().containsKey(address));
            delayed.run();
            Assertions.assertFalse(manager.getRegisterWorker().containsKey(address));
        } finally {
            shutdown(worker);
            shutdown(master);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void lostSlotReplyReclaimsTheExactProcessGrant(boolean dynamic) throws Exception {
        verifyLostReply(dynamic, false);
    }

    @Test
    void lostConfirmationReplyReclaimsTheExactProcessGrant() throws Exception {
        verifyLostReply(false, true);
    }

    @Test
    void delayedGrantIsReturnedAfterTheRequesterCancels() throws Exception {
        String cluster = TestUtils.getClusterName("DelayedProcessGrant");
        int port = getAvailablePort();
        HeldSlotReply fault = new HeldSlotReply(false);
        HazelcastInstanceImpl master = null;
        HazelcastInstanceImpl worker = null;
        try {
            master =
                    SeaTunnelServerStarter.createMasterHazelcastInstance(
                            buildNodeConfig(cluster, port), fault);
            SeaTunnelConfig config = buildNodeConfig(cluster, getAvailablePort());
            config.getEngineConfig().setJobProcessLimit(1);
            config.getEngineConfig().getSlotServiceConfig().setSlotNum(1);
            worker = SeaTunnelServerStarter.createWorkerHazelcastInstance(config);
            Address address = worker.getCluster().getLocalMember().getAddress();
            awaitView(port, address.toString(), 1, 1, 0, Collections.emptyList());
            ResourceManager manager = slotManager(master);
            CompletableFuture<SlotProfile> request = requestProcessSlot(manager, 91L);
            fault.held.get(20, TimeUnit.SECONDS);
            SlotProfile old = fault.granted.get(20, TimeUnit.SECONDS);
            awaitView(port, address.toString(), 1, 0, 1, Collections.singletonList(91L));
            Assertions.assertTrue(request.cancel(false));
            fault.reply.complete(null);
            awaitView(port, address.toString(), 1, 1, 0, Collections.emptyList());
            SlotProfile replacement = requestProcessSlot(manager, 91L).get(20, TimeUnit.SECONDS);
            Assertions.assertEquals(old.getSlotID(), replacement.getSlotID());
            Assertions.assertNotEquals(old.getSequence(), replacement.getSequence());
            NodeEngineUtil.sendOperationToMemberNode(
                            master.node.getNodeEngine(),
                            new ReleaseSlotOperation(91L, old),
                            address)
                    .get(20, TimeUnit.SECONDS);
            Assertions.assertTrue(manager.slotActiveCheck(replacement));
            manager.releaseResource(91L, replacement).get(20, TimeUnit.SECONDS);
        } finally {
            fault.reply.completeExceptionally(new IllegalStateException("Test is closing"));
            shutdown(worker);
            shutdown(master);
        }
    }

    @Test
    void slotRequestThatArrivesAfterItsTimeoutIsReclaimed() throws Exception {
        String cluster = TestUtils.getClusterName("LateProcessSlotRequest");
        int port = getAvailablePort();
        DeferredSlotRequest fault = new DeferredSlotRequest();
        HazelcastInstanceImpl master = null;
        HazelcastInstanceImpl worker = null;
        try {
            master =
                    SeaTunnelServerStarter.createMasterHazelcastInstance(
                            buildNodeConfig(cluster, port), fault);
            worker = startSingleSlotProcessWorker(cluster);
            Address address = worker.getCluster().getLocalMember().getAddress();
            awaitView(port, address.toString(), 1, 1, 0, Collections.emptyList());

            ResourceManager manager = slotManager(master);
            CompletableFuture<SlotProfile> failed = requestProcessSlot(manager, 91L);
            RequestSlotOperation delayed = fault.request.get(20, TimeUnit.SECONDS);
            Assertions.assertThrows(
                    ExecutionException.class, () -> failed.get(20, TimeUnit.SECONDS));

            // The Worker sees the original request for the first time after the Master timed out.
            SlotProfile late =
                    NodeEngineUtil.<SlotAndWorkerProfile>sendOperationToMemberNode(
                                    master.node.getNodeEngine(), delayed, address)
                            .get(20, TimeUnit.SECONDS)
                            .getSlotProfile();
            Assertions.assertNotNull(late);
            Assertions.assertEquals(91L, late.getOwnerJobID());
            awaitProcessGrantReturned(worker, manager, late);
            awaitView(port, address.toString(), 1, 1, 0, Collections.emptyList());

            SlotProfile replacement = requestProcessSlot(manager, 91L).get(20, TimeUnit.SECONDS);
            Assertions.assertEquals(late.getSlotID(), replacement.getSlotID());
            Assertions.assertNotEquals(late.getSequence(), replacement.getSequence());
            NodeEngineUtil.sendOperationToMemberNode(
                            master.node.getNodeEngine(),
                            new ReleaseSlotOperation(91L, late),
                            address)
                    .get(20, TimeUnit.SECONDS);
            Assertions.assertTrue(isAssignedOnWorker(worker, replacement));
            Assertions.assertTrue(manager.slotActiveCheck(replacement));
            manager.releaseResource(91L, replacement).get(20, TimeUnit.SECONDS);
            awaitProcessGrantReturned(worker, manager, replacement);
        } finally {
            shutdown(worker);
            shutdown(master);
        }
    }

    @ParameterizedTest
    @EnumSource(ReleaseFault.class)
    void slotReleaseSurvivesMissingOrLateMessages(ReleaseFault outcome) throws Exception {
        String cluster = TestUtils.getClusterName("FaultedProcessSlotRelease" + outcome.name());
        int port = getAvailablePort();
        HeldSlotRelease fault = new HeldSlotRelease(outcome);
        HazelcastInstanceImpl master = null;
        HazelcastInstanceImpl worker = null;
        try {
            master =
                    SeaTunnelServerStarter.createMasterHazelcastInstance(
                            buildNodeConfig(cluster, port), fault);
            worker = startSingleSlotProcessWorker(cluster);
            Address address = worker.getCluster().getLocalMember().getAddress();
            awaitView(port, address.toString(), 1, 1, 0, Collections.emptyList());

            ResourceManager manager = slotManager(master);
            SlotProfile original = requestProcessSlot(manager, 91L).get(20, TimeUnit.SECONDS);
            awaitView(port, address.toString(), 1, 0, 1, Collections.singletonList(91L));
            CompletableFuture<Void> release = manager.releaseResource(91L, original);
            fault.firstRelease.get(20, TimeUnit.SECONDS);

            if (outcome != ReleaseFault.REQUEST_LOST) {
                // Reuse the fixed Slot while the Master is still waiting for the old reply.
                Assertions.assertFalse(release.isDone());
            } else {
                fault.reply.completeExceptionally(new TimeoutException("Release request lost"));
                Assertions.assertThrows(
                        ExecutionException.class, () -> release.get(20, TimeUnit.SECONDS));
                fault.retry.get(15, TimeUnit.SECONDS);
            }
            awaitProcessGrantReturned(worker, manager, original);
            awaitView(port, address.toString(), 1, 1, 0, Collections.emptyList());

            SlotProfile replacement = requestProcessSlot(manager, 91L).get(20, TimeUnit.SECONDS);
            Assertions.assertEquals(original.getSlotID(), replacement.getSlotID());
            Assertions.assertNotEquals(original.getSequence(), replacement.getSequence());
            if (outcome == ReleaseFault.REPLY_LOST) {
                fault.reply.completeExceptionally(new TimeoutException("Release reply lost"));
                Assertions.assertThrows(
                        ExecutionException.class, () -> release.get(20, TimeUnit.SECONDS));
            } else if (outcome == ReleaseFault.REPLY_DELAYED) {
                fault.reply.complete(null);
                release.get(20, TimeUnit.SECONDS);
                Assertions.assertTrue(
                        manager.slotActiveCheck(replacement),
                        "The delayed release reply must not overwrite the replacement's snapshot");
            }
            NodeEngineUtil.sendOperationToMemberNode(
                            master.node.getNodeEngine(),
                            new ReleaseSlotOperation(91L, original),
                            address)
                    .get(20, TimeUnit.SECONDS);
            awaitView(port, address.toString(), 1, 0, 1, Collections.singletonList(91L));
            Assertions.assertTrue(isAssignedOnWorker(worker, replacement));
            Assertions.assertTrue(manager.slotActiveCheck(replacement));
            manager.releaseResource(91L, replacement).get(20, TimeUnit.SECONDS);
            awaitProcessGrantReturned(worker, manager, replacement);
        } finally {
            fault.reply.completeExceptionally(new IllegalStateException("Test is closing"));
            shutdown(worker);
            shutdown(master);
        }
    }

    private static HazelcastInstanceImpl startSingleSlotProcessWorker(String cluster)
            throws IOException {
        SeaTunnelConfig config = buildNodeConfig(cluster, getAvailablePort());
        config.getEngineConfig().setJobProcessLimit(1);
        config.getEngineConfig().getSlotServiceConfig().setSlotNum(1);
        return SeaTunnelServerStarter.createWorkerHazelcastInstance(config);
    }

    private static void awaitProcessGrantReturned(
            HazelcastInstanceImpl worker, ResourceManager manager, SlotProfile slot) {
        Awaitility.await()
                .atMost(15, TimeUnit.SECONDS)
                .until(() -> !isAssignedOnWorker(worker, slot) && !manager.slotActiveCheck(slot));
    }

    private static boolean isAssignedOnWorker(HazelcastInstanceImpl worker, SlotProfile slot) {
        SeaTunnelServer server =
                worker.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
        return server.getSlotService().isSlotAssigned(slot.getSequence());
    }

    /** Fails the request at the caller and lets the test deliver the untouched operation later. */
    private static final class DeferredSlotRequest extends ResourceManagerFactory {
        private final CompletableFuture<RequestSlotOperation> request = new CompletableFuture<>();

        @Override
        public ResourceManager createResourceManager(NodeEngine node, EngineConfig config) {
            return new StandaloneResourceManager(node, config) {
                @Override
                protected <E> CompletableFuture<E> sendToMember(
                        Operation operation, Address address) {
                    if (operation instanceof RequestSlotOperation
                            && request.complete((RequestSlotOperation) operation)) {
                        CompletableFuture<E> failed = new CompletableFuture<>();
                        failed.completeExceptionally(
                                new TimeoutException("Slot request delayed in transit"));
                        return failed;
                    }
                    return super.sendToMember(operation, address);
                }
            };
        }
    }

    private enum ReleaseFault {
        REQUEST_LOST,
        REPLY_LOST,
        REPLY_DELAYED
    }

    /**
     * Drops the first release before delivery or withholds its reply after the Worker applies it.
     */
    private static final class HeldSlotRelease extends ResourceManagerFactory {
        private final ReleaseFault outcome;
        private final boolean pauseHeartbeats;
        private final AtomicBoolean intercepted = new AtomicBoolean();
        private final CompletableFuture<ReleaseSlotOperation> firstRelease =
                new CompletableFuture<>();
        private final CompletableFuture<Void> reply = new CompletableFuture<>();
        private final CompletableFuture<Void> retry = new CompletableFuture<>();

        private HeldSlotRelease(ReleaseFault outcome) {
            this(outcome, false);
        }

        private HeldSlotRelease(ReleaseFault outcome, boolean pauseHeartbeats) {
            this.outcome = outcome;
            this.pauseHeartbeats = pauseHeartbeats;
        }

        @Override
        public ResourceManager createResourceManager(NodeEngine node, EngineConfig config) {
            return new StandaloneResourceManager(node, config) {
                @Override
                public void heartbeat(WorkerProfile profile) {
                    if (!pauseHeartbeats || !intercepted.get()) {
                        super.heartbeat(profile);
                    }
                }

                @Override
                protected <E> CompletableFuture<E> sendToMember(
                        Operation operation, Address address) {
                    if (!(operation instanceof ReleaseSlotOperation)) {
                        return super.sendToMember(operation, address);
                    }
                    if (!intercepted.compareAndSet(false, true)) {
                        retry.complete(null);
                        return super.sendToMember(operation, address);
                    }
                    if (outcome == ReleaseFault.REQUEST_LOST) {
                        firstRelease.complete((ReleaseSlotOperation) operation);
                        return new CompletableFuture<>(reply.thenApply(ignored -> null));
                    }
                    return new CompletableFuture<>(
                            super.<E>sendToMember(operation, address)
                                    .thenCompose(
                                            value -> {
                                                firstRelease.complete(
                                                        (ReleaseSlotOperation) operation);
                                                return reply.thenApply(ignored -> value);
                                            }));
                }
            };
        }
    }

    private static void verifyLostReply(boolean dynamic, boolean confirmation) throws Exception {
        String cluster = TestUtils.getClusterName("LostProcessSlot" + dynamic + confirmation);
        int port = getAvailablePort();
        HeldSlotReply fault = new HeldSlotReply(confirmation);
        HazelcastInstanceImpl master = null;
        HazelcastInstanceImpl worker = null;
        try {
            master =
                    SeaTunnelServerStarter.createMasterHazelcastInstance(
                            buildNodeConfig(cluster, port), fault);
            SeaTunnelConfig config = buildNodeConfig(cluster, getAvailablePort());
            config.getEngineConfig().setJobProcessLimit(1);
            config.getEngineConfig().getSlotServiceConfig().setSlotNum(1);
            config.getEngineConfig().getSlotServiceConfig().setDynamicSlot(dynamic);
            worker = SeaTunnelServerStarter.createWorkerHazelcastInstance(config);
            Address address = worker.getCluster().getLocalMember().getAddress();
            awaitView(
                    port,
                    address.toString(),
                    dynamic ? 0 : 1,
                    dynamic ? 0 : 1,
                    0,
                    Collections.emptyList());
            ResourceManager manager = slotManager(master);
            CompletableFuture<SlotProfile> request = requestProcessSlot(manager, 91L);
            fault.held.get(25, TimeUnit.SECONDS);
            SlotProfile old = fault.granted.get(25, TimeUnit.SECONDS);
            awaitView(port, address.toString(), 1, 0, 1, Collections.singletonList(91L));
            SeaTunnelServer server =
                    worker.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
            // More than one Worker heartbeat must leave a still-pending grant alone.
            Awaitility.await()
                    .during(6, TimeUnit.SECONDS)
                    .atMost(10, TimeUnit.SECONDS)
                    .until(() -> server.getSlotService().isSlotAssigned(old.getSequence()));
            long start = System.nanoTime();
            fault.reply.completeExceptionally(
                    new TimeoutException("Reply lost after Worker applied it"));
            Assertions.assertThrows(
                    ExecutionException.class, () -> request.get(15, TimeUnit.SECONDS));
            Awaitility.await()
                    .atMost(15, TimeUnit.SECONDS)
                    .until(
                            () ->
                                    !server.getSlotService().isSlotAssigned(old.getSequence())
                                            && !manager.slotActiveCheck(old));
            log.info(
                    "Slot recovery dynamic={} confirmation={} elapsedMs={}",
                    dynamic,
                    confirmation,
                    TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start));

            SlotProfile replacement = requestProcessSlot(manager, 91L).get(25, TimeUnit.SECONDS);
            if (!dynamic) {
                Assertions.assertEquals(old.getSlotID(), replacement.getSlotID());
            }
            Assertions.assertNotEquals(old.getSequence(), replacement.getSequence());
            Assertions.assertFalse(
                    NodeEngineUtil.<Boolean>sendOperationToMemberNode(
                                    master.node.getNodeEngine(),
                                    new ConfirmSlotOperation(old),
                                    address)
                            .get(20, TimeUnit.SECONDS));
            NodeEngineUtil.sendOperationToMemberNode(
                            master.node.getNodeEngine(),
                            new ReleaseSlotOperation(91L, old),
                            address)
                    .get(20, TimeUnit.SECONDS);
            Assertions.assertTrue(
                    server.getSlotService().isSlotAssigned(replacement.getSequence()));
            Assertions.assertTrue(manager.slotActiveCheck(replacement));
            manager.releaseResource(91L, replacement).get(20, TimeUnit.SECONDS);
            Assertions.assertFalse(
                    server.getSlotService().isSlotAssigned(replacement.getSequence()));
        } finally {
            fault.reply.completeExceptionally(new IllegalStateException("Test is closing"));
            shutdown(worker);
            shutdown(master);
        }
    }

    @Test
    void unconfirmedSlotIsReclaimedAfterTheIssuingMasterLeaves() throws Exception {
        verifyUnclaimedSlotAfterTakeover(false);
    }

    @Test
    void confirmedSlotIsReclaimedIfMasterDiesBeforePublicationOrConsumption() throws Exception {
        verifyUnclaimedSlotAfterTakeover(true);
    }

    private void verifyUnclaimedSlotAfterTakeover(boolean confirmedBeforeCrash) throws Exception {
        String cluster =
                TestUtils.getClusterName("LostProcessSlotOnTakeover" + confirmedBeforeCrash);
        int port = getAvailablePort();
        int standbyPort = getAvailablePort();
        HeldSlotReply fault = new HeldSlotReply(false);
        HazelcastInstanceImpl master = null;
        HazelcastInstanceImpl standby = null;
        HazelcastInstanceImpl worker = null;
        try {
            master =
                    SeaTunnelServerStarter.createMasterHazelcastInstance(
                            buildNodeConfig(cluster, port), fault);
            standby =
                    SeaTunnelServerStarter.createMasterHazelcastInstance(
                            buildNodeConfig(cluster, standbyPort));
            SeaTunnelConfig config = buildNodeConfig(cluster, getAvailablePort());
            config.getEngineConfig().setJobProcessLimit(2);
            config.getEngineConfig().getSlotServiceConfig().setSlotNum(2);
            worker = SeaTunnelServerStarter.createWorkerHazelcastInstance(config);
            Address address = worker.getCluster().getLocalMember().getAddress();
            awaitView(port, address.toString(), 2, 2, 0, Collections.emptyList());
            ResourceManager original = slotManager(master);
            CompletableFuture<SlotProfile> request = requestProcessSlot(original, 91L);
            fault.held.get(20, TimeUnit.SECONDS);
            SlotProfile orphan = fault.granted.get(20, TimeUnit.SECONDS);
            if (confirmedBeforeCrash) {
                fault.reply.complete(null);
                Assertions.assertEquals(orphan, request.get(20, TimeUnit.SECONDS));
            } else {
                Assertions.assertFalse(request.isDone());
            }
            SlotProfile confirmed = requestProcessSlot(original, 92L).get(20, TimeUnit.SECONDS);
            SeaTunnelServer server =
                    worker.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
            Assertions.assertNotNull(server.getSlotService().getSlotContext(confirmed));
            Assertions.assertTrue(server.getSlotService().isSlotAssigned(orphan.getSequence()));
            Assertions.assertSame(master, waitAndFindActiveMaster(master, standby));
            long start = System.nanoTime();
            master.getLifecycleService().terminate();
            awaitCoordinatorActive(standby);
            ResourceManager promoted = slotManager(standby);
            Awaitility.await()
                    .atMost(20, TimeUnit.SECONDS)
                    .until(
                            () ->
                                    !server.getSlotService().isSlotAssigned(orphan.getSequence())
                                            && !promoted.slotActiveCheck(orphan)
                                            && promoted.slotActiveCheck(confirmed));
            Assertions.assertTrue(server.getSlotService().isSlotAssigned(confirmed.getSequence()));
            SlotProfile replacement = requestProcessSlot(promoted, 91L).get(20, TimeUnit.SECONDS);
            Assertions.assertEquals(orphan.getSlotID(), replacement.getSlotID());
            Assertions.assertNotEquals(orphan.getSequence(), replacement.getSequence());
            NodeEngineUtil.sendOperationToMemberNode(
                            standby.node.getNodeEngine(),
                            new ReleaseSlotOperation(91L, orphan),
                            address)
                    .get(20, TimeUnit.SECONDS);
            Assertions.assertTrue(
                    server.getSlotService().isSlotAssigned(replacement.getSequence()));
            log.info(
                    "Reclaimed a departed coordinator's unclaimed grant (confirmed={}) in {} ms",
                    confirmedBeforeCrash,
                    TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start));
            promoted.releaseResource(91L, replacement).get(20, TimeUnit.SECONDS);
            promoted.releaseResource(92L, confirmed).get(20, TimeUnit.SECONDS);
        } finally {
            fault.reply.completeExceptionally(new IllegalStateException("Test is closing"));
            shutdown(worker);
            shutdown(standby);
            shutdown(master);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void partialSlotBatchReturnsBothAcknowledgedAndUnacknowledgedGrants(boolean dynamic)
            throws Exception {
        String cluster = TestUtils.getClusterName("PartialProcessSlotBatch" + dynamic);
        int port = getAvailablePort();
        HeldSlotReply fault = new HeldSlotReply(false);
        HazelcastInstanceImpl master = null;
        HazelcastInstanceImpl worker = null;
        try {
            master =
                    SeaTunnelServerStarter.createMasterHazelcastInstance(
                            buildNodeConfig(cluster, port), fault);
            SeaTunnelConfig config = buildNodeConfig(cluster, getAvailablePort());
            config.getEngineConfig().setJobProcessLimit(1);
            config.getEngineConfig().getSlotServiceConfig().setSlotNum(2);
            config.getEngineConfig().getSlotServiceConfig().setDynamicSlot(dynamic);
            worker = SeaTunnelServerStarter.createWorkerHazelcastInstance(config);
            Address address = worker.getCluster().getLocalMember().getAddress();
            int emptySlots = dynamic ? 0 : 2;
            awaitView(port, address.toString(), emptySlots, emptySlots, 0, Collections.emptyList());

            ResourceManager manager = slotManager(master);
            List<ResourceProfile> demand = List.of(new ResourceProfile(), new ResourceProfile());
            CompletableFuture<List<SlotProfile>> batch =
                    manager.applyResources(
                            91L, demand, Collections.emptyMap(), slotTestRun(91L), null);
            fault.held.get(20, TimeUnit.SECONDS);
            SlotProfile unacknowledged = fault.granted.get(20, TimeUnit.SECONDS);
            awaitView(port, address.toString(), 2, 0, 2, Collections.singletonList(91L));
            fault.otherConfirmed.get(20, TimeUnit.SECONDS);
            SlotProfile acknowledged =
                    manager.getAssignedSlots(Collections.emptyMap()).stream()
                            .filter(slot -> !slot.equals(unacknowledged))
                            .findFirst()
                            .orElseThrow();
            Assertions.assertNotEquals(unacknowledged.getSequence(), acknowledged.getSequence());
            Assertions.assertFalse(batch.isDone());

            fault.reply.completeExceptionally(
                    new TimeoutException("One reply in the slot batch was lost"));
            Assertions.assertThrows(
                    ExecutionException.class, () -> batch.get(20, TimeUnit.SECONDS));
            awaitProcessGrantReturned(worker, manager, acknowledged);
            awaitProcessGrantReturned(worker, manager, unacknowledged);
            awaitView(port, address.toString(), emptySlots, emptySlots, 0, Collections.emptyList());

            List<SlotProfile> replacements =
                    manager.applyResources(
                                    91L, demand, Collections.emptyMap(), slotTestRun(91L), null)
                            .get(20, TimeUnit.SECONDS);
            Assertions.assertEquals(2, replacements.size());
            for (SlotProfile old : List.of(acknowledged, unacknowledged)) {
                NodeEngineUtil.sendOperationToMemberNode(
                                master.node.getNodeEngine(),
                                new ReleaseSlotOperation(91L, old),
                                address)
                        .get(20, TimeUnit.SECONDS);
            }
            for (SlotProfile replacement : replacements) {
                Assertions.assertTrue(isAssignedOnWorker(worker, replacement));
                Assertions.assertTrue(manager.slotActiveCheck(replacement));
                Assertions.assertNotEquals(acknowledged.getSequence(), replacement.getSequence());
                Assertions.assertNotEquals(unacknowledged.getSequence(), replacement.getSequence());
            }
            manager.releaseResources(91L, replacements).get(20, TimeUnit.SECONDS);
            awaitView(port, address.toString(), emptySlots, emptySlots, 0, Collections.emptyList());
        } finally {
            fault.reply.completeExceptionally(new IllegalStateException("Test is closing"));
            shutdown(worker);
            shutdown(master);
        }
    }

    @ParameterizedTest
    @EnumSource(
            value = ReleaseFault.class,
            names = {"REQUEST_LOST", "REPLY_LOST"})
    void inheritedProcessSlotReleaseSurvivesLossAfterMasterSwitch(ReleaseFault outcome)
            throws Exception {
        String cluster = TestUtils.getClusterName("LostInheritedSlotRelease" + outcome.name());
        int port = getAvailablePort();
        int standbyPort = getAvailablePort();
        HeldSlotRelease fault = new HeldSlotRelease(outcome);
        HazelcastInstanceImpl master = null;
        HazelcastInstanceImpl standby = null;
        HazelcastInstanceImpl worker = null;
        try {
            master =
                    SeaTunnelServerStarter.createMasterHazelcastInstance(
                            buildNodeConfig(cluster, port));
            standby =
                    SeaTunnelServerStarter.createMasterHazelcastInstance(
                            buildNodeConfig(cluster, standbyPort), fault);
            worker = startSingleSlotProcessWorker(cluster);
            Address address = worker.getCluster().getLocalMember().getAddress();
            awaitView(port, address.toString(), 1, 1, 0, Collections.emptyList());
            SlotProfile inherited =
                    requestProcessSlot(slotManager(master), 91L).get(20, TimeUnit.SECONDS);
            SeaTunnelServer workerServer =
                    worker.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
            Assertions.assertNotNull(workerServer.getSlotService().getSlotContext(inherited));
            awaitView(port, address.toString(), 1, 0, 1, Collections.singletonList(91L));
            Assertions.assertSame(master, waitAndFindActiveMaster(master, standby));

            master.getLifecycleService().terminate();
            awaitCoordinatorActive(standby);
            ResourceManager promoted = slotManager(standby);
            awaitView(standbyPort, address.toString(), 1, 0, 1, Collections.singletonList(91L));
            Assertions.assertTrue(isAssignedOnWorker(worker, inherited));
            Assertions.assertTrue(promoted.slotActiveCheck(inherited));
            // The surviving allocation belongs to the old request namespace. Replaying confirmation
            // from the new Master cannot make it a new grant.
            Assertions.assertFalse(
                    NodeEngineUtil.<Boolean>sendOperationToMemberNode(
                                    standby.node.getNodeEngine(),
                                    new ConfirmSlotOperation(inherited),
                                    address)
                            .get(20, TimeUnit.SECONDS));

            CompletableFuture<Void> release = promoted.releaseResource(91L, inherited);
            fault.firstRelease.get(20, TimeUnit.SECONDS);
            if (outcome == ReleaseFault.REQUEST_LOST) {
                fault.reply.completeExceptionally(
                        new TimeoutException("Promoted Master's release request lost"));
                Assertions.assertThrows(
                        ExecutionException.class, () -> release.get(20, TimeUnit.SECONDS));
                fault.retry.get(15, TimeUnit.SECONDS);
            } else {
                // The old grant is gone on the Worker. The promoted Master will learn that from
                // heartbeat and can reuse the slot while the original release is still in flight.
                Assertions.assertFalse(release.isDone());
            }
            awaitProcessGrantReturned(worker, promoted, inherited);

            SlotProfile replacement = requestProcessSlot(promoted, 91L).get(20, TimeUnit.SECONDS);
            Assertions.assertEquals(inherited.getSlotID(), replacement.getSlotID());
            Assertions.assertNotEquals(inherited.getSequence(), replacement.getSequence());
            if (outcome == ReleaseFault.REPLY_LOST) {
                fault.reply.completeExceptionally(
                        new TimeoutException("Promoted Master's release reply lost"));
                Assertions.assertThrows(
                        ExecutionException.class, () -> release.get(20, TimeUnit.SECONDS));
                fault.retry.get(15, TimeUnit.SECONDS);
            }
            NodeEngineUtil.sendOperationToMemberNode(
                            standby.node.getNodeEngine(),
                            new ReleaseSlotOperation(91L, inherited),
                            address)
                    .get(20, TimeUnit.SECONDS);
            Assertions.assertTrue(isAssignedOnWorker(worker, replacement));
            Assertions.assertTrue(promoted.slotActiveCheck(replacement));
            promoted.releaseResource(91L, replacement).get(20, TimeUnit.SECONDS);
            awaitProcessGrantReturned(worker, promoted, replacement);
        } finally {
            fault.reply.completeExceptionally(new IllegalStateException("Test is closing"));
            shutdown(worker);
            shutdown(standby);
            shutdown(master);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void inheritedSlotReleaseSurvivesTwoMasterSwitches(boolean timeoutBeforeSecondSwitch)
            throws Exception {
        String cluster =
                TestUtils.getClusterName(
                        "SlotReleaseAcrossTwoSwitches" + timeoutBeforeSecondSwitch);
        int firstPort = getAvailablePort();
        int secondPort = getAvailablePort();
        int thirdPort = getAvailablePort();
        HeldSlotRelease fault = new HeldSlotRelease(ReleaseFault.REQUEST_LOST, true);
        HazelcastInstanceImpl first = null;
        HazelcastInstanceImpl second = null;
        HazelcastInstanceImpl third = null;
        HazelcastInstanceImpl worker = null;
        try {
            first =
                    SeaTunnelServerStarter.createMasterHazelcastInstance(
                            buildNodeConfig(cluster, firstPort));
            second =
                    SeaTunnelServerStarter.createMasterHazelcastInstance(
                            buildNodeConfig(cluster, secondPort), fault);
            third =
                    SeaTunnelServerStarter.createMasterHazelcastInstance(
                            buildNodeConfig(cluster, thirdPort));
            worker = startSingleSlotProcessWorker(cluster);
            Address address = worker.getCluster().getLocalMember().getAddress();
            awaitView(firstPort, address.toString(), 1, 1, 0, Collections.emptyList());
            SlotProfile inherited =
                    requestProcessSlot(slotManager(first), 91L).get(20, TimeUnit.SECONDS);
            SeaTunnelServer workerServer =
                    worker.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
            // Mark the grant as consumed, as deployment would. Provisional expiry cannot reclaim
            // it.
            Assertions.assertNotNull(workerServer.getSlotService().getSlotContext(inherited));
            awaitView(firstPort, address.toString(), 1, 0, 1, Collections.singletonList(91L));
            awaitCoordinatorActive(first);
            Assertions.assertFalse(isCoordinatorActive(second));
            Assertions.assertFalse(isCoordinatorActive(third));

            first.getLifecycleService().terminate();
            awaitCoordinatorActive(second);
            ResourceManager promoted = slotManager(second);
            awaitView(secondPort, address.toString(), 1, 0, 1, Collections.singletonList(91L));
            Assertions.assertTrue(promoted.slotActiveCheck(inherited));

            CompletableFuture<Void> release = promoted.releaseResource(91L, inherited);
            ReleaseSlotOperation delayed = fault.firstRelease.get(20, TimeUnit.SECONDS);
            if (timeoutBeforeSecondSwitch) {
                fault.reply.completeExceptionally(
                        new TimeoutException("Second Master's release was lost"));
                Assertions.assertThrows(
                        ExecutionException.class, () -> release.get(20, TimeUnit.SECONDS));
            } else {
                Assertions.assertFalse(release.isDone());
            }
            Assertions.assertFalse(fault.retry.isDone());
            Assertions.assertTrue(isAssignedOnWorker(worker, inherited));

            second.getLifecycleService().terminate();
            awaitCoordinatorActive(third);
            ResourceManager survivor = slotManager(third);
            awaitProcessGrantReturned(worker, survivor, inherited);
            awaitView(thirdPort, address.toString(), 1, 1, 0, Collections.emptyList());

            SlotProfile replacement = requestProcessSlot(survivor, 91L).get(20, TimeUnit.SECONDS);
            Assertions.assertEquals(inherited.getSlotID(), replacement.getSlotID());
            Assertions.assertNotEquals(inherited.getSequence(), replacement.getSequence());
            NodeEngineUtil.sendOperationToMemberNode(third.node.getNodeEngine(), delayed, address)
                    .get(20, TimeUnit.SECONDS);
            Assertions.assertTrue(isAssignedOnWorker(worker, replacement));
            Assertions.assertTrue(survivor.slotActiveCheck(replacement));
            survivor.releaseResource(91L, replacement).get(20, TimeUnit.SECONDS);
            awaitProcessGrantReturned(worker, survivor, replacement);
        } finally {
            fault.reply.completeExceptionally(new IllegalStateException("Test is closing"));
            shutdown(worker);
            shutdown(third);
            shutdown(second);
            shutdown(first);
        }
    }

    /**
     * Slot-only fixtures have no submitted job. Keep the same synthetic run across retries and
     * Master changes, while distinct jobs on one Worker have distinct owners.
     */
    private static JobRunIdentity slotTestRun(long jobId) {
        return new JobRunIdentity(1L, new UUID(0L, jobId));
    }

    private static CompletableFuture<SlotProfile> requestProcessSlot(
            ResourceManager manager, long jobId) {
        return manager.applyResource(
                jobId, new ResourceProfile(), Collections.emptyMap(), slotTestRun(jobId));
    }

    private static ResourceManager slotManager(HazelcastInstanceImpl node) {
        SeaTunnelServer server = node.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
        return server.getCoordinatorService().getResourceManager();
    }

    /** The Worker performs the real RPC; the test withholds just its first successful reply. */
    private static final class HeldSlotReply extends ResourceManagerFactory {
        private final boolean confirmation;
        private final CompletableFuture<SlotProfile> granted = new CompletableFuture<>();
        private final CompletableFuture<Void> held = new CompletableFuture<>();
        private final CompletableFuture<Void> otherConfirmed = new CompletableFuture<>();
        private final CompletableFuture<Void> reply = new CompletableFuture<>();

        HeldSlotReply(boolean confirmation) {
            this.confirmation = confirmation;
        }

        @Override
        public ResourceManager createResourceManager(NodeEngine node, EngineConfig config) {
            return new StandaloneResourceManager(node, config) {
                @Override
                protected <E> CompletableFuture<E> sendToMember(
                        Operation operation, Address address) {
                    CompletableFuture<E> response = super.sendToMember(operation, address);
                    if (operation instanceof RequestSlotOperation && !granted.isDone()) {
                        return new CompletableFuture<>(
                                response.thenCompose(
                                        value -> {
                                            SlotProfile slot =
                                                    ((SlotAndWorkerProfile) value).getSlotProfile();
                                            if (slot != null
                                                    && granted.complete(slot)
                                                    && !confirmation) {
                                                held.complete(null);
                                                return reply.thenApply(ignored -> value);
                                            }
                                            return CompletableFuture.completedFuture(value);
                                        }));
                    }
                    if (!confirmation && operation instanceof ConfirmSlotOperation) {
                        return response.whenComplete(
                                (value, error) -> {
                                    if (Boolean.TRUE.equals(value)) {
                                        otherConfirmed.complete(null);
                                    }
                                });
                    }
                    if (confirmation
                            && operation instanceof ConfirmSlotOperation
                            && !held.isDone()) {
                        return new CompletableFuture<>(
                                response.thenCompose(
                                        value -> {
                                            if (Boolean.TRUE.equals(value) && held.complete(null)) {
                                                return reply.thenApply(ignored -> value);
                                            }
                                            return CompletableFuture.completedFuture(value);
                                        }));
                    }
                    return response;
                }
            };
        }
    }

    /**
     * Exercise the process allocation wire type across real members. A worker with an unused fixed
     * slot must reject a second job until the first unused JVM reservation is rolled back.
     */
    @Test
    public void processAdmissionTravelsWithSlotRepliesAndWorkerSnapshots() throws Exception {
        String cluster = TestUtils.getClusterName("ProcessWorkerResources");
        int port = getAvailablePort();
        HazelcastInstanceImpl master = null;
        HazelcastInstanceImpl worker = null;
        try {
            master =
                    SeaTunnelServerStarter.createMasterHazelcastInstance(
                            buildNodeConfig(cluster, port));
            awaitJetty(port);
            SeaTunnelConfig config = buildNodeConfig(cluster, getAvailablePort());
            config.getEngineConfig().setJobProcessLimit(1);
            config.getEngineConfig().getSlotServiceConfig().setSlotNum(2);
            worker = SeaTunnelServerStarter.createWorkerHazelcastInstance(config);
            String address = worker.getCluster().getLocalMember().getAddress().toString();
            awaitView(port, address, 2, 2, 0, Collections.emptyList());
            ResourceManager manager = slotManager(master);
            SlotProfile first = requestProcessSlot(manager, 91L).get(30, TimeUnit.SECONDS);
            Assertions.assertNotNull(first);
            String requestId = SlotRequestId.fromAllocation(first.getSequence());
            Assertions.assertNotNull(requestId);
            SlotAndWorkerProfile replay =
                    NodeEngineUtil.<SlotAndWorkerProfile>sendOperationToMemberNode(
                                    master.node.getNodeEngine(),
                                    new RequestSlotOperation(
                                            91L,
                                            new ResourceProfile(),
                                            requestId,
                                            slotTestRun(91L)),
                                    worker.getCluster().getLocalMember().getAddress())
                            .get(30, TimeUnit.SECONDS);
            Assertions.assertEquals(first, replay.getSlotProfile());
            Assertions.assertTrue(replay.getWorkerProfile().accepts(91L));
            Assertions.assertFalse(replay.getWorkerProfile().accepts(92L));
            SeaTunnelServer server =
                    worker.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
            Assertions.assertNull(
                    server.getSlotService()
                            .requestSlot(92L, new ResourceProfile(), null, slotTestRun(92L))
                            .getSlotProfile());
            awaitView(port, address, 2, 1, 1, Collections.singletonList(91L));
            JsonObject admission = processAdmission(port);
            Assertions.assertEquals("job-process-limit", admission.get("reason").asString());
            // Occupy the other fixed slot so that the next grant must reuse the first slot ID.
            SlotAndWorkerProfile sibling =
                    server.getSlotService()
                            .requestSlot(91L, new ResourceProfile(), null, slotTestRun(91L));
            Assertions.assertNotNull(sibling.getSlotProfile());
            manager.releaseResource(91L, first).get(30, TimeUnit.SECONDS);
            SlotAndWorkerProfile replacement =
                    server.getSlotService()
                            .requestSlot(91L, new ResourceProfile(), null, slotTestRun(91L));
            Assertions.assertNotNull(replacement.getSlotProfile());
            Assertions.assertEquals(first.getSlotID(), replacement.getSlotProfile().getSlotID());
            Assertions.assertNotEquals(
                    first.getSequence(), replacement.getSlotProfile().getSequence());
            Assertions.assertThrows(
                    WrongTargetSlotException.class,
                    () -> server.getSlotService().releaseSlot(91L, first));
            server.getSlotService().releaseSlot(91L, sibling.getSlotProfile());
            Assertions.assertFalse(server.getSlotService().getWorkerProfile().accepts(92L));
            server.getSlotService().releaseSlot(91L, replacement.getSlotProfile());
            Assertions.assertTrue(server.getSlotService().getWorkerProfile().accepts(92L));
            awaitView(port, address, 2, 2, 0, Collections.emptyList());
        } finally {
            shutdown(worker);
            shutdown(master);
        }
    }

    /** Model a lost release by leaving the first grant live while the master publishes another. */
    @Test
    public void sameWorkerReassignmentRevokesOldProcessLease() throws Exception {
        String cluster = TestUtils.getClusterName("ProcessLeaseReassignment");
        int port = getAvailablePort();
        SeaTunnelConfig masterConfig = buildNodeConfig(cluster, port);
        SeaTunnelConfig workerConfig = buildNodeConfig(cluster, getAvailablePort());
        workerConfig.getEngineConfig().setJobProcessLimit(1);
        workerConfig.getEngineConfig().getSlotServiceConfig().setSlotNum(4);
        HazelcastInstanceImpl master =
                SeaTunnelServerStarter.createMasterHazelcastInstance(masterConfig);
        HazelcastInstanceImpl worker = null;
        SeaTunnelClient client = null;
        try {
            worker = SeaTunnelServerStarter.createWorkerHazelcastInstance(workerConfig);
            Address address = worker.getCluster().getLocalMember().getAddress();
            awaitView(port, address.toString(), 4, 4, 0, Collections.emptyList());
            Common.setDeployMode(DeployMode.CLUSTER);
            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(cluster);
            client = new SeaTunnelClient(clientConfig);
            ClientJobProxy job = submitJob(client, masterConfig, new JobConfig(), HOLDER_CONF);
            awaitJobStatus(job, JobStatus.RUNNING);
            long jobId = job.getJobId();
            SeaTunnelServer server =
                    master.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
            JobMaster owner = server.getCoordinatorService().getJobMaster(jobId);
            SubPlan pipeline = owner.getPhysicalPlan().getPipelineList().get(0);
            TaskGroupLocation group =
                    pipeline.getPhysicalVertexList().get(0).getTaskGroupLocation();
            SlotProfile old = owner.getOwnedSlotProfiles(group);
            List<ProcessHandle> children =
                    ProcessHandle.current()
                            .children()
                            .filter(
                                    p ->
                                            p.info()
                                                    .command()
                                                    .equals(
                                                            ProcessHandle.current()
                                                                    .info()
                                                                    .command()))
                            .collect(java.util.stream.Collectors.toList());
            Assertions.assertEquals(1, children.size());
            ProcessHandle child = children.get(0);
            SlotProfile next =
                    server.getCoordinatorService()
                            .getResourceManager()
                            .applyResource(
                                    jobId,
                                    new ResourceProfile(),
                                    Collections.emptyMap(),
                                    owner.getRunIdentity())
                            .get(30, TimeUnit.SECONDS);
            Assertions.assertEquals(old.getWorker(), next.getWorker());
            Assertions.assertNotEquals(old.getSequence(), next.getSequence());
            Map<TaskGroupLocation, SlotProfile> assignments = new LinkedHashMap<>();
            pipeline.getCoordinatorVertexList()
                    .forEach(
                            v ->
                                    assignments.put(
                                            v.getTaskGroupLocation(),
                                            owner.getOwnedSlotProfiles(v.getTaskGroupLocation())));
            pipeline.getPhysicalVertexList()
                    .forEach(
                            v ->
                                    assignments.put(
                                            v.getTaskGroupLocation(),
                                            owner.getOwnedSlotProfiles(v.getTaskGroupLocation())));
            assignments.put(group, next);
            Assertions.assertTrue(child.isAlive());
            owner.setOwnedSlotProfiles(pipeline.getPipelineLocation(), assignments);
            Assertions.assertEquals(
                    next.getSequence(), owner.getOwnedSlotProfiles(group).getSequence());
            log.info(
                    "Reassigned {} on {} from {} to {}, prior child {}",
                    group,
                    address,
                    old.getSequence(),
                    next.getSequence(),
                    child.pid());
            // Even an unresponsive child has a 15 s hard lease bound.
            Awaitility.await()
                    .atMost(20, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertFalse(
                                            child.isAlive(),
                                            "Old child still running after reassignment"));
        } finally {
            if (client != null) {
                client.close();
            }
            shutdown(worker);
            shutdown(master);
        }
    }

    /** Make the reserve unsatisfiable without putting the build machine under memory pressure. */
    @Test
    public void memoryPressureRejectsFreeSlotsUntilAnotherWorkerJoins() throws Exception {
        String cluster = TestUtils.getClusterName("MemoryAdmission");
        int port = getAvailablePort();
        SeaTunnelConfig masterConfig = buildNodeConfig(cluster, port);
        HazelcastInstanceImpl master =
                SeaTunnelServerStarter.createMasterHazelcastInstance(masterConfig);
        HazelcastInstanceImpl blocked = null;
        HazelcastInstanceImpl healthy = null;
        SeaTunnelClient client = null;
        try {
            SeaTunnelConfig config = buildNodeConfig(cluster, getAvailablePort());
            config.getEngineConfig().setJobProcessLimit(2);
            config.getEngineConfig().getSlotServiceConfig().setSlotNum(2);
            config.getEngineConfig().setWorkerLoadEnabled(true);
            config.getEngineConfig().setWorkerLoadMinAvailableMemoryMb(Integer.MAX_VALUE);
            blocked = SeaTunnelServerStarter.createWorkerHazelcastInstance(config);
            String address = blocked.getCluster().getLocalMember().getAddress().toString();
            awaitView(port, address, 2, 2, 0, Collections.emptyList());
            Awaitility.await()
                    .atMost(SNAPSHOT_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            "minimum available memory",
                                            processAdmission(port).get("reason").asString()));

            /*
             * Model a Master with stale load data. Its identity must still be valid so that
             * admission, rather than issuer validation, rejects the request on the Worker.
             */
            String requestId =
                    SlotRequestId.namespace(master.getCluster().getLocalMember().getUuid())
                            + UUID.randomUUID()
                            + ":0";
            SlotAndWorkerProfile refused =
                    NodeEngineUtil.<SlotAndWorkerProfile>sendOperationToMemberNode(
                                    master.node.getNodeEngine(),
                                    new RequestSlotOperation(
                                            91L,
                                            new ResourceProfile(),
                                            requestId,
                                            slotTestRun(91L)),
                                    blocked.getCluster().getLocalMember().getAddress())
                            .get(30, TimeUnit.SECONDS);
            Assertions.assertNull(refused.getSlotProfile());
            Assertions.assertFalse(refused.getWorkerProfile().accepts(91L));
            Map<String, String> summary = refused.getWorkerProfile().processSummary();
            Assertions.assertEquals("0", summary.get("reserved"));
            Assertions.assertEquals("0", summary.get("available"));
            Assertions.assertEquals("1", summary.get("rejected"));

            Common.setDeployMode(DeployMode.CLUSTER);
            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(cluster);
            client = new SeaTunnelClient(clientConfig);
            ClientJobProxy job = submitJob(client, masterConfig, new JobConfig(), HOLDER_CONF);
            awaitJobStatus(job, JobStatus.PENDING);
            awaitView(port, address, 2, 2, 0, Collections.emptyList());

            SeaTunnelConfig replacement = buildNodeConfig(cluster, getAvailablePort());
            replacement.getEngineConfig().setJobProcessLimit(1);
            replacement.getEngineConfig().getSlotServiceConfig().setSlotNum(2);
            healthy = SeaTunnelServerStarter.createWorkerHazelcastInstance(replacement);
            String target = healthy.getCluster().getLocalMember().getAddress().toString();
            awaitJobStatus(job, JobStatus.RUNNING);
            Awaitility.await()
                    .atMost(SNAPSHOT_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                WorkerResourceView view = fetchView(port);
                                Assertions.assertTrue(view.available);
                                Assertions.assertEquals(2, view.workers.size());
                                WorkerView pressured =
                                        view.workers.stream()
                                                .filter(w -> address.equals(w.address))
                                                .findFirst()
                                                .orElse(null);
                                WorkerView owner =
                                        view.workers.stream()
                                                .filter(w -> target.equals(w.address))
                                                .findFirst()
                                                .orElse(null);
                                Assertions.assertNotNull(pressured);
                                Assertions.assertNotNull(owner);
                                Assertions.assertEquals(2, pressured.freeSlots);
                                Assertions.assertTrue(pressured.runningJobIds.isEmpty());
                                Assertions.assertEquals(2, owner.usedSlots);
                                Assertions.assertEquals(
                                        Collections.singletonList(job.getJobId()),
                                        owner.runningJobIds);
                            });
            cancelJobWithDeadline(job);
            awaitJobStatus(job, JobStatus.CANCELED);
        } finally {
            if (client != null) {
                client.close();
            }
            shutdown(healthy);
            shutdown(blocked);
            shutdown(master);
        }
    }

    private static JsonObject processAdmission(int port) throws IOException {
        return Json.parse(httpGet(port, RestConstant.REST_URL_WORKER_RESOURCES).body)
                .asObject()
                .get("workers")
                .asArray()
                .get(0)
                .asObject()
                .get("processAdmission")
                .asObject();
    }

    /** A burst must be limited by job JVMs even when all eight jobs would fit in slots. */
    @Test
    public void concurrentJobsRecycleProcessCapacityAfterPendingAndRunningCancellation()
            throws Exception {
        String cluster = TestUtils.getClusterName("ProcessAdmissionBurst");
        int port = getAvailablePort();
        SeaTunnelConfig masterConfig = buildNodeConfig(cluster, port);
        SeaTunnelConfig workerConfig = buildNodeConfig(cluster, getAvailablePort());
        workerConfig.getEngineConfig().setJobProcessLimit(1);
        workerConfig.getEngineConfig().getSlotServiceConfig().setSlotNum(16);
        HazelcastInstanceImpl master =
                SeaTunnelServerStarter.createMasterHazelcastInstance(masterConfig);
        HazelcastInstanceImpl worker = null;
        SeaTunnelClient client = null;
        ExecutorService pool = Executors.newFixedThreadPool(8);
        HazelcastInstanceImpl standby = null;
        try {
            int standbyPort = getAvailablePort();
            standby =
                    SeaTunnelServerStarter.createMasterHazelcastInstance(
                            buildNodeConfig(cluster, standbyPort));
            awaitJetty(standbyPort);
            worker = SeaTunnelServerStarter.createWorkerHazelcastInstance(workerConfig);
            String address = worker.getCluster().getLocalMember().getAddress().toString();
            SeaTunnelServer server =
                    worker.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
            awaitView(port, address, 16, 16, 0, Collections.emptyList());
            Common.setDeployMode(DeployMode.CLUSTER);
            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(cluster);
            client = new SeaTunnelClient(clientConfig);

            CountDownLatch ready = new CountDownLatch(8);
            CountDownLatch start = new CountDownLatch(1);
            List<Future<ClientJobProxy>> submissions = new ArrayList<>();
            for (int i = 0; i < 8; i++) {
                JobConfig job = new JobConfig();
                job.setName(cluster + "-" + i);
                ClientJobExecutionEnvironment env =
                        client.createExecutionContext(
                                TestUtils.getResource(HOLDER_CONF), job, masterConfig);
                submissions.add(
                        pool.submit(
                                () -> {
                                    ready.countDown();
                                    start.await();
                                    return env.execute();
                                }));
            }
            Assertions.assertTrue(ready.await(30, TimeUnit.SECONDS));
            start.countDown();
            List<ClientJobProxy> jobs = new ArrayList<>();
            for (Future<ClientJobProxy> submission : submissions) {
                jobs.add(submission.get(60, TimeUnit.SECONDS));
            }
            Assertions.assertEquals(
                    8, jobs.stream().map(ClientJobProxy::getJobId).distinct().count());
            ClientJobProxy holder = awaitSingleProcessOwner(jobs, port, address);
            assertOnlyOneProcessReserved(server);
            jobs.remove(holder);
            // Cancel all but one waiter. No cancellation may free the live job's process.
            while (jobs.size() > 1) {
                ClientJobProxy waiter = jobs.remove(0);
                cancelJobWithDeadline(waiter);
                awaitJobStatus(waiter, JobStatus.CANCELED);
            }
            Assertions.assertEquals(JobStatus.RUNNING, holder.getJobStatus());
            Assertions.assertEquals(JobStatus.PENDING, jobs.get(0).getJobStatus());
            Assertions.assertTrue(
                    server.getSlotService().getWorkerProfile().accepts(holder.getJobId()));
            Assertions.assertFalse(
                    server.getSlotService().getWorkerProfile().accepts(jobs.get(0).getJobId()));

            // The new coordinator must recover both the owner and the waiter, without a resubmit.
            Assertions.assertSame(master, waitAndFindActiveMaster(master, standby));
            master.getLifecycleService().terminate();
            awaitCoordinatorActive(standby);
            awaitJobStatus(holder, JobStatus.RUNNING);
            awaitJobStatus(jobs.get(0), JobStatus.PENDING);
            awaitView(
                    standbyPort, address, 16, 14, 2, Collections.singletonList(holder.getJobId()));
            cancelJobWithDeadline(holder);
            awaitJobStatus(holder, JobStatus.CANCELED);
            ClientJobProxy promoted = awaitSingleProcessOwner(jobs, standbyPort, address);
            assertOnlyOneProcessReserved(server);
            cancelJobWithDeadline(promoted);
            awaitJobStatus(promoted, JobStatus.CANCELED);
            awaitView(standbyPort, address, 16, 16, 0, Collections.emptyList());
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                Map<String, String> summary =
                                        server.getSlotService().getWorkerProfile().processSummary();
                                Assertions.assertEquals("0", summary.get("reserved"));
                                Assertions.assertEquals("1", summary.get("available"));
                            });
        } finally {
            pool.shutdownNow();
            if (client != null) {
                client.close();
            }
            shutdown(worker);
            shutdown(standby);
            shutdown(master);
        }
    }

    private static void assertOnlyOneProcessReserved(SeaTunnelServer server) {
        Map<String, String> summary = server.getSlotService().getWorkerProfile().processSummary();
        Assertions.assertEquals("1", summary.get("reserved"));
        Assertions.assertEquals("0", summary.get("available"));
    }

    private static ClientJobProxy awaitSingleProcessOwner(
            List<ClientJobProxy> jobs, int port, String address) {
        ClientJobProxy owner =
                Awaitility.await()
                        .atMost(JOB_STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                        .until(
                                () -> {
                                    ClientJobProxy running = null;
                                    for (ClientJobProxy job : jobs) {
                                        JobStatus status = job.getJobStatus();
                                        if (status == JobStatus.RUNNING && running == null) {
                                            running = job;
                                        } else if (status != JobStatus.PENDING) {
                                            return null;
                                        }
                                    }
                                    return running;
                                },
                                Objects::nonNull);
        // Both task groups share one child, and waiters must own no partial allocations.
        awaitView(port, address, 16, 14, 2, Collections.singletonList(owner.getJobId()));
        return owner;
    }

    @Test
    public void testWorkerResourceSnapshotFollowsSlotsAndMasterSwitch() throws Exception {
        String testCaseName = "testWorkerResourceSnapshotFollowsSlotsAndMasterSwitch";
        String clusterName = TestUtils.getClusterName("WorkerResourceSnapshotRestIT");
        long testStart = System.currentTimeMillis() - TimeUnit.SECONDS.toMillis(5);

        HazelcastInstanceImpl masterNode1 = null;
        HazelcastInstanceImpl masterNode2 = null;
        HazelcastInstanceImpl workerNode = null;
        SeaTunnelClient engineClient = null;
        FailoverProbe probe = null;

        int master1HttpPort = getAvailablePort();
        int master2HttpPort = getAvailablePort();
        int workerHttpPort = getAvailablePort();

        try {
            SeaTunnelConfig masterNode1Config = buildNodeConfig(clusterName, master1HttpPort);
            SeaTunnelConfig masterNode2Config = buildNodeConfig(clusterName, master2HttpPort);
            SeaTunnelConfig workerNodeConfig = buildNodeConfig(clusterName, workerHttpPort);
            workerNodeConfig.getEngineConfig().getSlotServiceConfig().setSlotNum(FIXED_SLOT_NUM);

            masterNode1 = SeaTunnelServerStarter.createMasterHazelcastInstance(masterNode1Config);
            masterNode2 = SeaTunnelServerStarter.createMasterHazelcastInstance(masterNode2Config);
            workerNode = SeaTunnelServerStarter.createWorkerHazelcastInstance(workerNodeConfig);

            HazelcastInstanceImpl finalWorkerNode = workerNode;
            Awaitility.await()
                    .atMost(CLUSTER_READY_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            3,
                                            finalWorkerNode.getCluster().getMembers().size(),
                                            "two masters and one worker must form one cluster"));

            awaitJetty(master1HttpPort);
            awaitJetty(master2HttpPort);
            awaitJetty(workerHttpPort);

            Common.setDeployMode(DeployMode.CLUSTER);
            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(clusterName);
            engineClient = new SeaTunnelClient(clientConfig);

            HazelcastInstanceImpl activeMaster = waitAndFindActiveMaster(masterNode1, masterNode2);
            HazelcastInstanceImpl standbyMaster =
                    activeMaster == masterNode1 ? masterNode2 : masterNode1;
            int activeHttpPort = activeMaster == masterNode1 ? master1HttpPort : master2HttpPort;
            int standbyHttpPort = activeMaster == masterNode1 ? master2HttpPort : master1HttpPort;

            String workerAddress = workerNode.getCluster().getLocalMember().getAddress().toString();

            // ---------------------------------------------------------------------------------
            // 1. An idle fixed-slot worker is described as total = free, with no owner.
            // ---------------------------------------------------------------------------------
            awaitView(
                    activeHttpPort,
                    workerAddress,
                    FIXED_SLOT_NUM,
                    FIXED_SLOT_NUM,
                    0,
                    Collections.emptyList());
            WorkerResourceView idleView = fetchView(activeHttpPort);
            Assertions.assertTrue(idleView.available, "the idle view must be available");
            Assertions.assertTrue(
                    idleView.collectedAt >= testStart
                            && idleView.collectedAt
                                    <= System.currentTimeMillis() + TimeUnit.SECONDS.toMillis(5),
                    "collectedAt must be a recent millisecond timestamp, but was "
                            + idleView.collectedAt);
            Assertions.assertFalse(
                    idleView.workers.get(0).dynamicSlot,
                    "the worker was configured with dynamic-slot = false");
            Map<String, String> expectedTags =
                    new LinkedHashMap<>(workerNode.getCluster().getLocalMember().getAttributes());
            Assertions.assertEquals(
                    expectedTags,
                    idleView.workers.get(0).tags,
                    "the snapshot must report the member attributes the worker registered with");

            // A non-master member and a lite worker must forward the read to the active master, so
            // an operator can query any node without knowing which one owns the resource manager.
            assertViewEquals(
                    fetchView(standbyHttpPort),
                    idleView,
                    "the standby master must forward the read to the active master");
            assertViewEquals(
                    fetchView(workerHttpPort),
                    idleView,
                    "the worker must forward the read to the active master");

            // ---------------------------------------------------------------------------------
            // 2. A running job owns the whole fixed pool; a queued job owns nothing.
            // ---------------------------------------------------------------------------------
            JobConfig holderConfig = new JobConfig();
            holderConfig.setName(testCaseName + "_holder");
            ClientJobProxy holder =
                    submitJob(engineClient, masterNode1Config, holderConfig, HOLDER_CONF);
            long holderJobId = holder.getJobId();
            awaitJobStatus(holder, JobStatus.RUNNING);
            awaitView(
                    activeHttpPort,
                    workerAddress,
                    FIXED_SLOT_NUM,
                    0,
                    FIXED_SLOT_NUM,
                    Collections.singletonList(holderJobId));

            JobConfig queuedConfig = new JobConfig();
            queuedConfig.setName(testCaseName + "_queued");
            ClientJobProxy queued =
                    submitJob(engineClient, masterNode1Config, queuedConfig, HOLDER_CONF);
            long queuedJobId = queued.getJobId();
            Assertions.assertTrue(
                    holderJobId != queuedJobId, "the queued job must be a distinct job");
            awaitJobStatus(queued, JobStatus.PENDING);

            // A capacity-blocked job that owns no slot must never appear as a slot owner, and it
            // must not change the used/free split of the worker it is waiting for.
            Awaitility.await()
                    .during(8, TimeUnit.SECONDS)
                    .atMost(12, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                WorkerResourceView view = fetchView(activeHttpPort);
                                Assertions.assertTrue(view.available);
                                Assertions.assertEquals(1, view.workers.size());
                                WorkerView worker = view.workers.get(0);
                                Assertions.assertEquals(
                                        FIXED_SLOT_NUM,
                                        worker.totalSlots,
                                        "the fixed pool size must not change while a job queues");
                                Assertions.assertEquals(
                                        FIXED_SLOT_NUM,
                                        worker.usedSlots,
                                        "only the running job may own slots");
                                Assertions.assertEquals(
                                        0, worker.freeSlots, "the pool must still be exhausted");
                                Assertions.assertEquals(
                                        Collections.singletonList(holderJobId),
                                        worker.runningJobIds,
                                        "a PENDING job must not be reported as a slot owner");
                            });

            // ---------------------------------------------------------------------------------
            // 3. Admission before the switch: releasing the holder hands the pool to the queued
            //    job, and the snapshot follows the change of owner without keeping the old one.
            // ---------------------------------------------------------------------------------
            cancelJobWithDeadline(holder);
            awaitJobStatus(holder, JobStatus.CANCELED);

            awaitJobStatus(queued, JobStatus.RUNNING);
            awaitView(
                    activeHttpPort,
                    workerAddress,
                    FIXED_SLOT_NUM,
                    0,
                    FIXED_SLOT_NUM,
                    Collections.singletonList(queuedJobId));

            cancelJobWithDeadline(queued);
            awaitJobStatus(queued, JobStatus.CANCELED);
            awaitView(
                    activeHttpPort,
                    workerAddress,
                    FIXED_SLOT_NUM,
                    FIXED_SLOT_NUM,
                    0,
                    Collections.emptyList());

            // ---------------------------------------------------------------------------------
            // 4. An idle master switch must degrade instead of failing, then rebuild the pool.
            // ---------------------------------------------------------------------------------
            final FailoverProbe failoverProbe = new FailoverProbe(standbyHttpPort);
            probe = failoverProbe;
            failoverProbe.start();

            // The fixture holds the standby's coordinator activation before the old master is
            // stopped, so the promoted member cannot finish its promotion before the worker has
            // returned the strict degraded payload. Without the gate a healthy run can legally
            // return the recovered pool between the shutdown request and the first read, which
            // made the observation scheduling dependent.
            // The gate acquisition, the shutdown submission and the reads share one release scope:
            // a failure while holding the coordinator monitor must never leave the promotion
            // blocked, so every exit path releases the gate before it waits for the shutdown.
            CoordinatorActivationGate gate = null;
            ExecutorService shutdownExecutor = Executors.newSingleThreadExecutor();
            Future<?> masterShutdown = null;
            try {
                gate = CoordinatorActivationGate.hold(standbyMaster);
                // The shutdown runs on its own thread while the test thread keeps reading, because
                // a read loop that only starts after shutdown() returned can legitimately see
                // nothing but recovered snapshots.
                masterShutdown = shutdownExecutor.submit((Runnable) activeMaster::shutdown);
                // The read loop must start before the worker learns the new master address: the
                // forwarded read cannot answer while the promoted standby holds the coordinator
                // gate, because GetWorkerResourcesOperation rethrows
                // SeaTunnelEngineRetryableException
                // and Hazelcast keeps retrying the invocation instead of completing it. Waiting for
                // the routing change first therefore turns every probe read into a socket timeout,
                // while the master transition window itself still yields the degraded payload.
                assertDegradedSnapshotWhileNoCoordinator(gate, standbyMaster, workerHttpPort);
            } finally {
                // Release first: the degraded observation is complete, and the old master's
                // shutdown must never wait on a promotion the gate is still holding. Releasing lets
                // the promotion finish, so the convergence assertions below run against the real
                // active coordinator.
                if (gate != null) {
                    gate.release();
                }
                try {
                    if (masterShutdown != null) {
                        masterShutdown.get(CLUSTER_READY_TIMEOUT_SECONDS, TimeUnit.SECONDS);
                    }
                } catch (ExecutionException e) {
                    // The shutdown is only the trigger of the switch; a failure here surfaces in
                    // the membership assertion that follows, so it must not mask an earlier
                    // observation failure.
                    log.warn("The master shutdown did not complete cleanly", e);
                } finally {
                    shutdownExecutor.shutdownNow();
                }
            }
            awaitCoordinatorActive(standbyMaster);
            Awaitility.await()
                    .atMost(CLUSTER_READY_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            2,
                                            standbyMaster.getCluster().getMembers().size(),
                                            "the survivor and the worker must remain in the"
                                                    + " cluster"));

            // The new master learns the pool from the worker heartbeat; the endpoint must converge
            // to the real idle pool instead of reporting an empty or stale cluster.
            awaitView(
                    standbyHttpPort,
                    workerAddress,
                    FIXED_SLOT_NUM,
                    FIXED_SLOT_NUM,
                    0,
                    Collections.emptyList());

            // From here on the rebuilt pool is the truth: an available snapshot that silently drops
            // the registered worker is exactly the misreport this scenario is about, so the probe
            // rejects it for the rest of the switch scenario.
            failoverProbe.requireRegisteredWorker();

            // ---------------------------------------------------------------------------------
            // 5. The resource manager rebuilt on the new master tracks new assignments: a job
            //    submitted after the switch is reported as the owner and releases the pool again.
            // ---------------------------------------------------------------------------------
            JobConfig afterSwitchConfig = new JobConfig();
            afterSwitchConfig.setName(testCaseName + "_after_switch");
            ClientJobProxy afterSwitch =
                    submitJob(engineClient, masterNode1Config, afterSwitchConfig, HOLDER_CONF);
            long afterSwitchJobId = afterSwitch.getJobId();
            awaitJobStatus(afterSwitch, JobStatus.RUNNING);
            awaitView(
                    standbyHttpPort,
                    workerAddress,
                    FIXED_SLOT_NUM,
                    0,
                    FIXED_SLOT_NUM,
                    Collections.singletonList(afterSwitchJobId));

            cancelJobWithDeadline(afterSwitch);
            awaitJobStatus(afterSwitch, JobStatus.CANCELED);
            awaitView(
                    standbyHttpPort,
                    workerAddress,
                    FIXED_SLOT_NUM,
                    FIXED_SLOT_NUM,
                    0,
                    Collections.emptyList());

            // The worker's own REST port must keep forwarding to the new master and return the same
            // released view, so the failover did not leave a node serving a stale master.
            assertViewEquals(
                    fetchView(workerHttpPort),
                    fetchView(standbyHttpPort),
                    "the worker must forward the read to the new master after the switch");

            failoverProbe.stop();
            Assertions.assertTrue(
                    failoverProbe.getResponses() > 0,
                    "the failover probe must have observed at least one response");
            Assertions.assertTrue(
                    failoverProbe.getAnomalies().isEmpty(),
                    () ->
                            "every completed /resource/workers request served during the master"
                                    + " switch must stay well formed and must not misreport an"
                                    + " unreadable master snapshot as an available empty cluster,"
                                    + " but observed: "
                                    + failoverProbe.getAnomalies());
        } finally {
            // Every started member gets its own shutdown attempt: a failure in the probe or the
            // client must not leave the test cluster running.
            if (probe != null) {
                try {
                    probe.stop();
                } catch (Throwable t) {
                    log.warn("Failover probe did not stop cleanly", t);
                }
            }
            if (engineClient != null) {
                try {
                    engineClient.close();
                } catch (Throwable t) {
                    log.warn("Engine client did not close cleanly", t);
                }
            }
            shutdown(workerNode);
            shutdown(masterNode1);
            shutdown(masterNode2);
        }
    }

    private static void shutdown(HazelcastInstanceImpl node) {
        if (node == null) {
            return;
        }
        try {
            if (node.getLifecycleService().isRunning()) {
                node.shutdown();
            }
        } catch (Throwable t) {
            log.warn("Member did not shut down cleanly", t);
        }
    }

    /**
     * Waits, bounded, until a member that never serves the snapshot locally reports the degraded
     * snapshot while the promoted standby has no active coordinator. The response must be an HTTP
     * 200 payload with a complete body, {@code available = false} and an empty worker list, and it
     * must be observed before {@code standby} reports itself as the active coordinator, otherwise
     * the read is no longer about the interval this assertion claims to test.
     */
    private static void assertDegradedSnapshotWhileNoCoordinator(
            CoordinatorActivationGate gate, HazelcastInstanceImpl standby, int probeHttpPort)
            throws Exception {
        long deadline =
                System.nanoTime() + TimeUnit.SECONDS.toNanos(DEGRADED_SNAPSHOT_TIMEOUT_SECONDS);
        HttpResult lastResult = null;
        String lastError = null;
        while (System.nanoTime() < deadline) {
            boolean standbyActive = isCoordinatorActive(standby);
            try {
                // A short deadline keeps a read that waits for the leaving master from swallowing
                // the whole activation window, so the loop always samples the interval it tests.
                lastResult =
                        httpGet(
                                probeHttpPort,
                                RestConstant.REST_URL_WORKER_RESOURCES,
                                DEGRADED_PROBE_TIMEOUT_MILLIS);
            } catch (IOException e) {
                // Connection churn during the election is not the payload contract; keep reading.
                lastError = e.toString();
                log.info(
                        "GET /resource/workers on port {} did not answer yet: {}",
                        probeHttpPort,
                        lastError);
                sleepQuietly(FAILOVER_PROBE_INTERVAL_MILLIS);
                continue;
            }
            Assertions.assertEquals(
                    200,
                    lastResult.status,
                    "a read that races the master transition must answer with 200, but returned "
                            + lastResult.status
                            + " and body "
                            + lastResult.body);
            WorkerResourceView view;
            try {
                view = WorkerResourceView.parse(lastResult.body);
            } catch (RuntimeException e) {
                throw new AssertionError(
                        "a read that races the master transition must keep the documented payload"
                                + " shape, but body "
                                + lastResult.body
                                + " was rejected: "
                                + e.getMessage(),
                        e);
            }
            if (!view.available) {
                Assertions.assertTrue(
                        view.workers.isEmpty(),
                        "available = false must come with an empty worker list, but got "
                                + view.workers);
                Assertions.assertFalse(
                        standbyActive,
                        "the fixture gate must still hold the standby before its coordinator is"
                                + " active when the degraded snapshot is observed");
                Assertions.assertTrue(
                        gate.isHeld(),
                        "the fixture gate must still be held while the degraded snapshot is"
                                + " observed");
                log.info(
                        "Observed the degraded worker resource snapshot on port {} while the"
                                + " coordinator was still inactive",
                        probeHttpPort);
                return;
            }
            // The gate keeps the promotion open, so an available snapshot can only be a read that
            // the worker served before the promotion started. Keep reading instead of failing a
            // healthy run.
            sleepQuietly(FAILOVER_PROBE_INTERVAL_MILLIS);
        }
        Assertions.fail(
                "the test must observe the degraded worker resource snapshot while the promoted"
                        + " standby has no active coordinator, but every read reported available ="
                        + " true; last response: "
                        + (lastResult == null ? "<none>" : lastResult.body)
                        + ", last read error: "
                        + (lastError == null ? "<none>" : lastError));
    }

    /**
     * Cancels a job with a fixture-owned deadline. {@link ClientJobProxy#cancelJob()} joins the
     * coordinator RPC, so a stalled reply would otherwise hold the test before the bounded status
     * wait even starts.
     */
    private static void cancelJobWithDeadline(ClientJobProxy job) throws Exception {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<?> cancel = executor.submit(job::cancelJob);
            cancel.get(CANCEL_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } finally {
            executor.shutdownNow();
        }
    }

    private static void sleepQuietly(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static SeaTunnelConfig buildNodeConfig(String clusterName, int httpPort) {
        SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        seaTunnelConfig.getHazelcastConfig().setClusterName(clusterName);
        seaTunnelConfig.getEngineConfig().setScheduleStrategy(ScheduleStrategy.WAIT);
        seaTunnelConfig.getEngineConfig().getHttpConfig().setEnabled(true);
        seaTunnelConfig.getEngineConfig().getHttpConfig().setPort(httpPort);
        seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setDynamicSlot(false);
        return seaTunnelConfig;
    }

    private static int getAvailablePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    private static void awaitJetty(int httpPort) {
        Awaitility.await()
                .atMost(JETTY_READY_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        200,
                                        httpGet(httpPort, RestConstant.REST_URL_OVERVIEW).status,
                                        "Jetty must answer the overview endpoint on port "
                                                + httpPort));
    }

    private static ClientJobProxy submitJob(
            SeaTunnelClient engineClient,
            SeaTunnelConfig seaTunnelConfig,
            JobConfig jobConfig,
            String confFile) {
        ClientJobExecutionEnvironment executionEnvironment =
                engineClient.createExecutionContext(
                        TestUtils.getResource(confFile), jobConfig, seaTunnelConfig);
        try {
            return executionEnvironment.execute();
        } catch (ExecutionException e) {
            throw new RuntimeException("Failed to submit job " + jobConfig.getName(), e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Interrupted when submitting job " + jobConfig.getName(), e);
        }
    }

    private static void awaitJobStatus(ClientJobProxy job, JobStatus expectedStatus) {
        Awaitility.await()
                .atMost(JOB_STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expectedStatus,
                                        safeJobStatus(job),
                                        "job "
                                                + job.getJobId()
                                                + " did not reach "
                                                + expectedStatus));
    }

    /**
     * Reads a job status without letting the transient client reconnection during a master switch
     * abort the Awaitility poll: Awaitility only retries {@link AssertionError}s.
     */
    private static JobStatus safeJobStatus(ClientJobProxy job) {
        try {
            return job.getJobStatus();
        } catch (RuntimeException e) {
            log.info("Job {} status is not readable yet: {}", job.getJobId(), e.getMessage());
            return null;
        }
    }

    private static HazelcastInstanceImpl waitAndFindActiveMaster(
            HazelcastInstanceImpl masterNode1, HazelcastInstanceImpl masterNode2) {
        final HazelcastInstanceImpl[] activeMasterRef = new HazelcastInstanceImpl[1];
        Awaitility.await()
                .atMost(30, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            activeMasterRef[0] = findActiveMaster(masterNode1, masterNode2);
                            Assertions.assertNotNull(
                                    activeMasterRef[0],
                                    "the cluster must have exactly one active coordinator");
                        });
        return activeMasterRef[0];
    }

    private static HazelcastInstanceImpl findActiveMaster(
            HazelcastInstanceImpl masterNode1, HazelcastInstanceImpl masterNode2) {
        if (isCoordinatorActive(masterNode1)) {
            return masterNode1;
        }
        if (isCoordinatorActive(masterNode2)) {
            return masterNode2;
        }
        return null;
    }

    private static boolean isCoordinatorActive(HazelcastInstanceImpl node) {
        if (node == null || !node.getLifecycleService().isRunning()) {
            return false;
        }
        SeaTunnelServer server = node.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
        try {
            return server.getCoordinatorService().isCoordinatorActive();
        } catch (SeaTunnelEngineException e) {
            return false;
        }
    }

    private static void awaitCoordinatorActive(HazelcastInstanceImpl node) {
        Awaitility.await()
                .atMost(CLUSTER_READY_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertTrue(node.getLifecycleService().isRunning());
                            Assertions.assertTrue(
                                    isCoordinatorActive(node),
                                    "the standby master must take over the coordinator");
                        });
    }

    /**
     * Polls the endpoint until the worker entry matches the expected accounting.
     *
     * <p>The expected used/free split is asserted together with the owning job ids, because either
     * half alone can look plausible while describing a different moment.
     */
    private static void awaitView(
            int httpPort,
            String expectedAddress,
            int expectedTotal,
            int expectedFree,
            int expectedUsed,
            List<Long> expectedRunningJobIds) {
        Awaitility.await()
                .atMost(SNAPSHOT_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(500, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            WorkerResourceView view = tryFetchView(httpPort);
                            Assertions.assertNotNull(
                                    view,
                                    "GET /resource/workers on port "
                                            + httpPort
                                            + " must answer with a readable snapshot");
                            Assertions.assertTrue(
                                    view.available,
                                    "the master resource snapshot must be readable, but the"
                                            + " endpoint reported available = false");
                            Assertions.assertEquals(
                                    1,
                                    view.workers.size(),
                                    "exactly one worker is registered in this cluster: "
                                            + view.workers);
                            WorkerView worker = view.workers.get(0);
                            Assertions.assertEquals(
                                    expectedAddress,
                                    worker.address,
                                    "the snapshot must describe the registered worker");
                            Assertions.assertEquals(expectedTotal, worker.totalSlots);
                            Assertions.assertEquals(
                                    expectedTotal,
                                    worker.usedSlots + worker.freeSlots,
                                    "totalSlots must equal usedSlots + freeSlots");
                            Assertions.assertEquals(expectedUsed, worker.usedSlots);
                            Assertions.assertEquals(expectedFree, worker.freeSlots);
                            Assertions.assertEquals(expectedRunningJobIds, worker.runningJobIds);
                        });
    }

    private static void assertViewEquals(
            WorkerResourceView actual, WorkerResourceView expected, String message) {
        Assertions.assertEquals(expected.available, actual.available, message);
        Assertions.assertEquals(expected.workers.size(), actual.workers.size(), message);
        for (int i = 0; i < expected.workers.size(); i++) {
            WorkerView expectedWorker = expected.workers.get(i);
            WorkerView actualWorker = actual.workers.get(i);
            Assertions.assertEquals(expectedWorker.address, actualWorker.address, message);
            Assertions.assertEquals(expectedWorker.totalSlots, actualWorker.totalSlots, message);
            Assertions.assertEquals(expectedWorker.usedSlots, actualWorker.usedSlots, message);
            Assertions.assertEquals(expectedWorker.freeSlots, actualWorker.freeSlots, message);
            Assertions.assertEquals(expectedWorker.dynamicSlot, actualWorker.dynamicSlot, message);
            Assertions.assertEquals(
                    expectedWorker.runningJobIds, actualWorker.runningJobIds, message);
        }
    }

    private static WorkerResourceView tryFetchView(int httpPort) {
        try {
            HttpResult result = httpGet(httpPort, RestConstant.REST_URL_WORKER_RESOURCES);
            if (result.status != 200) {
                log.info(
                        "GET /resource/workers on port {} returned {} with body {}",
                        httpPort,
                        result.status,
                        result.body);
                return null;
            }
            return WorkerResourceView.parse(result.body);
        } catch (IOException | RuntimeException e) {
            log.info(
                    "GET /resource/workers on port {} is not readable yet: {}",
                    httpPort,
                    e.getMessage());
            return null;
        }
    }

    private static WorkerResourceView fetchView(int httpPort) {
        HttpResult result;
        try {
            result = httpGet(httpPort, RestConstant.REST_URL_WORKER_RESOURCES);
        } catch (IOException e) {
            throw new IllegalStateException(
                    "GET /resource/workers on port " + httpPort + " failed", e);
        }
        Assertions.assertEquals(
                200,
                result.status,
                "GET /resource/workers must answer with 200, but returned "
                        + result.status
                        + " and body "
                        + result.body);
        return WorkerResourceView.parse(result.body);
    }

    private static HttpResult httpGet(int httpPort, String path) throws IOException {
        return httpGet(httpPort, path, null);
    }

    /**
     * Reads one endpoint with an optional deadline for both connect and read. A null deadline keeps
     * the default timeouts used by the steady-state assertions.
     */
    private static HttpResult httpGet(int httpPort, String path, Integer timeoutMillis)
            throws IOException {
        HttpURLConnection connection = null;
        try {
            connection =
                    (HttpURLConnection)
                            new URL("http://localhost:" + httpPort + path).openConnection();
            connection.setRequestMethod("GET");
            if (timeoutMillis == null) {
                connection.setConnectTimeout(5000);
                connection.setReadTimeout(10000);
            } else {
                connection.setConnectTimeout(timeoutMillis);
                connection.setReadTimeout(timeoutMillis);
            }
            int status = connection.getResponseCode();
            InputStream stream =
                    status >= 400 ? connection.getErrorStream() : connection.getInputStream();
            return new HttpResult(status, readFully(stream));
        } finally {
            if (connection != null) {
                connection.disconnect();
            }
        }
    }

    private static String readFully(InputStream stream) throws IOException {
        if (stream == null) {
            return "";
        }
        try (InputStream input = stream;
                ByteArrayOutputStream output = new ByteArrayOutputStream()) {
            byte[] buffer = new byte[4096];
            int read;
            while ((read = input.read(buffer)) != -1) {
                output.write(buffer, 0, read);
            }
            return new String(output.toByteArray(), StandardCharsets.UTF_8);
        }
    }

    private static final class HttpResult {
        private final int status;
        private final String body;

        private HttpResult(int status, String body) {
            this.status = status;
            this.body = body;
        }
    }

    /** Parsed view of one {@code GET /resource/workers} response. */
    private static final class WorkerResourceView {
        private final boolean available;
        private final long collectedAt;
        private final List<WorkerView> workers;

        private WorkerResourceView(boolean available, long collectedAt, List<WorkerView> workers) {
            this.available = available;
            this.collectedAt = collectedAt;
            this.workers = workers;
        }

        /**
         * Parses one snapshot strictly: the documented payload always carries the boolean {@code
         * available} flag, the {@code collectedAt} timestamp and the {@code workers} array, so a
         * body that omits any of them is a contract violation rather than a degraded answer.
         * Treating a missing flag as {@code false} would let a bare {@code {}} pass as proof of the
         * degraded contract.
         */
        private static WorkerResourceView parse(String body) {
            JsonObject root = Json.parse(body).asObject();
            JsonValue availableValue = root.get("available");
            if (availableValue == null || !availableValue.isBoolean()) {
                throw new IllegalArgumentException(
                        "the snapshot must carry a boolean 'available' field, but the body was "
                                + body);
            }
            JsonValue workersValue = root.get("workers");
            if (workersValue == null || !workersValue.isArray()) {
                throw new IllegalArgumentException(
                        "the snapshot must carry a 'workers' array, but the body was " + body);
            }
            List<WorkerView> workers = new ArrayList<>();
            for (JsonValue value : workersValue.asArray().values()) {
                workers.add(WorkerView.parse(value.asObject()));
            }
            JsonValue collectedAtValue = root.get("collectedAt");
            if (collectedAtValue == null
                    || collectedAtValue.isNull()
                    || !collectedAtValue.isNumber()) {
                throw new IllegalArgumentException(
                        "the snapshot must carry a numeric 'collectedAt' field, but the body was "
                                + body);
            }
            return new WorkerResourceView(
                    availableValue.asBoolean(), collectedAtValue.asLong(), workers);
        }
    }

    /** Parsed view of one worker entry inside a resource snapshot. */
    private static final class WorkerView {
        private final String address;
        private final Map<String, String> tags;
        private final int totalSlots;
        private final int freeSlots;
        private final int usedSlots;
        private final boolean dynamicSlot;
        private final List<Long> runningJobIds;

        private WorkerView(
                String address,
                Map<String, String> tags,
                int totalSlots,
                int freeSlots,
                int usedSlots,
                boolean dynamicSlot,
                List<Long> runningJobIds) {
            this.address = address;
            this.tags = tags;
            this.totalSlots = totalSlots;
            this.freeSlots = freeSlots;
            this.usedSlots = usedSlots;
            this.dynamicSlot = dynamicSlot;
            this.runningJobIds = runningJobIds;
        }

        private static WorkerView parse(JsonObject json) {
            requireField(json, "address", "a string");
            requireField(json, "totalSlots", "a number");
            requireField(json, "freeSlots", "a number");
            requireField(json, "usedSlots", "a number");
            requireField(json, "dynamicSlot", "a boolean");
            requireField(json, "runningJobIds", "an array");
            Map<String, String> tags = new LinkedHashMap<>();
            JsonValue tagsValue = json.get("tags");
            if (tagsValue != null && !tagsValue.isNull()) {
                JsonObject tagsObject = tagsValue.asObject();
                for (String name : tagsObject.names()) {
                    tags.put(name, tagsObject.get(name).asString());
                }
            }
            List<Long> runningJobIds = new ArrayList<>();
            JsonValue runningValue = json.get("runningJobIds");
            if (runningValue != null && !runningValue.isNull()) {
                for (JsonValue value : runningValue.asArray().values()) {
                    runningJobIds.add(value.asLong());
                }
            }
            return new WorkerView(
                    json.get("address").asString(),
                    tags,
                    json.get("totalSlots").asInt(),
                    json.get("freeSlots").asInt(),
                    json.get("usedSlots").asInt(),
                    json.get("dynamicSlot").asBoolean(),
                    runningJobIds);
        }

        /** Rejects a worker entry that omits one of the fields the snapshot contract defines. */
        private static void requireField(JsonObject json, String name, String expected) {
            JsonValue value = json.get(name);
            if (value == null || value.isNull()) {
                throw new IllegalArgumentException(
                        "the worker entry must carry '"
                                + name
                                + "' as "
                                + expected
                                + ", but was "
                                + json);
            }
        }
    }

    /**
     * Holds the standby's coordinator activation with a fixture-owned latch.
     *
     * <p>{@code CoordinatorService#checkNewActiveMaster()} is {@code synchronized} on the
     * coordinator instance, so holding that monitor from a fixture thread keeps the promoted member
     * between the Hazelcast master election and {@code isActive = true}. That is the gate's whole
     * job: the promotion cannot outrun the observation, and the convergence assertions after the
     * release run against a real active coordinator.
     *
     * <p>The gate is not the source of the degraded payload. A read forwarded to the gated member
     * blocks rather than answering, because {@code SeaTunnelServer#getCoordinatorService()} throws
     * a retryable failure there and Hazelcast keeps re-invoking the operation instead of completing
     * it. The degraded payload is served while a read still targets the leaving master or falls
     * into the masterless election window, as the comment above the decisive read call documents.
     */
    private static final class CoordinatorActivationGate {
        private final Thread holder;
        private final CountDownLatch entered = new CountDownLatch(1);
        private final CountDownLatch released = new CountDownLatch(1);

        private CoordinatorActivationGate(CoordinatorService coordinatorService) {
            this.holder =
                    new Thread(
                            () -> {
                                synchronized (coordinatorService) {
                                    entered.countDown();
                                    try {
                                        released.await();
                                    } catch (InterruptedException e) {
                                        Thread.currentThread().interrupt();
                                    }
                                }
                            },
                            "WorkerResourceSnapshotRestIT-coordinator-gate");
            this.holder.setDaemon(true);
        }

        static CoordinatorActivationGate hold(HazelcastInstanceImpl standby) throws Exception {
            CoordinatorActivationGate gate =
                    new CoordinatorActivationGate(coordinatorServiceInstance(standby));
            gate.holder.start();
            try {
                Assertions.assertTrue(
                        gate.entered.await(CLUSTER_READY_TIMEOUT_SECONDS, TimeUnit.SECONDS),
                        "the fixture gate must acquire the coordinator monitor before the switch");
            } catch (Throwable t) {
                // A failed acquisition must not leave the holder parked on the coordinator monitor:
                // the promoted member would never finish its activation and its teardown would
                // block on the same monitor. Release before the failure leaves this method.
                gate.release();
                throw t;
            }
            return gate;
        }

        boolean isHeld() {
            return holder.isAlive();
        }

        void release() {
            released.countDown();
            try {
                holder.join(TimeUnit.SECONDS.toMillis(CLUSTER_READY_TIMEOUT_SECONDS));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    /**
     * Returns the coordinator service instance of a member without requiring it to be active.
     * {@code SeaTunnelServer#getCoordinatorService()} throws for an inactive master, so the fixture
     * gate reads the instance it has to synchronize on directly.
     */
    private static CoordinatorService coordinatorServiceInstance(HazelcastInstanceImpl node)
            throws ReflectiveOperationException {
        SeaTunnelServer server = node.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
        Field field = SeaTunnelServer.class.getDeclaredField("coordinatorService");
        field.setAccessible(true);
        return (CoordinatorService) field.get(server);
    }

    /**
     * Records every response the standby node serves while it is promoted, so the test can assert
     * that the endpoint never turns a master transition into a failed request or into a misleading
     * "available, but with workers" answer when it claims the snapshot is unreadable.
     */
    private static final class FailoverProbe {
        private final int httpPort;
        private final List<String> anomalies = new CopyOnWriteArrayList<>();
        private final AtomicBoolean running = new AtomicBoolean(false);
        private volatile boolean requireRegisteredWorker;
        private Thread thread;
        private int responses;

        private FailoverProbe(int httpPort) {
            this.httpPort = httpPort;
        }

        private void start() {
            running.set(true);
            thread =
                    new Thread(
                            () -> {
                                while (running.get()) {
                                    probeOnce();
                                    try {
                                        Thread.sleep(FAILOVER_PROBE_INTERVAL_MILLIS);
                                    } catch (InterruptedException e) {
                                        Thread.currentThread().interrupt();
                                        return;
                                    }
                                }
                            },
                            "worker-resource-failover-probe");
            thread.setDaemon(true);
            thread.start();
        }

        /**
         * Turns on the check that an available snapshot must describe the registered worker. It
         * only holds once the rebuilt pool has converged: between the promotion and the first
         * worker profile the promoted master legitimately reports an empty pool, so the check is
         * restricted to the phase the test controls instead of the whole switch.
         */
        private void requireRegisteredWorker() {
            requireRegisteredWorker = true;
        }

        private void probeOnce() {
            HttpResult result;
            try {
                result = httpGet(httpPort, RestConstant.REST_URL_WORKER_RESOURCES);
            } catch (SocketTimeoutException e) {
                // A read that blocks through the election must not be mistaken for a failure
                // response; only completed responses are asserted below.
                return;
            } catch (IOException e) {
                anomalies.add("request failed: " + e.getMessage());
                return;
            }
            responses++;
            if (result.status != 200) {
                anomalies.add("HTTP " + result.status + " with body " + result.body);
                return;
            }
            try {
                WorkerResourceView view = WorkerResourceView.parse(result.body);
                if (!view.available && !view.workers.isEmpty()) {
                    anomalies.add(
                            "available = false must come with an empty worker list, but got "
                                    + view.workers.size()
                                    + " entries");
                }
                if (requireRegisteredWorker && view.available && view.workers.isEmpty()) {
                    anomalies.add(
                            "available = true must describe the registered worker pool, but the"
                                    + " snapshot reported no worker while the fixture worker is"
                                    + " still registered");
                }
            } catch (RuntimeException e) {
                anomalies.add("unparsable body " + result.body + " (" + e.getMessage() + ")");
            }
        }

        private void stop() {
            running.set(false);
            if (thread != null) {
                try {
                    thread.join(TimeUnit.SECONDS.toMillis(30));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                if (thread.isAlive()) {
                    anomalies.add("the failover probe thread was still alive after stop()");
                }
            }
        }

        private int getResponses() {
            return responses;
        }

        private List<String> getAnomalies() {
            return anomalies;
        }
    }
}
