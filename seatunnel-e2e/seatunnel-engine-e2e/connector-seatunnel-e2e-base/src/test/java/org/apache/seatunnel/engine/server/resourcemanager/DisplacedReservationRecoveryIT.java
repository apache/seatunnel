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

package org.apache.seatunnel.engine.server.resourcemanager;

import org.apache.seatunnel.common.config.Common;
import org.apache.seatunnel.common.config.DeployMode;
import org.apache.seatunnel.engine.client.SeaTunnelClient;
import org.apache.seatunnel.engine.client.job.ClientJobProxy;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.server.ScheduleStrategy;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.e2e.TestUtils;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.RequestSlotOperation;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.service.slot.DefaultSlotService;
import org.apache.seatunnel.engine.server.service.slot.SlotAndWorkerProfile;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.cluster.Address;
import com.hazelcast.config.MemberAttributeConfig;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import com.hazelcast.spi.impl.NodeEngine;
import com.hazelcast.spi.impl.operationservice.Operation;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DisplacedReservationRecoveryIT {
    // Each job uses a reader, an enumerator and a committer. Two slots remain for the race.
    private static final int SLOTS = 8;
    private static final Map<String, String> ORIGINAL =
            Collections.singletonMap("pool", "original");
    private final int masterPort = TestUtils.getAvailablePort(3);
    private final List<String> masterAddress = Collections.singletonList("localhost:" + masterPort);
    private final String cluster =
            TestUtils.getClusterName("DisplacedReservation_" + System.nanoTime());

    @TempDir Path temp;

    @Test
    void lateGrantCannotReleaseTheReplacementLease() throws Exception {
        SeaTunnelConfig config = nodeConfig(masterPort);
        HazelcastInstanceImpl master =
                SeaTunnelServerStarter.createMasterHazelcastInstance(
                        config,
                        new ResourceManagerFactory() {
                            @Override
                            public ResourceManager createResourceManager(
                                    NodeEngine node, EngineConfig engine) {
                                return new GatedManager(node, engine);
                            }
                        });
        HazelcastInstanceImpl worker = null;
        HazelcastInstanceImpl spare = null;
        Common.setDeployMode(DeployMode.CLIENT);
        ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
        clientConfig.setClusterName(cluster);
        clientConfig.getNetworkConfig().setAddresses(masterAddress);
        try (SeaTunnelClient client = new SeaTunnelClient(clientConfig)) {
            worker = startWorker("original", masterPort + 1);
            SeaTunnelServer server =
                    master.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
            GatedManager manager =
                    (GatedManager) server.getCoordinatorService().getResourceManager();
            await().atMost(60, TimeUnit.SECONDS).until(() -> manager.workerCount(ORIGINAL) == 1);
            Address address = worker.getCluster().getLocalMember().getAddress();
            ClientJobProxy first = submit(client, config, "first");
            ClientJobProxy second = submit(client, config, "second");
            await().atMost(90, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                assertRows("first", 10);
                                assertRows("second", 10);
                                assertEquals(2, manager.getUnassignedSlots(ORIGINAL).size());
                                assertEquals(0, manager.fixedSlotReservationCount());
                            });

            // Hold A's send so B gets A's slot. Collect A's real response but withhold it from
            // the coordinator until the same address and slot have a new owner.
            List<Integer> free =
                    manager.getUnassignedSlots(ORIGINAL).stream()
                            .map(SlotProfile::getSlotID)
                            .sorted()
                            .collect(Collectors.toList());
            int displaced = free.get(1);
            manager.delayNext.set(true);
            CompletableFuture<SlotProfile> pending =
                    manager.applyResource(1L, new ResourceProfile(), ORIGINAL);
            assertTrue(manager.isFixedSlotReserved(address, free.get(0)));
            SlotProfile grant =
                    manager.applyResource(2L, new ResourceProfile(), ORIGINAL)
                            .get(10, TimeUnit.SECONDS);
            assertEquals(free.get(0).intValue(), grant.getSlotID());
            assertFalse(manager.isFixedSlotReserved(address, grant.getSlotID()));
            assertTrue(manager.isFixedSlotReserved(address, displaced));
            manager.send.complete(null);
            assertEquals(displaced, manager.received.get(10, TimeUnit.SECONDS).getSlotID());
            spare = startWorker("spare", masterPort + 2);
            await().atMost(60, TimeUnit.SECONDS).until(() -> manager.workerCount(null) == 2);
            assertFalse(pending.isDone());
            worker.getLifecycleService().terminate();
            worker = null;
            await().atMost(60, TimeUnit.SECONDS)
                    .until(
                            () ->
                                    manager.workerCount(ORIGINAL) == 0
                                            && !manager.isFixedSlotReserved(address, displaced));
            HazelcastInstanceImpl survivor = spare;
            await().atMost(90, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                assertEquals(JobStatus.RUNNING, first.getJobStatus());
                                assertEquals(JobStatus.RUNNING, second.getJobStatus());
                                List<Long> owners = owners(survivor);
                                assertTrue(owners.contains(first.getJobId()));
                                assertTrue(owners.contains(second.getJobId()));
                            });

            worker = startWorker("original", address.getPort());
            assertEquals(address, worker.getCluster().getLocalMember().getAddress());
            await().atMost(60, TimeUnit.SECONDS).until(() -> manager.workerCount(ORIGINAL) == 1);
            manager.holdReplacement = true;
            CompletableFuture<List<SlotProfile>> replacement =
                    manager.applyResources(
                            3L, Collections.nCopies(SLOTS, new ResourceProfile()), ORIGINAL);
            assertEquals(SLOTS, manager.fixedSlotReservationCount());
            assertTrue(manager.isFixedSlotReserved(address, displaced));
            manager.deliver.complete(null);
            assertEquals(displaced, pending.get(10, TimeUnit.SECONDS).getSlotID());
            assertTrue(manager.isFixedSlotReserved(address, displaced));
            assertEquals(SLOTS, manager.fixedSlotReservationCount());
            manager.resume.complete(null);
            List<SlotProfile> grants = replacement.get(10, TimeUnit.SECONDS);
            assertEquals(Collections.nCopies(SLOTS, 3L), owners(worker));
            manager.releaseResources(3L, grants).get(10, TimeUnit.SECONDS);

            Files.createFile(temp.resolve("resume"));
            HazelcastInstanceImpl rejoined = worker;
            await().atMost(90, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                assertEquals(JobStatus.FINISHED, first.getJobStatus());
                                assertEquals(JobStatus.FINISHED, second.getJobStatus());
                                assertTrue(owners(survivor).isEmpty());
                                assertTrue(owners(rejoined).isEmpty());
                                assertEquals(0, manager.fixedSlotReservationCount());
                                assertTrue(manager.getAssignedSlots(null).isEmpty());
                            });
            assertRows("first", 20);
            assertRows("second", 20);
        } finally {
            if (worker != null) {
                worker.shutdown();
            }
            if (spare != null) {
                spare.shutdown();
            }
            master.shutdown();
        }
    }

    private SeaTunnelConfig nodeConfig(int port) {
        SeaTunnelConfig config = ConfigProvider.locateAndGetSeaTunnelConfig();
        config.getHazelcastConfig().setClusterName(cluster);
        config.getHazelcastConfig()
                .getNetworkConfig()
                .setPort(port)
                .setPortAutoIncrement(false)
                .getJoin()
                .getTcpIpConfig()
                .setMembers(masterAddress);
        config.getEngineConfig().getHttpConfig().setEnabled(false);
        config.getEngineConfig().getSlotServiceConfig().setDynamicSlot(false);
        config.getEngineConfig().getSlotServiceConfig().setSlotNum(SLOTS);
        config.getEngineConfig().setScheduleStrategy(ScheduleStrategy.WAIT);
        return config;
    }

    private HazelcastInstanceImpl startWorker(String pool, int port) {
        SeaTunnelConfig config = nodeConfig(port);
        MemberAttributeConfig tags = new MemberAttributeConfig();
        tags.setAttribute("pool", pool);
        config.getHazelcastConfig().setMemberAttributeConfig(tags);
        return SeaTunnelServerStarter.createWorkerHazelcastInstance(config);
    }

    private static List<Long> owners(HazelcastInstanceImpl member) {
        SeaTunnelServer server =
                member.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
        DefaultSlotService service = (DefaultSlotService) server.getSlotService();
        return Arrays.stream(service.getWorkerProfile().getAssignedSlots())
                .map(SlotProfile::getOwnerJobID)
                .collect(Collectors.toList());
    }

    private ClientJobProxy submit(SeaTunnelClient client, SeaTunnelConfig config, String name)
            throws Exception {
        Map<String, String> values = new HashMap<>();
        values.put("job_name", name);
        values.put("sink_path", temp.resolve(name).toString());
        values.put("resume_file", temp.resolve("resume").toString());
        String path = temp.resolve(name + ".conf").toString();
        TestUtils.createTestConfigFileFromTemplate(
                "concurrent-admission/displaced_reservation.conf", values, path);
        JobConfig job = new JobConfig();
        job.setName(name);
        return client.createExecutionContext(path, job, config).execute();
    }

    private void assertRows(String name, int count) throws IOException {
        Path dir = temp.resolve(name);
        assertTrue(Files.isDirectory(dir));
        List<String> rows = new ArrayList<>();
        try (Stream<Path> paths = Files.walk(dir)) {
            for (Path path : paths.filter(Files::isRegularFile).collect(Collectors.toList())) {
                rows.addAll(Files.readAllLines(path));
            }
        }
        List<String> expected = new ArrayList<>();
        for (int id = 0; id < count; id++) {
            expected.add(id + "," + name);
        }
        Collections.sort(rows);
        Collections.sort(expected);
        assertEquals(expected, rows);
    }

    private static final class GatedManager extends StandaloneResourceManager {
        final AtomicBoolean delayNext = new AtomicBoolean();
        final CompletableFuture<Void> send = new CompletableFuture<>();
        final CompletableFuture<SlotProfile> received = new CompletableFuture<>();
        final CompletableFuture<Void> deliver = new CompletableFuture<>();
        volatile boolean holdReplacement;
        final CompletableFuture<Void> resume = new CompletableFuture<>();

        GatedManager(NodeEngine node, EngineConfig config) {
            super(node, config);
        }

        @Override
        protected <E> CompletableFuture<E> sendToMember(Operation op, Address address) {
            if (op instanceof RequestSlotOperation) {
                if (delayNext.compareAndSet(true, false)) {
                    return new CompletableFuture<>(
                            send.thenCompose(ignored -> super.<E>sendToMember(op, address))
                                    .thenCompose(
                                            reply -> {
                                                received.complete(
                                                        ((SlotAndWorkerProfile) reply)
                                                                .getSlotProfile());
                                                return deliver.thenApply(ignored -> reply);
                                            }));
                }
                if (holdReplacement) {
                    return new CompletableFuture<>(
                            resume.thenCompose(ignored -> super.<E>sendToMember(op, address)));
                }
            }
            return super.sendToMember(op, address);
        }
    }
}
