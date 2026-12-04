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

package org.apache.seatunnel.engine.e2e.resourceIsolation;

import org.apache.seatunnel.common.config.Common;
import org.apache.seatunnel.common.config.DeployMode;
import org.apache.seatunnel.common.utils.ExceptionUtils;
import org.apache.seatunnel.engine.client.SeaTunnelClient;
import org.apache.seatunnel.engine.client.job.ClientJobProxy;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.server.ScheduleStrategy;
import org.apache.seatunnel.engine.common.config.server.WorkerGroupConfig;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.e2e.TestUtils;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.common.statestore.EngineStateStoreNames;
import org.apache.seatunnel.engine.server.diagnostic.PendingDiagnosticsCollector;
import org.apache.seatunnel.engine.server.diagnostic.PendingJobDiagnostic;
import org.apache.seatunnel.engine.server.diagnostic.WorkerGroupDiagnostic;
import org.apache.seatunnel.engine.server.diagnostic.WorkerGroupDiagnosticsCollector;
import org.apache.seatunnel.engine.server.diagnostic.WorkerGroupMemberDiagnostic;
import org.apache.seatunnel.engine.server.diagnostic.WorkerGroupSnapshot;
import org.apache.seatunnel.engine.server.master.JobMaster;
import org.apache.seatunnel.engine.server.operation.UpdateWorkerGroupsOperation;
import org.apache.seatunnel.engine.server.persistence.FileMapStoreFactory;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManager;
import org.apache.seatunnel.engine.server.resourcemanager.group.WorkerGroupChange;
import org.apache.seatunnel.engine.server.resourcemanager.group.WorkerGroupConflictException;
import org.apache.seatunnel.engine.server.resourcemanager.group.WorkerGroupDefinition;
import org.apache.seatunnel.engine.server.resourcemanager.group.WorkerGroupManager;
import org.apache.seatunnel.engine.server.resourcemanager.group.WorkerGroupNotFoundException;
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.GetWorkerGroupsOperation;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.rest.service.WorkerGroupService;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.io.TempDir;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.cluster.Address;
import com.hazelcast.config.Config;
import com.hazelcast.config.MapConfig;
import com.hazelcast.config.MapStoreConfig;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import com.hazelcast.map.IMap;
import lombok.extern.slf4j.Slf4j;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/**
 * Worker group placement on a cluster with a master and several named workers.
 *
 * <p>{@code worker_group} is a placement constraint, so a job that ignores it still runs and
 * finishes normally. The only way to see a violation is to read where the slots were granted, which
 * is what every test here asserts against the master's slot assignments.
 *
 * <p>The cluster follows the scenario of the worker group proposal: group A uses workers a and b,
 * group B uses workers b and c, worker b is shared and worker c is kept out of the built-in default
 * group. The groups are defined at runtime, one group or one worker per change, through the
 * operation behind the REST endpoint, because they are not part of the configuration files. Kept as
 * its own class instead of extending {@code TagFilterLateWorkerPlacementIT}: that test needs
 * members that differ in tags, while this one needs named workers and group definitions on the
 * master.
 */
@Slf4j
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
public class WorkerGroupPlacementIT {

    /** Job config whose worker group comes from the {@code worker_group} variable. */
    private static final String CONF_FILE =
            "resource-isolation/streaming_fake_to_console_worker_group.conf";

    /**
     * Fixed slots per worker. A job needs three slots, so a worker can host one job and has one
     * slot left, which is not enough for a second job.
     */
    private static final int WORKER_SLOTS = 4;

    /** One split enumerator task group plus one source/sink task group per parallelism unit. */
    private static final int JOB_SLOTS = 3;

    private static final long CLUSTER_TIMEOUT_SECONDS = 60;
    private static final long JOB_TIMEOUT_SECONDS = 120;

    /** How long a queued job must stay PENDING to prove it is not merely slow to start. */
    private static final long PENDING_STABILITY_SECONDS = 6;

    /** The worker that is removed from the built-in default group. */
    private static final String DEDICATED_WORKER = "worker-c";

    /** The query of a request that does not depend on a version. */
    private static final Map<String, String> NO_QUERY = Collections.emptyMap();

    private String testClusterName;
    private int hazelcastPort;
    private SeaTunnelConfig masterConfig;
    private HazelcastInstanceImpl master;
    private HazelcastInstanceImpl workerA;
    private HazelcastInstanceImpl workerB;
    private HazelcastInstanceImpl workerC;
    private SeaTunnelClient engineClient;

    @BeforeAll
    public void startCluster() {
        testClusterName = "WorkerGroupPlacementIT_" + System.currentTimeMillis();
        hazelcastPort = TestUtils.getAvailablePort(100);

        masterConfig = seaTunnelConfig(null);
        master = SeaTunnelServerStarter.createMasterHazelcastInstance(masterConfig);
        workerA = SeaTunnelServerStarter.createWorkerHazelcastInstance(seaTunnelConfig("worker-a"));
        workerB = SeaTunnelServerStarter.createWorkerHazelcastInstance(seaTunnelConfig("worker-b"));
        workerC = SeaTunnelServerStarter.createWorkerHazelcastInstance(seaTunnelConfig("worker-c"));
        awaitRegisteredWorkers(3);

        // A new cluster has no group, and is at version 1: the master stored that when it took
        // the definition over. The groups are defined from a node that is not the master, the way
        // a REST request that reaches such a node is forwarded: one change per group, and one for
        // the worker that leaves the built-in group.
        Assertions.assertEquals(1, readWorkerGroups(workerA).getVersion());
        baseGroups()
                .forEach(
                        (group, workers) ->
                                change(workerA, WorkerGroupChange.setGroup(group, workers)));
        Assertions.assertEquals(
                baseGroups().size() + 2,
                change(workerA, WorkerGroupChange.removeWorker("default", DEDICATED_WORKER))
                        .getVersion());

        Common.setDeployMode(DeployMode.CLIENT);
        engineClient = client(testClusterName, master);
    }

    @AfterAll
    public void stopCluster() {
        if (engineClient != null) {
            engineClient.close();
        }
        for (HazelcastInstanceImpl node : Arrays.asList(workerA, workerB, workerC, master)) {
            if (node != null) {
                node.shutdown();
            }
        }
    }

    /** A job only gets slots from members of its group, and the default group skips worker c. */
    @Test
    public void testJobsAreOnlyPlacedOnMembersOfTheirGroup() throws Exception {
        List<Long> jobIds = new ArrayList<>();
        try {
            long jobInA = submit("A");
            jobIds.add(jobInA);
            awaitRunningOnlyOn(jobInA, workerA, workerB);

            // Worker b stays in the default group although it is in A and B; worker c is excluded.
            long jobInDefault = submit("default");
            jobIds.add(jobInDefault);
            awaitRunningOnlyOn(jobInDefault, workerA, workerB);

            // Workers a and b now have two free slots together, one less than a job needs. Worker c
            // has all its slots free, but it is excluded from the default group, so the next
            // default job has to wait instead of using it.
            long waitingJob = submit("default");
            jobIds.add(waitingJob);
            Awaitility.await()
                    .atMost(CLUSTER_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(500, TimeUnit.MILLISECONDS)
                    .during(PENDING_STABILITY_SECONDS, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(JobStatus.PENDING, jobStatus(waitingJob));
                                Assertions.assertTrue(assignedSlotsForJob(waitingJob).isEmpty());
                                Assertions.assertTrue(
                                        assignedSlotsOn(workerC).isEmpty(),
                                        "Worker c must not host a job of the default group: "
                                                + assignedSlotsOn(workerC));
                            });
            cancelAndAwaitRelease(Collections.singletonList(waitingJob));
            jobIds.remove(Long.valueOf(waitingJob));

            // Group B can use worker c, which still has room for a whole job.
            long jobInB = submit("B");
            jobIds.add(jobInB);
            awaitRunningOnlyOn(jobInB, workerB, workerC);

            // A worker never grants more slots than it has, however many groups share it.
            for (HazelcastInstanceImpl worker : Arrays.asList(workerA, workerB, workerC)) {
                Assertions.assertTrue(
                        assignedSlotsOn(worker).size() <= WORKER_SLOTS,
                        "Worker " + address(worker) + " granted more slots than it has");
            }
        } finally {
            cancelAndAwaitRelease(jobIds);
        }
    }

    /**
     * Two groups that only share worker b cannot both use its last slots: the second job keeps
     * waiting without owning a slot, and starts once the first job gives its slots back.
     */
    @Test
    public void testSharedWorkerCapacityIsNotCountedTwice() throws Exception {
        List<Long> jobIds = new ArrayList<>();
        try {
            long firstJob = submit("shared-1");
            jobIds.add(firstJob);
            awaitRunningOnlyOn(firstJob, workerB);

            long secondJob = submit("shared-2");
            jobIds.add(secondJob);
            Awaitility.await()
                    .atMost(CLUSTER_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(500, TimeUnit.MILLISECONDS)
                    .during(PENDING_STABILITY_SECONDS, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(JobStatus.PENDING, jobStatus(secondJob));
                                Assertions.assertTrue(
                                        assignedSlotsForJob(secondJob).isEmpty(),
                                        "A queued job must not keep a partial allocation: "
                                                + assignedSlotsForJob(secondJob));
                                Assertions.assertEquals(
                                        JOB_SLOTS, assignedSlotsForJob(firstJob).size());
                            });

            cancelAndAwaitRelease(Collections.singletonList(firstJob));
            jobIds.remove(Long.valueOf(firstJob));
            awaitRunningOnlyOn(secondJob, workerB);
        } finally {
            cancelAndAwaitRelease(jobIds);
        }
    }

    /**
     * A job whose group has no registered member waits, although other workers have free slots, and
     * is placed on the member once it registers. The member is identified by its name: a second
     * worker with the same name is not scheduled while the first one is registered, and takes over
     * the membership on its own address when the first one leaves.
     */
    @Test
    public void testJobWaitsForGroupMemberAndMembershipFollowsTheWorkerName() throws Exception {
        List<Long> jobIds = new ArrayList<>();
        HazelcastInstanceImpl workerD = null;
        HazelcastInstanceImpl replacementD = null;
        try {
            long firstJob = submit("late");
            jobIds.add(firstJob);
            Awaitility.await()
                    .atMost(CLUSTER_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(500, TimeUnit.MILLISECONDS)
                    .during(PENDING_STABILITY_SECONDS, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(JobStatus.PENDING, jobStatus(firstJob));
                                Assertions.assertTrue(assignedSlotsForJob(firstJob).isEmpty());
                            });
            Awaitility.await()
                    .atMost(CLUSTER_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                PendingJobDiagnostic diagnostic = pendingDiagnostic(firstJob);
                                Assertions.assertNotNull(diagnostic);
                                Assertions.assertEquals("late", diagnostic.getWorkerGroup());
                                Assertions.assertEquals(
                                        "NO_REGISTERED_WORKER_IN_GROUP",
                                        diagnostic.getFailureReason());
                            });

            workerD =
                    SeaTunnelServerStarter.createWorkerHazelcastInstance(
                            seaTunnelConfig("worker-d"));
            awaitRegisteredWorkers(4);
            awaitRunningOnlyOn(firstJob, workerD);
            cancelAndAwaitRelease(Collections.singletonList(firstJob));
            jobIds.remove(Long.valueOf(firstJob));

            // A second worker registers under the same name on another address. The worker that
            // joined first keeps the name, so the new one is in no group yet.
            replacementD =
                    SeaTunnelServerStarter.createWorkerHazelcastInstance(
                            seaTunnelConfig("worker-d"));
            awaitRegisteredWorkers(5);
            Address firstAddress = address(workerD);
            Address replacementAddress = address(replacementD);
            Assertions.assertNotEquals(firstAddress, replacementAddress);
            Assertions.assertEquals(String.valueOf(firstAddress), lateMemberAddress());
            Assertions.assertEquals(Collections.emptyList(), workerGroupsOf(replacementAddress));
            Assertions.assertEquals(Arrays.asList("default", "late"), workerGroupsOf(firstAddress));

            // Once the first worker leaves, the name and the membership move to the new address.
            workerD.shutdown();
            workerD = null;
            awaitRegisteredWorkers(4);
            Assertions.assertEquals(String.valueOf(replacementAddress), lateMemberAddress());

            long secondJob = submit("late");
            jobIds.add(secondJob);
            awaitRunningOnlyOn(secondJob, replacementD);
        } finally {
            cancelAndAwaitRelease(jobIds);
            for (HazelcastInstanceImpl node : Arrays.asList(workerD, replacementD)) {
                if (node != null) {
                    node.shutdown();
                }
            }
            awaitRegisteredWorkers(3);
        }
    }

    /** Address of the registered worker that owns the only member name of group {@code late}. */
    private String lateMemberAddress() {
        return WorkerGroupDiagnosticsCollector.collectWorkerGroupSnapshot(
                        server().getCoordinatorService().getResourceManager())
                .getGroups().stream()
                .filter(group -> "late".equals(group.getName()))
                .findFirst()
                .orElseThrow(() -> new AssertionError("group late is not defined"))
                .getMembers()
                .get(0)
                .getAddress();
    }

    private List<String> workerGroupsOf(Address workerAddress) {
        return PendingDiagnosticsCollector.collectWorkerResourceSnapshot(
                        server().getCoordinatorService().getResourceManager())
                .getWorkers().stream()
                .filter(worker -> String.valueOf(workerAddress).equals(worker.getAddress()))
                .findFirst()
                .orElseThrow(() -> new AssertionError("worker is not registered: " + workerAddress))
                .getWorkerGroups();
    }

    /** A node other than the master can read the groups, which crosses member serialization. */
    @Test
    public void testWorkerGroupsCanBeReadFromAnotherNode() {
        WorkerGroupSnapshot snapshot = readWorkerGroups(workerA);

        Assertions.assertTrue(snapshot.isAvailable());
        Assertions.assertTrue(snapshot.isEnabled());
        Assertions.assertTrue(snapshot.getVersion() >= 1, "version " + snapshot.getVersion());
        Assertions.assertEquals(
                Collections.singletonList(DEDICATED_WORKER), snapshot.getExcludedFromDefault());
        Map<String, WorkerGroupDiagnostic> groups =
                snapshot.getGroups().stream()
                        .collect(Collectors.toMap(WorkerGroupDiagnostic::getName, group -> group));
        Assertions.assertEquals(
                new HashSet<>(
                        Arrays.asList(
                                "default", "A", "B", "shared-1", "shared-2", "late", "online")),
                groups.keySet());
        Assertions.assertEquals(
                new HashSet<>(Arrays.asList("worker-a", "worker-b")),
                memberNames(groups, "default"));
        Assertions.assertEquals(
                new HashSet<>(Arrays.asList("worker-b", "worker-c")), memberNames(groups, "B"));
        Assertions.assertEquals(2, groups.get("B").getRegisteredMembers());
        Assertions.assertEquals(2 * WORKER_SLOTS, groups.get("B").getTotalSlots());
        // worker-d is defined as a member but is not running outside its own test.
        WorkerGroupMemberDiagnostic lateMember = groups.get("late").getMembers().get(0);
        Assertions.assertEquals("worker-d", lateMember.getName());
        Assertions.assertFalse(lateMember.isRegistered());
    }

    /**
     * Membership changes while the cluster runs: a new job follows the new members, a running job
     * stays where it is, and a group in use cannot be deleted.
     */
    @Test
    public void testMembershipChangeAppliesToNewJobsAndLeavesRunningJobsAlone() throws Exception {
        List<Long> jobIds = new ArrayList<>();
        try {
            long jobBeforeChange = submit("online");
            jobIds.add(jobBeforeChange);
            awaitRunningOnlyOn(jobBeforeChange, workerA);

            // Move the group from worker a to worker c, without restarting anything and without
            // naming any other group: add the new member, then remove the old one.
            long version = readWorkerGroups(workerB).getVersion();
            Assertions.assertEquals(
                    version + 1,
                    change(workerB, WorkerGroupChange.addWorker("online", "worker-c"))
                            .getVersion());
            WorkerGroupSnapshot moved =
                    change(
                            workerB,
                            WorkerGroupChange.removeWorker("online", "worker-a")
                                    .basedOn(version + 1));
            Assertions.assertEquals(version + 2, moved.getVersion());
            Assertions.assertEquals(
                    Collections.singleton("worker-c"),
                    memberNames(
                            moved.getGroups().stream()
                                    .collect(
                                            Collectors.toMap(
                                                    WorkerGroupDiagnostic::getName,
                                                    group -> group)),
                            "online"));

            long jobAfterChange = submit("online");
            jobIds.add(jobAfterChange);
            awaitRunningOnlyOn(jobAfterChange, workerC);

            // The job that was already running keeps its slots on the worker that left the group.
            Awaitility.await()
                    .atMost(CLUSTER_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(500, TimeUnit.MILLISECONDS)
                    .during(PENDING_STABILITY_SECONDS, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(
                                        JobStatus.RUNNING, jobStatus(jobBeforeChange));
                                Assertions.assertEquals(JOB_SLOTS, assignedSlotsOn(workerA).size());
                            });

            // Both jobs still name the group, so it cannot be deleted. The rejection is raised on
            // the master and has to reach the node that sent the request.
            CompletionException rejected =
                    Assertions.assertThrows(
                            CompletionException.class,
                            () -> change(workerB, WorkerGroupChange.deleteGroup("online")));
            WorkerGroupConflictException inUse =
                    findCause(rejected, WorkerGroupConflictException.class);
            Assertions.assertTrue(
                    inUse.getMessage()
                            .contains("Worker group 'online' is used by running or pending jobs"),
                    inUse.getMessage());

            // So does the answer for a worker that is no longer a member.
            CompletionException notAMember =
                    Assertions.assertThrows(
                            CompletionException.class,
                            () ->
                                    change(
                                            workerB,
                                            WorkerGroupChange.removeWorker("online", "worker-a")));
            Assertions.assertTrue(
                    findCause(notAMember, WorkerGroupNotFoundException.class)
                            .getMessage()
                            .contains("Worker 'worker-a' is not a member of worker group 'online'"),
                    String.valueOf(notAMember.getCause()));
            Assertions.assertEquals(version + 2, readWorkerGroups(workerB).getVersion());
        } finally {
            cancelAndAwaitRelease(jobIds);
            change(workerA, WorkerGroupChange.setGroup("online", baseGroups().get("online")));
        }
    }

    /**
     * A master that takes over reads the definition its predecessor stored and continues with it.
     * It stores the definition once more as the next version, so that a change its predecessor was
     * still storing cannot replace it.
     *
     * <p>The scenario stops the active master, so it runs on a small cluster of its own.
     */
    @Test
    public void testDefinitionIsKeptWhenAnotherMasterTakesOver() {
        String clusterName = "WorkerGroupFailoverIT_" + System.currentTimeMillis();
        int port = TestUtils.getAvailablePort(100);
        HazelcastInstanceImpl firstMaster = null;
        HazelcastInstanceImpl secondMaster = null;
        HazelcastInstanceImpl worker = null;
        try {
            firstMaster =
                    SeaTunnelServerStarter.createMasterHazelcastInstance(
                            seaTunnelConfig(clusterName, port, null));
            secondMaster =
                    SeaTunnelServerStarter.createMasterHazelcastInstance(
                            seaTunnelConfig(clusterName, port, null));
            worker =
                    SeaTunnelServerStarter.createWorkerHazelcastInstance(
                            seaTunnelConfig(clusterName, port, "worker-x"));
            awaitRegisteredWorkers(firstMaster, 1);

            change(worker, WorkerGroupChange.setGroup("X", Collections.singletonList("worker-x")));
            change(worker, WorkerGroupChange.setGroup("Y", Collections.singletonList("worker-y")));
            List<String> excluded = Collections.singletonList("worker-x");
            long versionOfFirstMaster = 4;
            Assertions.assertEquals(
                    versionOfFirstMaster,
                    change(worker, WorkerGroupChange.removeWorker("default", "worker-x"))
                            .getVersion());

            // The active master fails without a chance to hand anything over.
            firstMaster.getLifecycleService().terminate();
            firstMaster = null;
            awaitRegisteredWorkers(secondMaster, 1);

            // The new master stored the groups once more when it took them over.
            HazelcastInstanceImpl sender = worker;
            WorkerGroupSnapshot afterFailover = readWorkerGroups(sender);
            long takenOverVersion = versionOfFirstMaster + 1;
            Assertions.assertEquals(takenOverVersion, afterFailover.getVersion());
            Assertions.assertEquals(excluded, afterFailover.getExcludedFromDefault());
            Map<String, WorkerGroupDiagnostic> groupsAfterFailover =
                    afterFailover.getGroups().stream()
                            .collect(
                                    Collectors.toMap(
                                            WorkerGroupDiagnostic::getName, group -> group));
            Assertions.assertEquals(
                    new HashSet<>(Arrays.asList("default", "X", "Y")),
                    groupsAfterFailover.keySet());
            Assertions.assertEquals(
                    Collections.singleton("worker-x"), memberNames(groupsAfterFailover, "X"));
            // The exclusion is enforced by the new master as well.
            Assertions.assertTrue(groupsAfterFailover.get("default").getMembers().isEmpty());
            SeaTunnelServer newMasterServer =
                    secondMaster.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
            Address workerAddress = address(worker);
            Assertions.assertTrue(
                    newMasterServer
                            .getCoordinatorService()
                            .getResourceManager()
                            .isPlacementInWorkerGroup("X", Collections.singleton(workerAddress)));
            Assertions.assertFalse(
                    newMasterServer
                            .getCoordinatorService()
                            .getResourceManager()
                            .isPlacementInWorkerGroup(null, Collections.singleton(workerAddress)));

            // A change that the first master had accepted and not stored yet would have been
            // stored as the version after its last one. That is what the test stores here. The
            // number is taken by the version of the new master, so the write is refused and the
            // groups the new master works with stay in the cluster state.
            IMap<Long, String> storedVersions =
                    secondMaster.getMap(EngineStateStoreNames.WORKER_GROUPS);
            String storedByNewMaster = storedVersions.get(takenOverVersion);
            String lateChange =
                    WorkerGroupDefinition.of(
                                    takenOverVersion,
                                    Collections.singletonMap(
                                            "Z", Collections.singletonList("worker-x")),
                                    Collections.emptyList())
                            .toJson();
            Assertions.assertFalse(
                    newMasterServer
                            .getEngineContext()
                            .getStateStores()
                            .workerGroupStore()
                            .writeIfAbsent(takenOverVersion, lateChange));
            Assertions.assertEquals(storedByNewMaster, storedVersions.get(takenOverVersion));
            Assertions.assertEquals(
                    new HashSet<>(Arrays.asList(versionOfFirstMaster, takenOverVersion)),
                    storedVersions.keySet());

            // The new master continues the version sequence. A change that depends on the version
            // from before the takeover is refused and has to be repeated with the new one.
            CompletionException outdated =
                    Assertions.assertThrows(
                            CompletionException.class,
                            () ->
                                    change(
                                            sender,
                                            WorkerGroupChange.deleteGroup("Y")
                                                    .basedOn(versionOfFirstMaster)));
            Assertions.assertTrue(
                    findCause(outdated, WorkerGroupConflictException.class)
                            .getMessage()
                            .contains("is at version " + takenOverVersion),
                    String.valueOf(outdated.getCause()));
            Assertions.assertEquals(
                    takenOverVersion + 1,
                    change(sender, WorkerGroupChange.deleteGroup("Y").basedOn(takenOverVersion))
                            .getVersion());

            // A node that has not noticed yet that it was replaced can still store a change after
            // its first one was refused. The test stores such a version. The new master did not
            // store it and was not asked for anything: it goes on with it once it has compared
            // the stored groups with its own, which it does every few seconds.
            long versionOfLateChange = takenOverVersion + 2;
            WorkerGroupDefinition storedNow =
                    WorkerGroupDefinition.fromJson(storedVersions.get(takenOverVersion + 1));
            Map<String, Set<String>> groupsOfLateChange =
                    new LinkedHashMap<>(storedNow.getGroups());
            groupsOfLateChange.put("W", Collections.singleton("worker-x"));
            Assertions.assertFalse(
                    newMasterServer
                            .getCoordinatorService()
                            .getResourceManager()
                            .isPlacementInWorkerGroup("W", Collections.singleton(workerAddress)));
            Assertions.assertTrue(
                    newMasterServer
                            .getEngineContext()
                            .getStateStores()
                            .workerGroupStore()
                            .writeIfAbsent(
                                    versionOfLateChange,
                                    WorkerGroupDefinition.of(
                                                    versionOfLateChange,
                                                    groupsOfLateChange,
                                                    storedNow.getExcludedFromDefault())
                                            .toJson()));
            Awaitility.await()
                    .atMost(60, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            versionOfLateChange,
                                            readWorkerGroups(sender).getVersion()));
            Assertions.assertTrue(
                    newMasterServer
                            .getCoordinatorService()
                            .getResourceManager()
                            .isPlacementInWorkerGroup("W", Collections.singleton(workerAddress)));
            Assertions.assertEquals(
                    takenOverVersion + 3,
                    change(sender, WorkerGroupChange.deleteGroup("W").basedOn(versionOfLateChange))
                            .getVersion());
        } finally {
            for (HazelcastInstanceImpl node : Arrays.asList(worker, secondMaster, firstMaster)) {
                if (node != null) {
                    node.shutdown();
                }
            }
        }
    }

    /**
     * A master that takes over and cannot read the newest stored definition places no job. It does
     * not fall back to the definition before or to none: either could let a job use a worker that
     * the unreadable definition keeps for other jobs. A job that is running keeps running on the
     * slots it holds. An administrator recovers the groups, and jobs are placed again only after
     * placement was resumed. A job that is submitted while the groups are checked waits for that,
     * because jobs wait for slots on this cluster.
     *
     * <p>The scenario stops the active master, so it runs on a small cluster of its own.
     */
    @Test
    public void testUnreadableDefinitionStopsPlacementUntilItIsRecoveredAndResumed()
            throws Exception {
        String clusterName = "WorkerGroupUnreadableIT_" + System.currentTimeMillis();
        int port = TestUtils.getAvailablePort(100);
        HazelcastInstanceImpl firstMaster = null;
        HazelcastInstanceImpl secondMaster = null;
        HazelcastInstanceImpl workerX = null;
        HazelcastInstanceImpl workerY = null;
        SeaTunnelClient client = null;
        try {
            SeaTunnelConfig clusterConfig = seaTunnelConfig(clusterName, port, null);
            firstMaster = SeaTunnelServerStarter.createMasterHazelcastInstance(clusterConfig);
            secondMaster =
                    SeaTunnelServerStarter.createMasterHazelcastInstance(
                            seaTunnelConfig(clusterName, port, null));
            workerX =
                    SeaTunnelServerStarter.createWorkerHazelcastInstance(
                            seaTunnelConfig(clusterName, port, "worker-x"));
            workerY =
                    SeaTunnelServerStarter.createWorkerHazelcastInstance(
                            seaTunnelConfig(clusterName, port, "worker-y"));
            awaitRegisteredWorkers(firstMaster, 2);

            // A valid definition keeps worker x for group X, so only worker y is in default.
            change(workerX, WorkerGroupChange.setGroup("X", Collections.singletonList("worker-x")));
            Assertions.assertEquals(
                    3,
                    change(workerX, WorkerGroupChange.removeWorker("default", "worker-x"))
                            .getVersion());
            // A job runs before anything goes wrong.
            client = client(clusterName, firstMaster);
            long runningJob = submit(client, clusterConfig, "default");
            awaitRunningOnlyOn(firstMaster, runningJob, workerY);
            Set<SlotProfile> slotsBeforeFailover = grantedSlots(firstMaster, runningJob);
            Assertions.assertEquals(JOB_SLOTS, slotsBeforeFailover.size());
            // The job is on the cluster now; the client would only try to reach the old master.
            client.close();
            client = null;

            // A newer record that cannot be read is in the cluster state.
            String unreadable =
                    "{\"version\":4,\"groups\":{\"X\":[\"worker x\"]},"
                            + "\"excludedFromDefault\":[\"worker-x\"]}";
            firstMaster
                    .<Long, String>getMap(EngineStateStoreNames.WORKER_GROUPS)
                    .set(4L, unreadable);

            // The active master fails without a chance to hand anything over.
            firstMaster.getLifecycleService().terminate();
            firstMaster = null;
            awaitRegisteredWorkers(secondMaster, 2);
            HazelcastInstanceImpl newMaster = secondMaster;
            HazelcastInstanceImpl sender = workerX;
            IMap<Long, String> storedVersions =
                    newMaster.getMap(EngineStateStoreNames.WORKER_GROUPS);
            client = client(clusterName, newMaster);
            SeaTunnelClient submitter = client;

            WorkerGroupSnapshot unreadableSnapshot = readWorkerGroups(sender);
            Assertions.assertEquals(
                    WorkerGroupManager.State.UNREADABLE, unreadableSnapshot.getState());
            Assertions.assertEquals(4, unreadableSnapshot.getVersion());
            Assertions.assertTrue(unreadableSnapshot.getGroups().isEmpty());
            Assertions.assertEquals(unreadable, unreadableSnapshot.getUnreadableDocument());

            // The job that was running is restored on the slots it holds and keeps running.
            Awaitility.await()
                    .atMost(JOB_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(500, TimeUnit.MILLISECONDS)
                    .ignoreExceptions()
                    .during(PENDING_STABILITY_SECONDS, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(
                                        slotsBeforeFailover, grantedSlots(newMaster, runningJob));
                                Assertions.assertEquals(
                                        JobStatus.RUNNING, jobStatus(newMaster, runningJob));
                            });

            // No worker is used for any group: the dedicated worker x is not opened to default,
            // which an empty definition would do, and no job is accepted.
            for (String group : Arrays.asList(null, "X")) {
                for (HazelcastInstanceImpl worker : Arrays.asList(workerX, workerY)) {
                    Assertions.assertFalse(
                            resourceManager(newMaster)
                                    .isPlacementInWorkerGroup(
                                            group, Collections.singleton(address(worker))),
                            "group " + group + ", worker " + address(worker));
                }
            }
            assertSubmissionIsRejected(
                    submitter, clusterConfig, "default", "cannot be read, so no job is placed");
            assertSubmissionIsRejected(
                    submitter, clusterConfig, "X", "cannot be read, so no job is placed");
            assertOnlySlotsOfJobAreAssigned(newMaster, runningJob);

            // No change is applied, so the version is not lowered and the definition before the
            // unreadable one is not removed.
            CompletionException refused =
                    Assertions.assertThrows(
                            CompletionException.class,
                            () ->
                                    change(
                                            sender,
                                            WorkerGroupChange.addWorker("default", "worker-x")));
            Assertions.assertTrue(
                    findCause(refused, WorkerGroupConflictException.class)
                            .getMessage()
                            .contains("so the worker groups cannot be changed"),
                    String.valueOf(refused.getCause()));
            // The new master did not store a version of its own either, on top of a document
            // that nobody has recovered.
            Assertions.assertEquals(
                    new HashSet<>(Arrays.asList(2L, 3L, 4L)), storedVersions.keySet());
            Assertions.assertEquals(unreadable, storedVersions.get(4L));

            // The recovery puts version 3 back as version 5. Jobs are still not placed.
            WorkerGroupSnapshot recovering = change(sender, WorkerGroupChange.recover());
            Assertions.assertEquals(WorkerGroupManager.State.RECOVERING, recovering.getState());
            Assertions.assertEquals(5, recovering.getVersion());
            Assertions.assertEquals(
                    Collections.singletonList("worker-x"), recovering.getExcludedFromDefault());
            Assertions.assertEquals(
                    Collections.singleton("worker-x"), memberNames(groupsByName(recovering), "X"));
            Assertions.assertEquals(unreadable, recovering.getUnreadableDocument());
            Assertions.assertEquals(
                    new HashSet<>(Arrays.asList(2L, 3L, 4L, 5L)), storedVersions.keySet());
            // Jobs wait for slots on this cluster, so a job that is submitted now is accepted. It
            // gets no slot before placement is resumed. Its group is checked against the groups
            // that were recovered.
            long waitingJob = submit(submitter, clusterConfig, "default");
            assertSubmissionIsRejected(submitter, clusterConfig, "Z", "is not defined");
            Awaitility.await()
                    .atMost(CLUSTER_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(500, TimeUnit.MILLISECONDS)
                    .during(PENDING_STABILITY_SECONDS, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(
                                        JobStatus.PENDING, jobStatus(newMaster, waitingJob));
                                assertOnlySlotsOfJobAreAssigned(newMaster, runningJob);
                            });
            Awaitility.await()
                    .atMost(CLUSTER_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                PendingJobDiagnostic diagnostic =
                                        pendingDiagnostic(newMaster, waitingJob);
                                Assertions.assertNotNull(diagnostic);
                                Assertions.assertEquals(
                                        "WORKER_GROUPS_RECOVERING", diagnostic.getFailureReason());
                            });
            Assertions.assertEquals(JobStatus.RUNNING, jobStatus(newMaster, runningJob));

            // Placement is resumed for the version that was checked.
            WorkerGroupSnapshot resumed = change(workerY, WorkerGroupChange.resume().basedOn(5L));
            Assertions.assertEquals(WorkerGroupManager.State.READY, resumed.getState());
            Assertions.assertEquals(6, resumed.getVersion());
            Assertions.assertNull(resumed.getUnreadableDocument());
            Assertions.assertEquals(new HashSet<>(Arrays.asList(5L, 6L)), storedVersions.keySet());

            // Jobs are placed again, and worker x is still only used by its group: the job that
            // waited starts on worker y, once the job from before has made room there.
            cancelAndAwaitRelease(newMaster, Collections.singletonList(runningJob));
            awaitRunningOnlyOn(newMaster, waitingJob, workerY);
            long jobInX = submit(submitter, clusterConfig, "X");
            awaitRunningOnlyOn(newMaster, jobInX, workerX);
            cancelAndAwaitRelease(newMaster, Arrays.asList(waitingJob, jobInX));
        } finally {
            if (client != null) {
                client.close();
            }
            shutdown(workerX, workerY, secondMaster, firstMaster);
        }
    }

    /**
     * A running job keeps its workers when its group changes, and that still holds when another
     * master takes over afterwards. The new master restores the job on the slots it already holds,
     * although their worker has left the group, instead of waiting for a slot on a current member.
     *
     * <p>The scenario stops the active master, so it runs on a small cluster of its own.
     */
    @Test
    public void testRestoredJobKeepsItsWorkerAfterItsGroupChanged() throws Exception {
        String clusterName = "WorkerGroupRestoreIT_" + System.currentTimeMillis();
        int port = TestUtils.getAvailablePort(100);
        HazelcastInstanceImpl firstMaster = null;
        HazelcastInstanceImpl secondMaster = null;
        HazelcastInstanceImpl workerX = null;
        HazelcastInstanceImpl workerY = null;
        SeaTunnelClient client = null;
        try {
            SeaTunnelConfig clusterConfig = seaTunnelConfig(clusterName, port, null);
            firstMaster = SeaTunnelServerStarter.createMasterHazelcastInstance(clusterConfig);
            secondMaster =
                    SeaTunnelServerStarter.createMasterHazelcastInstance(
                            seaTunnelConfig(clusterName, port, null));
            workerX =
                    SeaTunnelServerStarter.createWorkerHazelcastInstance(
                            seaTunnelConfig(clusterName, port, "worker-x"));
            workerY =
                    SeaTunnelServerStarter.createWorkerHazelcastInstance(
                            seaTunnelConfig(clusterName, port, "worker-y"));
            awaitRegisteredWorkers(firstMaster, 2);
            change(workerX, WorkerGroupChange.setGroup("G", Collections.singletonList("worker-x")));

            client = client(clusterName, firstMaster);
            long jobId = submit(client, clusterConfig, "G");
            awaitRunningOnlyOn(firstMaster, jobId, workerX);
            Set<SlotProfile> slotsBeforeFailover = grantedSlots(firstMaster, jobId);
            Assertions.assertEquals(JOB_SLOTS, slotsBeforeFailover.size());
            // The job is on the cluster now; the client would only try to reach the old master.
            client.close();
            client = null;

            // The group moves to worker y while the job runs on worker x.
            change(workerY, WorkerGroupChange.addWorker("G", "worker-y"));
            change(workerY, WorkerGroupChange.removeWorker("G", "worker-x"));

            // The active master fails without a chance to hand anything over.
            firstMaster.getLifecycleService().terminate();
            firstMaster = null;
            awaitRegisteredWorkers(secondMaster, 2);

            // The new master knows that worker x has left the group ...
            HazelcastInstanceImpl newMaster = secondMaster;
            Assertions.assertFalse(
                    resourceManager(newMaster)
                            .isPlacementInWorkerGroup(
                                    "G", Collections.singleton(address(workerX))));
            // ... and still hands the restored job the slots it held there: the same worker, slot
            // and allocation. A slot requested anew would be another allocation, on worker y.
            Awaitility.await()
                    .atMost(JOB_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(500, TimeUnit.MILLISECONDS)
                    .ignoreExceptions()
                    .during(PENDING_STABILITY_SECONDS, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(
                                        slotsBeforeFailover, grantedSlots(newMaster, jobId));
                                Assertions.assertEquals(
                                        JobStatus.RUNNING, jobStatus(newMaster, jobId));
                            });
            cancelAndAwaitRelease(newMaster, Collections.singletonList(jobId));
        } finally {
            if (client != null) {
                client.close();
            }
            shutdown(workerX, workerY, secondMaster, firstMaster);
        }
    }

    /**
     * A request that reaches a node other than the active master is forwarded to it. The service
     * behind the REST endpoint is called here on a standby master and on a worker, and a rejection
     * raised on the active master has to come back as the exception that the endpoint turns into
     * its status code.
     *
     * <p>A standby master needs a second master, so the scenario runs on a cluster of its own.
     */
    @Test
    public void testRequestToANodeThatIsNotTheActiveMasterIsForwarded() {
        String clusterName = "WorkerGroupForwardIT_" + System.currentTimeMillis();
        int port = TestUtils.getAvailablePort(100);
        HazelcastInstanceImpl activeMaster = null;
        HazelcastInstanceImpl standbyMaster = null;
        HazelcastInstanceImpl worker = null;
        try {
            activeMaster =
                    SeaTunnelServerStarter.createMasterHazelcastInstance(
                            seaTunnelConfig(clusterName, port, null));
            standbyMaster =
                    SeaTunnelServerStarter.createMasterHazelcastInstance(
                            seaTunnelConfig(clusterName, port, null));
            worker =
                    SeaTunnelServerStarter.createWorkerHazelcastInstance(
                            seaTunnelConfig(clusterName, port, "worker-x"));
            awaitRegisteredWorkers(activeMaster, 1);
            Assertions.assertFalse(server(standbyMaster).isMasterNode());

            WorkerGroupService onStandby =
                    new WorkerGroupService(standbyMaster.node.getNodeEngine());
            WorkerGroupService onWorker = new WorkerGroupService(worker.node.getNodeEngine());
            Assertions.assertEquals(1, onStandby.getWorkerGroups().getVersion());

            // POST /worker-groups/X, POST /worker-groups/X/workers/worker-y?version=2 and
            // DELETE /worker-groups/default/workers/worker-x?version=3
            Assertions.assertEquals(
                    2, onStandby.addOrReplace("/X", NO_QUERY, body("[\"worker-x\"]")).getVersion());
            Assertions.assertEquals(
                    3, onWorker.addOrReplace("/X/workers/worker-y", version(2), null).getVersion());
            Assertions.assertEquals(
                    4, onStandby.remove("/default/workers/worker-x", version(3)).getVersion());

            // The active master holds the result of all three changes.
            WorkerGroupSnapshot onActive =
                    new WorkerGroupService(activeMaster.node.getNodeEngine()).getWorkerGroups();
            Assertions.assertEquals(4, onActive.getVersion());
            Assertions.assertEquals(
                    new HashSet<>(Arrays.asList("worker-x", "worker-y")),
                    memberNames(groupsByName(onActive), "X"));
            Assertions.assertEquals(
                    Collections.singletonList("worker-x"), onActive.getExcludedFromDefault());

            // 409, 404 and 400: each rejection arrives as itself, not wrapped by the transport.
            WorkerGroupConflictException outdated =
                    Assertions.assertThrows(
                            WorkerGroupConflictException.class,
                            () -> onStandby.remove("/X", version(1)));
            Assertions.assertTrue(
                    outdated.getMessage().contains("is at version 4"), outdated.getMessage());
            WorkerGroupNotFoundException notAMember =
                    Assertions.assertThrows(
                            WorkerGroupNotFoundException.class,
                            () -> onWorker.remove("/X/workers/worker-z", NO_QUERY));
            Assertions.assertTrue(
                    notAMember
                            .getMessage()
                            .contains("Worker 'worker-z' is not a member of worker group 'X'"),
                    notAMember.getMessage());
            IllegalArgumentException builtIn =
                    Assertions.assertThrows(
                            IllegalArgumentException.class,
                            () -> onStandby.remove("/default", NO_QUERY));
            Assertions.assertTrue(
                    builtIn.getMessage().contains("is the built-in worker group"),
                    builtIn.getMessage());
            Assertions.assertEquals(4, onWorker.getWorkerGroups().getVersion());
        } finally {
            shutdown(worker, standbyMaster, activeMaster);
        }
    }

    /**
     * With IMap persistence on the engine maps, the definition survives a stop of every node: the
     * master of the restarted cluster reads it back from the external storage, takes it over as the
     * next version and continues from there.
     */
    @Test
    public void testDefinitionIsRestoredAfterEveryNodeStoppedWithImapPersistence(
            @TempDir Path imapStorage) {
        String clusterName = "WorkerGroupRestartIT_" + System.currentTimeMillis();
        int port = TestUtils.getAvailablePort(100);
        HazelcastInstanceImpl masterNode = null;
        HazelcastInstanceImpl worker = null;
        try {
            masterNode =
                    SeaTunnelServerStarter.createMasterHazelcastInstance(
                            persistentConfig(clusterName, port, null, imapStorage));
            worker =
                    SeaTunnelServerStarter.createWorkerHazelcastInstance(
                            persistentConfig(clusterName, port, "worker-x", imapStorage));
            awaitRegisteredWorkers(masterNode, 1);
            change(worker, WorkerGroupChange.setGroup("X", Collections.singletonList("worker-x")));
            change(worker, WorkerGroupChange.setGroup("Y", Collections.singletonList("worker-y")));
            Assertions.assertEquals(
                    4,
                    change(worker, WorkerGroupChange.removeWorker("default", "worker-x"))
                            .getVersion());

            // No node keeps running, so the memory of the cluster cannot carry the definition over.
            worker.shutdown();
            worker = null;
            masterNode.shutdown();
            masterNode = null;

            masterNode =
                    SeaTunnelServerStarter.createMasterHazelcastInstance(
                            persistentConfig(clusterName, port, null, imapStorage));
            worker =
                    SeaTunnelServerStarter.createWorkerHazelcastInstance(
                            persistentConfig(clusterName, port, "worker-x", imapStorage));
            awaitRegisteredWorkers(masterNode, 1);

            WorkerGroupSnapshot restored = readWorkerGroups(worker);
            Assertions.assertEquals(5, restored.getVersion());
            Assertions.assertEquals(
                    Collections.singletonList("worker-x"), restored.getExcludedFromDefault());
            Map<String, WorkerGroupDiagnostic> restoredGroups = groupsByName(restored);
            Assertions.assertEquals(
                    new HashSet<>(Arrays.asList("default", "X", "Y")), restoredGroups.keySet());
            Assertions.assertEquals(
                    Collections.singleton("worker-x"), memberNames(restoredGroups, "X"));
            Assertions.assertEquals(
                    Collections.singleton("worker-y"), memberNames(restoredGroups, "Y"));

            // The restored definition decides the placement on the restarted cluster.
            Set<Address> restartedWorker = Collections.singleton(address(worker));
            Assertions.assertTrue(
                    resourceManager(masterNode).isPlacementInWorkerGroup("X", restartedWorker));
            Assertions.assertFalse(
                    resourceManager(masterNode).isPlacementInWorkerGroup(null, restartedWorker));

            // The next change continues the version sequence instead of starting over.
            Assertions.assertEquals(
                    6, change(worker, WorkerGroupChange.deleteGroup("Y").basedOn(5L)).getVersion());
        } finally {
            shutdown(worker, masterNode);
        }
    }

    /** The groups every test of the shared cluster starts from. */
    private static Map<String, List<String>> baseGroups() {
        Map<String, List<String>> groups = new LinkedHashMap<>();
        groups.put("A", Arrays.asList("worker-a", "worker-b"));
        groups.put("B", Arrays.asList("worker-b", "worker-c"));
        groups.put("shared-1", Collections.singletonList("worker-b"));
        groups.put("shared-2", Collections.singletonList("worker-b"));
        groups.put("late", Collections.singletonList("worker-d"));
        groups.put("online", Collections.singletonList("worker-a"));
        return groups;
    }

    /** Reads the worker groups from the master through another node. */
    private static WorkerGroupSnapshot readWorkerGroups(HazelcastInstanceImpl from) {
        return (WorkerGroupSnapshot)
                NodeEngineUtil.sendOperationToMasterNode(
                                from.node.getNodeEngine(), new GetWorkerGroupsOperation())
                        .join();
    }

    /** Applies one change on the master through another node. */
    private static WorkerGroupSnapshot change(
            HazelcastInstanceImpl from, WorkerGroupChange change) {
        return (WorkerGroupSnapshot)
                NodeEngineUtil.sendOperationToMasterNode(
                                from.node.getNodeEngine(), new UpdateWorkerGroupsOperation(change))
                        .join();
    }

    /** Submits the fixture job and expects that the cluster rejects it for the given reason. */
    private static void assertSubmissionIsRejected(
            SeaTunnelClient client,
            SeaTunnelConfig clusterConfig,
            String workerGroup,
            String expectedReason) {
        Exception rejected =
                Assertions.assertThrows(
                        Exception.class, () -> submit(client, clusterConfig, workerGroup));
        String message = ExceptionUtils.getMessage(rejected);
        Assertions.assertTrue(message.contains(expectedReason), message);
    }

    /** Checks that no job but the given one was given a slot. */
    private static void assertOnlySlotsOfJobAreAssigned(
            HazelcastInstanceImpl masterNode, long jobId) {
        List<SlotProfile> slots = assignedSlots(masterNode);
        Assertions.assertEquals(JOB_SLOTS, slots.size(), String.valueOf(slots));
        Assertions.assertTrue(
                slots.stream().allMatch(slot -> slot.getOwnerJobID() == jobId),
                String.valueOf(slots));
    }

    private static <T extends Throwable> T findCause(Throwable failure, Class<T> expectedType) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (expectedType.isInstance(cause)) {
                return expectedType.cast(cause);
            }
        }
        throw new AssertionError("Expected a " + expectedType.getSimpleName(), failure);
    }

    private static Set<String> memberNames(
            Map<String, WorkerGroupDiagnostic> groups, String group) {
        return groups.get(group).getMembers().stream()
                .map(WorkerGroupMemberDiagnostic::getName)
                .collect(Collectors.toSet());
    }

    private static Map<String, WorkerGroupDiagnostic> groupsByName(WorkerGroupSnapshot snapshot) {
        return snapshot.getGroups().stream()
                .collect(Collectors.toMap(WorkerGroupDiagnostic::getName, group -> group));
    }

    /** The query of a request that depends on the version the caller read. */
    private static Map<String, String> version(long version) {
        return Collections.singletonMap("version", String.valueOf(version));
    }

    private static byte[] body(String json) {
        return json.getBytes(StandardCharsets.UTF_8);
    }

    /** Connects a client to the cluster through the given masters. */
    private static SeaTunnelClient client(String clusterName, HazelcastInstanceImpl... masters) {
        ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
        clientConfig.setClusterName(TestUtils.getClusterName(clusterName));
        clientConfig
                .getNetworkConfig()
                .setAddresses(
                        Arrays.stream(masters)
                                .map(WorkerGroupPlacementIT::address)
                                .map(address -> address.getHost() + ":" + address.getPort())
                                .collect(Collectors.toList()));
        clientConfig.getNetworkConfig().setConnectionTimeout(10_000);
        return new SeaTunnelClient(clientConfig);
    }

    private long submit(String workerGroup) throws Exception {
        return submit(engineClient, masterConfig, workerGroup);
    }

    /** Submits the fixture job with the given worker group to the cluster of the client. */
    private static long submit(
            SeaTunnelClient client, SeaTunnelConfig clusterConfig, String workerGroup)
            throws Exception {
        JobConfig jobConfig = new JobConfig();
        jobConfig.setName("worker-group-" + workerGroup);
        ClientJobProxy job =
                client.createExecutionContext(
                                TestUtils.getResource(CONF_FILE),
                                Collections.singletonList("worker_group=" + workerGroup),
                                jobConfig,
                                clusterConfig)
                        .execute();
        return job.getJobId();
    }

    private void awaitRunningOnlyOn(long jobId, HazelcastInstanceImpl... allowedWorkers) {
        awaitRunningOnlyOn(master, jobId, allowedWorkers);
    }

    /**
     * Waits until the job runs with all its slots according to the given master, and checks that
     * every slot is on an allowed worker.
     */
    private static void awaitRunningOnlyOn(
            HazelcastInstanceImpl masterNode, long jobId, HazelcastInstanceImpl... allowedWorkers) {
        Set<Address> allowed =
                Arrays.stream(allowedWorkers)
                        .map(WorkerGroupPlacementIT::address)
                        .collect(Collectors.toSet());
        Awaitility.await()
                .atMost(JOB_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(500, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertEquals(
                                    JobStatus.RUNNING, jobStatus(masterNode, jobId));
                            List<SlotProfile> slots = assignedSlotsForJob(masterNode, jobId);
                            Assertions.assertEquals(
                                    JOB_SLOTS,
                                    slots.size(),
                                    "Unexpected slot count for job " + jobId + ": " + slots);
                            Assertions.assertTrue(
                                    slots.stream()
                                            .allMatch(slot -> allowed.contains(slot.getWorker())),
                                    "Job "
                                            + jobId
                                            + " may only use "
                                            + allowed
                                            + ", but got: "
                                            + slots);
                        });
    }

    private void cancelAndAwaitRelease(List<Long> jobIds) throws Exception {
        cancelAndAwaitRelease(master, jobIds);
    }

    private static void cancelAndAwaitRelease(HazelcastInstanceImpl masterNode, List<Long> jobIds)
            throws Exception {
        for (long jobId : jobIds) {
            try {
                server(masterNode)
                        .getCoordinatorService()
                        .cancelJob(jobId)
                        .get(30, TimeUnit.SECONDS);
            } catch (Exception e) {
                log.warn("Cancel job {} failed; continuing with teardown", jobId, e);
            }
        }
        Awaitility.await()
                .atMost(CLUSTER_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(500, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            for (long jobId : jobIds) {
                                Assertions.assertTrue(
                                        assignedSlotsForJob(masterNode, jobId).isEmpty(),
                                        "Job " + jobId + " still owns slots after cancellation");
                            }
                        });
    }

    private PendingJobDiagnostic pendingDiagnostic(long jobId) {
        return pendingDiagnostic(master, jobId);
    }

    private static PendingJobDiagnostic pendingDiagnostic(
            HazelcastInstanceImpl masterNode, long jobId) {
        List<PendingJobDiagnostic> pendingJobs =
                server(masterNode)
                        .getCoordinatorService()
                        .getPendingJobs(Collections.emptyMap(), jobId, 0)
                        .getPendingJobs();
        return pendingJobs.isEmpty() ? null : pendingJobs.get(0);
    }

    private JobStatus jobStatus(long jobId) {
        return jobStatus(master, jobId);
    }

    private static JobStatus jobStatus(HazelcastInstanceImpl masterNode, long jobId) {
        return server(masterNode).getCoordinatorService().getJobStatus(jobId);
    }

    private List<SlotProfile> assignedSlotsForJob(long jobId) {
        return assignedSlotsForJob(master, jobId);
    }

    private static List<SlotProfile> assignedSlotsForJob(
            HazelcastInstanceImpl masterNode, long jobId) {
        return assignedSlots(masterNode).stream()
                .filter(slot -> slot.getOwnerJobID() == jobId)
                .collect(Collectors.toList());
    }

    private List<SlotProfile> assignedSlotsOn(HazelcastInstanceImpl worker) {
        Address workerAddress = address(worker);
        return assignedSlots(master).stream()
                .filter(slot -> workerAddress.equals(slot.getWorker()))
                .collect(Collectors.toList());
    }

    private static List<SlotProfile> assignedSlots(HazelcastInstanceImpl masterNode) {
        return resourceManager(masterNode).getAssignedSlots(Collections.emptyMap());
    }

    /**
     * The slots the given master handed to the job. Empty while that master has not granted them,
     * which is the case for a master that has only just started to restore the job.
     */
    private static Set<SlotProfile> grantedSlots(HazelcastInstanceImpl masterNode, long jobId) {
        JobMaster jobMaster = server(masterNode).getCoordinatorService().getJobMaster(jobId);
        if (jobMaster == null) {
            return Collections.emptySet();
        }
        return jobMaster.getPhysicalPlan().getPreApplyResourceFutures().values().stream()
                .map(CompletableFuture::join)
                .collect(Collectors.toSet());
    }

    private void awaitRegisteredWorkers(int expectedCount) {
        awaitRegisteredWorkers(master, expectedCount);
    }

    /**
     * Waits until the given node is the active master and knows the expected workers. A node that
     * is still taking over answers with an exception, which only means "not yet".
     */
    private static void awaitRegisteredWorkers(
            HazelcastInstanceImpl masterNode, int expectedCount) {
        Awaitility.await()
                .atMost(CLUSTER_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(500, TimeUnit.MILLISECONDS)
                .ignoreExceptions()
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expectedCount,
                                        resourceManager(masterNode)
                                                .workerCount(Collections.emptyMap())));
    }

    private SeaTunnelServer server() {
        return server(master);
    }

    private static SeaTunnelServer server(HazelcastInstanceImpl node) {
        return node.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
    }

    private static ResourceManager resourceManager(HazelcastInstanceImpl masterNode) {
        return server(masterNode).getCoordinatorService().getResourceManager();
    }

    private static Address address(HazelcastInstanceImpl node) {
        return node.getCluster().getLocalMember().getAddress();
    }

    /** Stops the nodes that were started; a test passes null for a node it never reached. */
    private static void shutdown(HazelcastInstanceImpl... nodes) {
        for (HazelcastInstanceImpl node : nodes) {
            if (node != null) {
                node.shutdown();
            }
        }
    }

    private SeaTunnelConfig seaTunnelConfig(String workerName) {
        return seaTunnelConfig(testClusterName, hazelcastPort, workerName);
    }

    /**
     * Builds the config of one node. Only the feature switch is configured; the groups are defined
     * at runtime.
     *
     * @param clusterName cluster the node joins
     * @param port first Hazelcast port of that cluster
     * @param workerName name of the worker, or null for a master
     */
    private static SeaTunnelConfig seaTunnelConfig(
            String clusterName, int port, String workerName) {
        Config hazelcastConfig = Config.loadFromString(hazelcastConfig(port));
        hazelcastConfig.setClusterName(TestUtils.getClusterName(clusterName));

        SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        seaTunnelConfig.setHazelcastConfig(hazelcastConfig);
        // Placement does not need the REST endpoint, and disabling it avoids contending for the
        // fixed HTTP port with other test classes.
        seaTunnelConfig.getEngineConfig().getHttpConfig().setEnabled(false);
        // A REJECT scheduler would fail a job that has to wait for a member or for capacity.
        seaTunnelConfig.getEngineConfig().setScheduleStrategy(ScheduleStrategy.WAIT);
        seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setDynamicSlot(false);
        seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setSlotNum(WORKER_SLOTS);
        seaTunnelConfig.getEngineConfig().setWorkerName(workerName);

        WorkerGroupConfig workerGroupConfig = new WorkerGroupConfig();
        workerGroupConfig.setEnabled(true);
        seaTunnelConfig.getEngineConfig().setWorkerGroupConfig(workerGroupConfig);
        return seaTunnelConfig;
    }

    /**
     * Builds the config of one node whose engine maps are persisted in a local directory, the way
     * {@code map.engine*.map-store} is configured in {@code hazelcast.yaml}.
     *
     * @param clusterName cluster the node joins
     * @param port first Hazelcast port of that cluster
     * @param workerName name of the worker, or null for a master
     * @param imapStorage directory that outlives the nodes
     */
    private static SeaTunnelConfig persistentConfig(
            String clusterName, int port, String workerName, Path imapStorage) {
        SeaTunnelConfig seaTunnelConfig = seaTunnelConfig(clusterName, port, workerName);
        Properties properties = new Properties();
        // "hdfs" is the file based IMap storage; file:/// keeps it on the local file system.
        properties.setProperty("type", "hdfs");
        properties.setProperty("namespace", imapStorage.toString());
        properties.setProperty("clusterName", TestUtils.getClusterName(clusterName));
        properties.setProperty("fs.defaultFS", "file:///");
        MapStoreConfig mapStoreConfig =
                new MapStoreConfig()
                        .setEnabled(true)
                        .setInitialLoadMode(MapStoreConfig.InitialLoadMode.EAGER)
                        .setFactoryClassName(FileMapStoreFactory.class.getName())
                        .setProperties(properties);
        seaTunnelConfig
                .getHazelcastConfig()
                .addMapConfig(new MapConfig("engine*").setMapStoreConfig(mapStoreConfig));
        return seaTunnelConfig;
    }

    private static String hazelcastConfig(int hazelcastPort) {
        return "hazelcast:\n"
                + "  cluster-name: seatunnel\n"
                + "  network:\n"
                + "    rest-api:\n"
                + "      enabled: true\n"
                + "      endpoint-groups:\n"
                + "        CLUSTER_WRITE:\n"
                + "          enabled: true\n"
                + "    join:\n"
                + "      tcp-ip:\n"
                + "        enabled: true\n"
                + "        member-list:\n"
                + "          - localhost\n"
                + "    port:\n"
                + "      auto-increment: true\n"
                + "      port-count: 100\n"
                + "      port: "
                + hazelcastPort
                + "\n"
                + "\n"
                + "  properties:\n"
                + "    hazelcast.invocation.max.retry.count: 200\n"
                + "    hazelcast.tcp.join.port.try.count: 30\n"
                + "    hazelcast.invocation.retry.pause.millis: 2000\n"
                + "    hazelcast.slow.operation.detector.stacktrace.logging.enabled: true\n"
                + "    hazelcast.logging.type: log4j2\n"
                + "    hazelcast.operation.generic.thread.count: 200\n";
    }
}
