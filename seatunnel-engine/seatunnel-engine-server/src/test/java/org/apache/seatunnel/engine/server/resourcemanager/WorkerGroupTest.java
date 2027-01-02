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

import org.apache.seatunnel.api.options.EnvCommonOptions;
import org.apache.seatunnel.common.utils.ReflectionUtils;
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.server.HttpConfig;
import org.apache.seatunnel.engine.common.config.server.WorkerGroupConfig;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;
import org.apache.seatunnel.engine.server.AbstractSeaTunnelServerTest;
import org.apache.seatunnel.engine.server.CoordinatorService;
import org.apache.seatunnel.engine.server.TestUtils;
import org.apache.seatunnel.engine.server.common.statestore.EngineStateStoreNames;
import org.apache.seatunnel.engine.server.common.statestore.workergroup.WorkerGroupStateStore;
import org.apache.seatunnel.engine.server.common.statestore.workergroup.hazelcast.HazelcastWorkerGroupStateStore;
import org.apache.seatunnel.engine.server.dag.physical.PhysicalPlan;
import org.apache.seatunnel.engine.server.dag.physical.PhysicalVertex;
import org.apache.seatunnel.engine.server.dag.physical.SubPlan;
import org.apache.seatunnel.engine.server.diagnostic.PendingDiagnosticsCollector;
import org.apache.seatunnel.engine.server.diagnostic.PendingJobDiagnostic;
import org.apache.seatunnel.engine.server.diagnostic.WorkerGroupDiagnostic;
import org.apache.seatunnel.engine.server.diagnostic.WorkerGroupMemberDiagnostic;
import org.apache.seatunnel.engine.server.diagnostic.WorkerGroupSnapshot;
import org.apache.seatunnel.engine.server.diagnostic.WorkerResourceDiagnostic;
import org.apache.seatunnel.engine.server.diagnostic.WorkerResourceSnapshot;
import org.apache.seatunnel.engine.server.execution.PendingJobInfo;
import org.apache.seatunnel.engine.server.execution.PendingSourceState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.master.JobMaster;
import org.apache.seatunnel.engine.server.resourcemanager.group.WorkerGroupChange;
import org.apache.seatunnel.engine.server.resourcemanager.group.WorkerGroupConflictException;
import org.apache.seatunnel.engine.server.resourcemanager.group.WorkerGroupDefinition;
import org.apache.seatunnel.engine.server.resourcemanager.group.WorkerGroupManager;
import org.apache.seatunnel.engine.server.resourcemanager.group.WorkerGroupNotFoundException;
import org.apache.seatunnel.engine.server.resourcemanager.resource.CPU;
import org.apache.seatunnel.engine.server.resourcemanager.resource.Memory;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;
import org.apache.seatunnel.engine.server.rest.RestConstant;
import org.apache.seatunnel.engine.server.rest.service.UpdateTagsService;
import org.apache.seatunnel.engine.server.rest.service.WorkerGroupService;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import com.hazelcast.cluster.Address;
import com.hazelcast.map.IMap;
import com.hazelcast.spi.impl.NodeEngineImpl;

import java.nio.charset.StandardCharsets;
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static io.restassured.RestAssured.given;
import static org.awaitility.Awaitility.await;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;

/**
 * Worker group scheduling on a single node named {@code worker-a}.
 *
 * <p>The groups are defined through the REST service before the tests run: the node is a member of
 * group {@code A} and is removed from the built-in default group, so a slot can only be granted
 * through group {@code A}. Group {@code B} is defined but has no registered member. A test that
 * changes the groups puts them back. The feature is disabled in every other test class, which
 * covers the disabled path.
 */
public class WorkerGroupTest extends AbstractSeaTunnelServerTest<WorkerGroupTest> {

    private static final String WORKER_NAME = "worker-a";

    private static final String MEMBERS_OF_A = "[\"worker-a\"]";

    private static final String MEMBERS_OF_B = "[\"worker-not-registered\"]";

    private static final Map<String, String> NO_QUERY = Collections.emptyMap();

    private static final int HTTP_PORT = TestUtils.getAvailablePort();

    private ResourceManager resourceManager;

    private WorkerGroupService workerGroupService;

    private final long jobId = 7;

    @BeforeAll
    public void before() {
        super.before();
        resourceManager = server.getCoordinatorService().getResourceManager();
        server.getSlotService();
        workerGroupService = new WorkerGroupService((NodeEngineImpl) nodeEngine);

        // A new cluster defines nothing: only the built-in group exists. The version is 1,
        // because the master stored that when it took the definition over.
        WorkerGroupSnapshot initial = workerGroupService.getWorkerGroups();
        Assertions.assertTrue(initial.isEnabled());
        Assertions.assertEquals(1, initial.getVersion());
        Assertions.assertEquals(
                Collections.singletonList("default"),
                initial.getGroups().stream()
                        .map(WorkerGroupDiagnostic::getName)
                        .collect(Collectors.toList()));
        Assertions.assertTrue(initial.getExcludedFromDefault().isEmpty());

        // One request per group and per worker, the way an administrator sends them.
        Assertions.assertEquals(2, post("/A", MEMBERS_OF_A).getVersion());
        Assertions.assertEquals(3, post("/B", MEMBERS_OF_B).getVersion());
        Assertions.assertEquals(4, delete("/default/workers/" + WORKER_NAME).getVersion());
    }

    @Override
    public SeaTunnelConfig loadSeaTunnelConfig() {
        SeaTunnelConfig seaTunnelConfig = super.loadSeaTunnelConfig();
        seaTunnelConfig.getEngineConfig().setWorkerName(WORKER_NAME);
        // Only the switch is configured. The groups themselves are defined through the API.
        WorkerGroupConfig workerGroupConfig = new WorkerGroupConfig();
        workerGroupConfig.setEnabled(true);
        seaTunnelConfig.getEngineConfig().setWorkerGroupConfig(workerGroupConfig);
        // One test sends real HTTP requests, the others call the service behind the endpoint.
        HttpConfig httpConfig = seaTunnelConfig.getEngineConfig().getHttpConfig();
        httpConfig.setEnabled(true);
        httpConfig.setPort(HTTP_PORT);
        httpConfig.setEnableDynamicPort(false);
        return seaTunnelConfig;
    }

    /** Sends {@code POST /worker-groups{path}}; the body may be null for a request without one. */
    private WorkerGroupSnapshot post(String path, String body) {
        return post(path, NO_QUERY, body);
    }

    private WorkerGroupSnapshot post(String path, Map<String, String> query, String body) {
        return workerGroupService.addOrReplace(
                path, query, body == null ? new byte[0] : body.getBytes(StandardCharsets.UTF_8));
    }

    /** Sends {@code DELETE /worker-groups{path}}. */
    private WorkerGroupSnapshot delete(String path) {
        return workerGroupService.remove(path, NO_QUERY);
    }

    /** Puts back the groups every test starts from, whatever a test left behind. */
    private void restoreBaseGroups() {
        WorkerGroupSnapshot snapshot = workerGroupService.getWorkerGroups();
        for (WorkerGroupDiagnostic group : snapshot.getGroups()) {
            if (!group.isBuiltIn() && !Arrays.asList("A", "B").contains(group.getName())) {
                delete("/" + group.getName());
            }
        }
        post("/A", MEMBERS_OF_A);
        post("/B", MEMBERS_OF_B);
        if (!snapshot.getExcludedFromDefault().contains(WORKER_NAME)) {
            delete("/default/workers/" + WORKER_NAME);
        }
    }

    private long currentVersion() {
        return workerGroupService.getWorkerGroups().getVersion();
    }

    /**
     * The definition a master that takes over would read: the stored one with the highest version.
     */
    private WorkerGroupDefinition storedDefinition() {
        return WorkerGroupDefinition.fromJson(
                server.getEngineContext()
                        .getStateStores()
                        .workerGroupStore()
                        .readAll()
                        .lastEntry()
                        .getValue());
    }

    private static void assertMessageContains(Throwable error, String expected) {
        Assertions.assertTrue(error.getMessage().contains(expected), error.getMessage());
    }

    @Override
    protected String getHazelcastConfig() {
        return super.getHazelcastConfig()
                + "  member-attributes:\n"
                + "    team:\n"
                + "      type: string\n"
                + "      value: team1\n";
    }

    @Test
    public void testWorkerNameReachesTheMasterWithTheWorkerTags() {
        await().atMost(30, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        1, resourceManager.getRegisterWorker().size()));
        WorkerProfile workerProfile =
                resourceManager.getRegisterWorker().values().iterator().next();

        Assertions.assertEquals(WORKER_NAME, WorkerGroupManager.workerName(workerProfile));
        Assertions.assertEquals("team1", workerProfile.getAttributes().get("team"));
    }

    @Test
    public void testSlotIsGrantedThroughTheGroupOfTheWorker() throws Exception {
        Assertions.assertDoesNotThrow(() -> applyAndRelease(null, "A"));
    }

    @Test
    public void testGroupWithoutRegisteredMemberHasNoCandidate() {
        NoEnoughResourceException error =
                Assertions.assertThrows(
                        NoEnoughResourceException.class, () -> applyAndRelease(null, "B"));
        Assertions.assertTrue(error.getMessage().contains("worker group 'B'"), error.getMessage());
    }

    @Test
    public void testWorkerExcludedFromDefaultIsReservedForItsGroups() {
        // A request that names no group, through either method, uses the default group.
        Assertions.assertThrows(NoEnoughResourceException.class, () -> applyAndRelease(null, null));
        Assertions.assertThrows(
                NoEnoughResourceException.class, () -> applyAndRelease(null, "default"));
        Assertions.assertThrows(
                NoEnoughResourceException.class,
                () ->
                        resourceManager
                                .applyResources(
                                        jobId,
                                        Collections.singletonList(
                                                new ResourceProfile(CPU.of(0), Memory.of(100))),
                                        null)
                                .get());
    }

    @Test
    public void testGroupAndTagFilterMustBothMatch() {
        Map<String, String> matchingTag = Collections.singletonMap("team", "team1");
        Map<String, String> otherTag = Collections.singletonMap("team", "team2");

        Assertions.assertDoesNotThrow(() -> applyAndRelease(matchingTag, "A"));
        Assertions.assertThrows(
                NoEnoughResourceException.class, () -> applyAndRelease(otherTag, "A"));
        Assertions.assertThrows(
                NoEnoughResourceException.class, () -> applyAndRelease(matchingTag, "B"));
    }

    @Test
    public void testJobInGroupRunsAndJobInDefaultGroupFindsNoWorker() {
        long groupJobId = 701;
        submitJob(
                        groupJobId,
                        "batch_fake_to_console.conf",
                        Collections.singletonMap(EnvCommonOptions.WORKER_GROUP.key(), "A"))
                .join();
        await().atMost(120, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        JobStatus.FINISHED,
                                        server.getCoordinatorService().getJobStatus(groupJobId)));

        // The same job without a group is accepted, but the only worker is excluded from default.
        long defaultJobId = 702;
        submitJob(defaultJobId, "batch_fake_to_console.conf", Collections.emptyMap()).join();
        await().atMost(120, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        JobStatus.FAILED,
                                        server.getCoordinatorService().getJobStatus(defaultJobId)));
    }

    @Test
    public void testJobNamingUndefinedGroupIsRejectedAtSubmission() {
        long unknownGroupJobId = 703;
        CompletionException error =
                Assertions.assertThrows(
                        CompletionException.class,
                        () ->
                                submitJob(
                                                unknownGroupJobId,
                                                "batch_fake_to_console.conf",
                                                Collections.singletonMap(
                                                        EnvCommonOptions.WORKER_GROUP.key(), "C"))
                                        .join());

        Assertions.assertTrue(
                error.getMessage()
                        .contains("`worker_group = \"C\"`, but this worker group is not defined"),
                error.getMessage());
        // A rejected submission leaves no job behind.
        Assertions.assertNull(server.getCoordinatorService().getJobMaster(unknownGroupJobId));
        Assertions.assertNull(
                nodeEngine
                        .getHazelcastInstance()
                        .getMap(Constant.IMAP_RUNNING_JOB_INFO)
                        .get(unknownGroupJobId));
    }

    @Test
    public void testUpdateTagsKeepsWorkerNameAndCannotChangeIt() {
        UpdateTagsService updateTagsService = new UpdateTagsService((NodeEngineImpl) nodeEngine);
        WorkerGroupConfig workerGroupConfig =
                server.getSeaTunnelConfig().getEngineConfig().getWorkerGroupConfig();
        Map<String, String> originalTags =
                new HashMap<>(nodeEngine.getLocalMember().getAttributes());
        try {
            updateTagsService.updateTags("{\"team\":\"team9\"}".getBytes(StandardCharsets.UTF_8));

            Map<String, String> updatedTags = nodeEngine.getLocalMember().getAttributes();
            Assertions.assertEquals("team9", updatedTags.get("team"));
            Assertions.assertEquals(WORKER_NAME, updatedTags.get(Constant.WORKER_NAME_ATTRIBUTE));

            IllegalArgumentException error =
                    Assertions.assertThrows(
                            IllegalArgumentException.class,
                            () ->
                                    updateTagsService.updateTags(
                                            ("{\""
                                                            + Constant.WORKER_NAME_ATTRIBUTE
                                                            + "\":\"worker-z\"}")
                                                    .getBytes(StandardCharsets.UTF_8)));
            Assertions.assertTrue(
                    error.getMessage().contains("reserved for the worker name"),
                    error.getMessage());
            Assertions.assertEquals(
                    WORKER_NAME,
                    nodeEngine
                            .getLocalMember()
                            .getAttributes()
                            .get(Constant.WORKER_NAME_ATTRIBUTE));

            // The request format of the Web UI replaces the tags of the same node, so the name is
            // protected there in the same way.
            String uuid = nodeEngine.getLocalMember().getUuid().toString();
            updateTagsService.updateLocalMemberTags(
                    ("{\"uuid\":\"" + uuid + "\",\"tags\":{\"team\":\"team7\"}}")
                            .getBytes(StandardCharsets.UTF_8));
            Assertions.assertEquals(
                    "team7", nodeEngine.getLocalMember().getAttributes().get("team"));
            Assertions.assertEquals(
                    WORKER_NAME,
                    nodeEngine
                            .getLocalMember()
                            .getAttributes()
                            .get(Constant.WORKER_NAME_ATTRIBUTE));
            IllegalArgumentException structuredError =
                    Assertions.assertThrows(
                            IllegalArgumentException.class,
                            () ->
                                    updateTagsService.updateLocalMemberTags(
                                            ("{\"uuid\":\""
                                                            + uuid
                                                            + "\",\"tags\":{\""
                                                            + Constant.WORKER_NAME_ATTRIBUTE
                                                            + "\":\"worker-z\"}}")
                                                    .getBytes(StandardCharsets.UTF_8)));
            Assertions.assertTrue(
                    structuredError.getMessage().contains("reserved for the worker name"),
                    structuredError.getMessage());

            // A worker of a cluster with separate masters has a name, but worker groups are
            // only enabled on the masters. Its name is protected in the same way.
            workerGroupConfig.setEnabled(false);
            updateTagsService.updateTags("{\"team\":\"team8\"}".getBytes(StandardCharsets.UTF_8));
            Assertions.assertEquals(
                    WORKER_NAME,
                    nodeEngine
                            .getLocalMember()
                            .getAttributes()
                            .get(Constant.WORKER_NAME_ATTRIBUTE));
            Assertions.assertThrows(
                    IllegalArgumentException.class,
                    () ->
                            updateTagsService.updateTags(
                                    ("{\"" + Constant.WORKER_NAME_ATTRIBUTE + "\":\"worker-z\"}")
                                            .getBytes(StandardCharsets.UTF_8)));
        } finally {
            workerGroupConfig.setEnabled(true);
            originalTags.remove(Constant.WORKER_NAME_ATTRIBUTE);
            StringBuilder json = new StringBuilder("{");
            originalTags.forEach(
                    (key, value) -> {
                        if (json.length() > 1) {
                            json.append(',');
                        }
                        json.append('"').append(key).append("\":\"").append(value).append('"');
                    });
            updateTagsService.updateTags(
                    json.append('}').toString().getBytes(StandardCharsets.UTF_8));
        }
    }

    @Test
    public void testWorkerGroupSnapshotListsMembersAndTheirRegistration() {
        WorkerGroupSnapshot snapshot = workerGroupService.getWorkerGroups();

        Assertions.assertTrue(snapshot.isAvailable());
        Assertions.assertTrue(snapshot.isEnabled());
        Assertions.assertTrue(snapshot.getVersion() >= 1, "version " + snapshot.getVersion());
        Assertions.assertEquals(
                Collections.singletonList(WORKER_NAME), snapshot.getExcludedFromDefault());
        Assertions.assertEquals(
                Arrays.asList("default", "A", "B"),
                snapshot.getGroups().stream()
                        .map(WorkerGroupDiagnostic::getName)
                        .collect(Collectors.toList()));

        // The only worker is excluded from the built-in group.
        WorkerGroupDiagnostic defaultGroup = snapshot.getGroups().get(0);
        Assertions.assertTrue(defaultGroup.isBuiltIn());
        Assertions.assertTrue(defaultGroup.getMembers().isEmpty());

        WorkerGroupDiagnostic groupA = snapshot.getGroups().get(1);
        Assertions.assertFalse(groupA.isBuiltIn());
        Assertions.assertEquals(1, groupA.getRegisteredMembers());
        WorkerGroupMemberDiagnostic memberA = groupA.getMembers().get(0);
        Assertions.assertEquals(WORKER_NAME, memberA.getName());
        Assertions.assertTrue(memberA.isRegistered());
        Assertions.assertEquals(
                String.valueOf(nodeEngine.getLocalMember().getAddress()), memberA.getAddress());

        // A member that has not registered is listed as offline.
        WorkerGroupDiagnostic groupB = snapshot.getGroups().get(2);
        Assertions.assertEquals(0, groupB.getRegisteredMembers());
        WorkerGroupMemberDiagnostic memberB = groupB.getMembers().get(0);
        Assertions.assertEquals("worker-not-registered", memberB.getName());
        Assertions.assertFalse(memberB.isRegistered());
        Assertions.assertNull(memberB.getAddress());
    }

    @Test
    public void testWorkerResourceSnapshotReportsWorkerNameAndGroups() {
        WorkerResourceSnapshot snapshot =
                PendingDiagnosticsCollector.collectWorkerResourceSnapshot(resourceManager);

        Assertions.assertEquals(1, snapshot.getWorkers().size());
        WorkerResourceDiagnostic worker = snapshot.getWorkers().get(0);
        Assertions.assertEquals(WORKER_NAME, worker.getWorkerName());
        Assertions.assertEquals(Collections.singletonList("A"), worker.getWorkerGroups());
    }

    @Test
    public void testPendingDiagnosticExplainsWhyTheGroupHasNoCandidate() {
        // No registered worker is a member of group B.
        PendingJobDiagnostic noMember = collectPendingDiagnostic("B", Collections.emptyMap());
        Assertions.assertEquals("B", noMember.getWorkerGroup());
        Assertions.assertEquals("NO_REGISTERED_WORKER_IN_GROUP", noMember.getFailureReason());
        Assertions.assertTrue(
                noMember.getFailureMessage().contains("worker group 'B'"),
                noMember.getFailureMessage());

        // Group A has a registered member, but the job's tag filter does not match it.
        PendingJobDiagnostic noTagMatch =
                collectPendingDiagnostic("A", Collections.singletonMap("team", "team2"));
        Assertions.assertEquals(
                "NO_GROUP_MEMBER_MATCHES_TAG_FILTER", noTagMatch.getFailureReason());
        Assertions.assertTrue(
                noTagMatch.getFailureMessage().contains("has 1 registered member(s)"),
                noTagMatch.getFailureMessage());

        // With a candidate worker the reason of the slot requests is kept.
        PendingJobDiagnostic hasCandidate =
                collectPendingDiagnostic("A", Collections.singletonMap("team", "team1"));
        Assertions.assertEquals("A", hasCandidate.getWorkerGroup());
        Assertions.assertEquals("RESOURCE_NOT_ENOUGH", hasCandidate.getFailureReason());
    }

    @Test
    public void testMalformedOrOutdatedRequestIsRejectedAndChangesNothing() {
        long version = currentVersion();

        // Based on a version that is no longer current.
        WorkerGroupConflictException outdated =
                Assertions.assertThrows(
                        WorkerGroupConflictException.class,
                        () ->
                                post(
                                        "/A/workers/worker-x",
                                        Collections.singletonMap(
                                                "version", String.valueOf(version - 1)),
                                        null));
        assertMessageContains(
                outdated,
                "is at version "
                        + version
                        + ", but the request is based on version "
                        + (version - 1));

        // A misspelled parameter would otherwise apply the change without the version check.
        assertMessageContains(
                Assertions.assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                post(
                                        "/A/workers/worker-x",
                                        Collections.singletonMap("verison", "1"),
                                        null)),
                "Unknown query parameter 'verison'");
        assertMessageContains(
                Assertions.assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                post(
                                        "/A/workers/worker-x",
                                        Collections.singletonMap("version", "latest"),
                                        null)),
                "'version' must be the version returned by GET /worker-groups");

        // A request that lost its body must not remove every member of the group.
        for (String body : Arrays.asList(null, "{\"workers\":[\"worker-a\"]}", "\"worker-a\"")) {
            assertMessageContains(
                    Assertions.assertThrows(IllegalArgumentException.class, () -> post("/A", body)),
                    "The request body must be a JSON array with the worker names of the group");
        }
        assertMessageContains(
                Assertions.assertThrows(IllegalArgumentException.class, () -> post("/A", "[1, 2]")),
                "The request body must only contain worker names as strings");

        // The built-in group has no member list and cannot be deleted.
        assertMessageContains(
                Assertions.assertThrows(
                        IllegalArgumentException.class, () -> post("/default", MEMBERS_OF_A)),
                "'default' is the built-in worker group and cannot be created, replaced or deleted");
        assertMessageContains(
                Assertions.assertThrows(IllegalArgumentException.class, () -> delete("/default")),
                "'default' is the built-in worker group and cannot be created, replaced or deleted");

        // A path that lost its last part must not be read as the shorter request: an empty worker
        // name behind /A/workers/ must not delete group A.
        for (String path :
                Arrays.asList(
                        null, "", "/", "/A/", "/A/workers", "/A/workers/", "//workers/worker-a")) {
            assertMessageContains(
                    Assertions.assertThrows(IllegalArgumentException.class, () -> delete(path)),
                    "names neither a worker group nor a worker of a group");
        }
        assertMessageContains(
                Assertions.assertThrows(
                        IllegalArgumentException.class, () -> post("/A/members/worker-x", null)),
                "Use /worker-groups/{group} for a group and "
                        + "/worker-groups/{group}/workers/{worker} for one of its workers");

        // Something that does not exist is reported, so that a misspelled name is noticed.
        assertMessageContains(
                Assertions.assertThrows(WorkerGroupNotFoundException.class, () -> delete("/C")),
                "Worker group 'C' is not defined");
        assertMessageContains(
                Assertions.assertThrows(
                        WorkerGroupNotFoundException.class,
                        () -> post("/C/workers/worker-a", null)),
                "Worker group 'C' is not defined");
        assertMessageContains(
                Assertions.assertThrows(
                        WorkerGroupNotFoundException.class, () -> delete("/A/workers/worker-x")),
                "Worker 'worker-x' is not a member of worker group 'A'");

        WorkerGroupSnapshot snapshot = workerGroupService.getWorkerGroups();
        Assertions.assertEquals(version, snapshot.getVersion());
        Assertions.assertEquals(
                Arrays.asList("default", "A", "B"),
                snapshot.getGroups().stream()
                        .map(WorkerGroupDiagnostic::getName)
                        .collect(Collectors.toList()));
        Assertions.assertEquals(
                Collections.singletonList(WORKER_NAME), snapshot.getExcludedFromDefault());
        Assertions.assertEquals(
                Collections.singletonList(WORKER_NAME),
                snapshot.getGroups().get(1).getMembers().stream()
                        .map(WorkerGroupMemberDiagnostic::getName)
                        .collect(Collectors.toList()));
    }

    @Test
    public void testChangeTakesEffectForTheNextSlotRequestAndIsStored() throws Exception {
        long version = currentVersion();
        Assertions.assertThrows(NoEnoughResourceException.class, () -> applyAndRelease(null, "C"));
        Assertions.assertThrows(NoEnoughResourceException.class, () -> applyAndRelease(null, null));
        try {
            // A new group is created without naming the groups that exist.
            WorkerGroupSnapshot created = post("/C", MEMBERS_OF_A);
            Assertions.assertEquals(version + 1, created.getVersion());
            Assertions.assertEquals(
                    Arrays.asList("default", "A", "B", "C"),
                    created.getGroups().stream()
                            .map(WorkerGroupDiagnostic::getName)
                            .collect(Collectors.toList()));
            // No restart: the new group is used right away.
            Assertions.assertDoesNotThrow(() -> applyAndRelease(null, "C"));

            // The worker goes back into the built-in group with one request.
            WorkerGroupSnapshot putBack = post("/default/workers/" + WORKER_NAME, null);
            Assertions.assertEquals(version + 2, putBack.getVersion());
            Assertions.assertTrue(putBack.getExcludedFromDefault().isEmpty());
            Assertions.assertDoesNotThrow(() -> applyAndRelease(null, null));

            // Requests that ask for what is already there change nothing.
            Assertions.assertEquals(version + 2, post("/C", MEMBERS_OF_A).getVersion());
            Assertions.assertEquals(
                    version + 2, post("/default/workers/" + WORKER_NAME, null).getVersion());
            Assertions.assertEquals(
                    version + 2, post("/C/workers/" + WORKER_NAME, null).getVersion());

            // A request based on the current version is applied.
            WorkerGroupSnapshot added =
                    post(
                            "/C/workers/worker-later",
                            Collections.singletonMap("version", String.valueOf(version + 2)),
                            null);
            Assertions.assertEquals(version + 3, added.getVersion());

            // The document in the cluster state is what a master that takes over reads. Each
            // version has its own entry, and only the latest and the one before it are kept.
            Assertions.assertEquals(
                    new HashSet<>(Arrays.asList(version + 2, version + 3)),
                    nodeEngine
                            .getHazelcastInstance()
                            .<Long, String>getMap(EngineStateStoreNames.WORKER_GROUPS)
                            .keySet());
            WorkerGroupDefinition stored = storedDefinition();
            Assertions.assertEquals(version + 3, stored.getVersion());
            Assertions.assertEquals(
                    Arrays.asList(WORKER_NAME, "worker-later"),
                    new ArrayList<>(stored.getGroups().get("C")));
            Assertions.assertTrue(stored.getExcludedFromDefault().isEmpty());

            // A group that no job uses is deleted with one request.
            WorkerGroupSnapshot deleted = delete("/C");
            Assertions.assertEquals(version + 4, deleted.getVersion());
            Assertions.assertEquals(
                    Arrays.asList("default", "A", "B"),
                    deleted.getGroups().stream()
                            .map(WorkerGroupDiagnostic::getName)
                            .collect(Collectors.toList()));
        } finally {
            restoreBaseGroups();
        }
        Assertions.assertThrows(NoEnoughResourceException.class, () -> applyAndRelease(null, "C"));
        Assertions.assertThrows(NoEnoughResourceException.class, () -> applyAndRelease(null, null));
    }

    @Test
    public void testStoreKeepsEveryVersionUntilItIsToldToRemoveThem() {
        IMap<Long, String> map =
                nodeEngine.getHazelcastInstance().getMap("WorkerGroupTest_definitionVersions");
        try {
            WorkerGroupStateStore store = new HazelcastWorkerGroupStateStore(() -> map);
            Assertions.assertTrue(store.readAll().isEmpty());

            Assertions.assertTrue(store.writeIfAbsent(1, "first"));
            Assertions.assertTrue(store.writeIfAbsent(2, "second"));
            Assertions.assertTrue(store.writeIfAbsent(3, "third"));
            // A write neither overwrites nor removes an entry, and the versions come back in order.
            Assertions.assertEquals(
                    Arrays.asList(1L, 2L, 3L), new ArrayList<>(store.readAll().keySet()));
            Assertions.assertEquals("third", store.readAll().lastEntry().getValue());

            // A version is stored once. A second node that stores another document under it is
            // told that it came too late, and the document of the first one stays.
            Assertions.assertFalse(store.writeIfAbsent(3, "third of another node"));
            Assertions.assertEquals("third", store.readAll().get(3L));
            // The same document again is the same write, repeated after an answer that got lost.
            Assertions.assertTrue(store.writeIfAbsent(3, "third"));
            Assertions.assertEquals(
                    Arrays.asList(1L, 2L, 3L), new ArrayList<>(store.readAll().keySet()));

            store.removeVersionsBelow(2);
            Assertions.assertEquals(new HashSet<>(Arrays.asList(2L, 3L)), map.keySet());

            // An older version that is in the map again, as it can be after the external storage
            // restored it, does not become the latest one.
            map.set(1L, "first");
            Assertions.assertEquals("third", store.readAll().lastEntry().getValue());

            // A document that cannot be read stays where it is when a higher version is written.
            // Whether it may go is not for the store to decide.
            map.set(9L, "unreadable");
            Assertions.assertTrue(store.writeIfAbsent(10, "recovered"));
            Assertions.assertEquals(
                    Arrays.asList(1L, 2L, 3L, 9L, 10L), new ArrayList<>(store.readAll().keySet()));
            Assertions.assertEquals("unreadable", store.readAll().get(9L));

            store.removeVersionsBelow(10);
            Assertions.assertEquals(Collections.singleton(10L), map.keySet());
        } finally {
            map.destroy();
        }
    }

    /**
     * The newest stored definition cannot be read when the master reads it. Over HTTP an
     * administrator sees that no job is placed, recovers the groups, changes them and resumes
     * placement. Until then no slot is granted and no job is accepted.
     */
    @Test
    public void testUnreadableDefinitionIsRecoveredAndResumedOverHttp() {
        String url = "http://localhost:" + HTTP_PORT;
        String groupsUrl = url + RestConstant.REST_URL_WORKER_GROUPS;
        String recoverUrl = url + RestConstant.REST_URL_RECOVER_WORKER_GROUPS;
        String resumeUrl = url + RestConstant.REST_URL_RESUME_WORKER_GROUPS;
        IMap<Long, String> storedVersions =
                nodeEngine.getHazelcastInstance().getMap(EngineStateStoreNames.WORKER_GROUPS);
        WorkerGroupManager manager = resourceManager.getWorkerGroupManager();
        int version = (int) currentVersion();
        String unreadable =
                "{\"version\":"
                        + (version + 1)
                        + ",\"groups\":{\"bad name\":[\"worker-a\"]},\"excludedFromDefault\":[]}";
        try {
            // While everything can be read there is nothing to recover or to resume.
            given().post(recoverUrl)
                    .then()
                    .statusCode(409)
                    .body("message", containsString("so there is nothing to recover"));
            given().post(resumeUrl)
                    .then()
                    .statusCode(409)
                    .body("message", containsString("so there is nothing to resume"));
            given().get(groupsUrl).then().statusCode(200).body("state", equalTo("READY"));

            // A newer document that cannot be read is in the cluster state when the master reads
            // the definition, as it does when it takes over.
            Set<Long> versionsBefore = new HashSet<>(storedVersions.keySet());
            storedVersions.set((long) version + 1, unreadable);
            manager.load();

            given().get(groupsUrl)
                    .then()
                    .statusCode(200)
                    .body("enabled", equalTo(true))
                    .body("state", equalTo("UNREADABLE"))
                    .body("version", equalTo(version + 1))
                    .body("groups.size()", equalTo(0))
                    .body("unreadableVersion", equalTo(version + 1))
                    .body("unreadableDocument", equalTo(unreadable));
            // The worker is a member of group A, but no slot is granted in any group.
            for (String group : Arrays.asList("A", "B", null)) {
                NoEnoughResourceException noSlot =
                        Assertions.assertThrows(
                                NoEnoughResourceException.class,
                                () -> applyAndRelease(null, group));
                assertMessageContains(noSlot, "cannot be read, so no job is placed");
            }
            Assertions.assertFalse(
                    resourceManager.isPlacementInWorkerGroup(
                            "A", Collections.singleton(nodeEngine.getLocalMember().getAddress())));
            assertSubmissionIsRejected(708, "cannot be read, so no job is placed");
            PendingJobDiagnostic unreadableDiagnostic =
                    collectPendingDiagnostic("A", Collections.emptyMap());
            Assertions.assertEquals(
                    "WORKER_GROUPS_UNREADABLE", unreadableDiagnostic.getFailureReason());
            Assertions.assertTrue(
                    unreadableDiagnostic.getFailureMessage().contains("/recover-worker-groups"),
                    unreadableDiagnostic.getFailureMessage());
            Assertions.assertTrue(
                    PendingDiagnosticsCollector.collectWorkerResourceSnapshot(resourceManager)
                            .getWorkers()
                            .get(0)
                            .getWorkerGroups()
                            .isEmpty());
            // The groups cannot be changed and placement cannot be resumed. Nothing stored changes.
            given().post(groupsUrl + "/A/workers/worker-x")
                    .then()
                    .statusCode(409)
                    .body("status", equalTo("fail"))
                    .body("message", containsString("so the worker groups cannot be changed"));
            given().delete(groupsUrl + "/B").then().statusCode(409);
            given().post(resumeUrl)
                    .then()
                    .statusCode(409)
                    .body("message", containsString("Recover the worker groups first"));
            given().post(recoverUrl + "/A")
                    .then()
                    .statusCode(400)
                    .body("message", containsString("applies to all worker groups"));
            given().post(recoverUrl + "?version=" + version)
                    .then()
                    .statusCode(409)
                    .body("message", containsString("is at version " + (version + 1)));
            versionsBefore.add((long) version + 1);
            Assertions.assertEquals(versionsBefore, storedVersions.keySet());

            // The recovery puts the groups of the version before back, as a new version.
            given().post(recoverUrl + "?version=" + (version + 1))
                    .then()
                    .statusCode(200)
                    .body("state", equalTo("RECOVERING"))
                    .body("version", equalTo(version + 2))
                    .body("groups.name", equalTo(Arrays.asList("default", "A", "B")))
                    .body("groups.find { it.name == 'A' }.members.name", hasItem(WORKER_NAME))
                    .body("excludedFromDefault", hasItem(WORKER_NAME))
                    .body("unreadableVersion", equalTo(version + 1))
                    .body("unreadableDocument", equalTo(unreadable));
            versionsBefore.add((long) version + 2);
            Assertions.assertEquals(versionsBefore, storedVersions.keySet());
            // Jobs are still not placed, although the groups are listed again. A job that gets no
            // slot fails on this cluster instead of waiting, so a new job is still rejected.
            NoEnoughResourceException held =
                    Assertions.assertThrows(
                            NoEnoughResourceException.class, () -> applyAndRelease(null, "A"));
            assertMessageContains(held, "are being recovered at version " + (version + 2));
            assertSubmissionIsRejected(709, "are being recovered at version " + (version + 2));
            Assertions.assertEquals(
                    "WORKER_GROUPS_RECOVERING",
                    collectPendingDiagnostic("A", Collections.emptyMap()).getFailureReason());
            given().post(recoverUrl)
                    .then()
                    .statusCode(409)
                    .body("message", containsString("already being recovered"));

            // The groups are changed as usual while they are checked.
            given().post(groupsUrl + "/A/workers/worker-x")
                    .then()
                    .statusCode(200)
                    .body("state", equalTo("RECOVERING"))
                    .body("version", equalTo(version + 3));
            given().delete(groupsUrl + "/A/workers/worker-x")
                    .then()
                    .statusCode(200)
                    .body("state", equalTo("RECOVERING"))
                    .body("version", equalTo(version + 4))
                    .body("unreadableDocument", equalTo(unreadable));

            // Placement is resumed for the version that was checked, and only for that one.
            given().post(resumeUrl + "?version=" + (version + 3))
                    .then()
                    .statusCode(409)
                    .body("message", containsString("is at version " + (version + 4)));
            given().post(resumeUrl + "?version=" + (version + 4))
                    .then()
                    .statusCode(200)
                    .body("state", equalTo("READY"))
                    .body("version", equalTo(version + 5))
                    .body("excludedFromDefault", hasItem(WORKER_NAME))
                    .body("unreadableDocument", nullValue());
            Assertions.assertDoesNotThrow(() -> applyAndRelease(null, "A"));
            // The worker is still kept out of the built-in group, as before the document was lost.
            Assertions.assertThrows(
                    NoEnoughResourceException.class, () -> applyAndRelease(null, null));
            // The versions that were replaced are gone, the document that could not be read too.
            Assertions.assertEquals(
                    new HashSet<>(Arrays.asList((long) version + 4, (long) version + 5)),
                    storedVersions.keySet());
            Assertions.assertEquals(version + 5, storedDefinition().getVersion());
        } finally {
            // The other tests share this server, so it must not stay without placement.
            if (manager.getState() == WorkerGroupManager.State.UNREADABLE) {
                workerGroupService.recover(null, NO_QUERY);
            }
            if (manager.getState() == WorkerGroupManager.State.RECOVERING) {
                workerGroupService.resume(null, NO_QUERY);
            }
            restoreBaseGroups();
        }
    }

    /** Submits a job without a worker group and expects that it is rejected and leaves no job. */
    private void assertSubmissionIsRejected(long rejectedJobId, String expectedMessage) {
        CompletionException rejected =
                Assertions.assertThrows(
                        CompletionException.class,
                        () ->
                                submitJob(
                                                rejectedJobId,
                                                "batch_fake_to_console.conf",
                                                Collections.emptyMap())
                                        .join());
        assertMessageContains(rejected, expectedMessage);
        assertMessageContains(rejected, "Submit the job again after that.");
        Assertions.assertNull(server.getCoordinatorService().getJobMaster(rejectedJobId));
    }

    @Test
    public void testGroupUsedByAJobCannotBeDeletedButItsMembersCanChange() {
        long runningJobId = 704;
        submitJob(
                        runningJobId,
                        "stream_fake_to_console.conf",
                        Collections.singletonMap(EnvCommonOptions.WORKER_GROUP.key(), "A"))
                .join();
        try {
            await().atMost(120, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            JobStatus.RUNNING,
                                            server.getCoordinatorService()
                                                    .getJobStatus(runningJobId)));

            WorkerGroupConflictException inUse =
                    Assertions.assertThrows(WorkerGroupConflictException.class, () -> delete("/A"));
            assertMessageContains(
                    inUse, "Worker group 'A' is used by running or pending jobs [704]");

            // Taking the worker out of the group is allowed and leaves the running job alone.
            delete("/A/workers/" + WORKER_NAME);
            Assertions.assertThrows(
                    NoEnoughResourceException.class, () -> applyAndRelease(null, "A"));
            await().during(3, TimeUnit.SECONDS)
                    .atMost(20, TimeUnit.SECONDS)
                    .until(
                            () ->
                                    JobStatus.RUNNING.equals(
                                            server.getCoordinatorService()
                                                    .getJobStatus(runningJobId)));
        } finally {
            server.getCoordinatorService().cancelJob(runningJobId).join();
            await().atMost(120, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            JobStatus.CANCELED,
                                            server.getCoordinatorService()
                                                    .getJobStatus(runningJobId)));
            restoreBaseGroups();
        }
    }

    /**
     * The scheduler starts a job without a lock shared with the deletion of a group: it adds the
     * job to the running jobs and removes it from the pending jobs. A deletion that has read one of
     * the two collections at that moment must still find the job.
     */
    @Test
    public void testGroupCannotBeDeletedWhileItsOnlyJobStartsRunning() {
        long startingJobId = 706;
        JobMaster jobMaster = Mockito.mock(JobMaster.class);
        Mockito.when(jobMaster.getWorkerGroup()).thenReturn("B");
        Map<Long, PendingJobInfo> pendingJobs = new ConcurrentHashMap<>();
        Map<Long, JobMaster> runningJobs = new ConcurrentHashMap<>();
        pendingJobs.put(startingJobId, new PendingJobInfo(PendingSourceState.SUBMIT, jobMaster));
        AtomicBoolean started = new AtomicBoolean();
        Runnable startJob =
                () -> {
                    if (started.compareAndSet(false, true)) {
                        runningJobs.put(startingJobId, jobMaster);
                        pendingJobs.remove(startingJobId);
                    }
                };
        long version = currentVersion();
        try {
            // The job is started right after the deletion read the first of the two collections,
            // whichever that is.
            WorkerGroupConflictException inUse =
                    Assertions.assertThrows(
                            WorkerGroupConflictException.class,
                            () ->
                                    resourceManager
                                            .getWorkerGroupManager()
                                            .update(
                                                    WorkerGroupChange.deleteGroup("B"),
                                                    () ->
                                                            CoordinatorService.jobIdsByWorkerGroup(
                                                                    readThen(pendingJobs, startJob),
                                                                    readThen(runningJobs, startJob),
                                                                    () -> true),
                                                    () -> true));
            assertMessageContains(
                    inUse, "Worker group 'B' is used by running or pending jobs [706]");
            Assertions.assertTrue(runningJobs.containsKey(startingJobId));
            Assertions.assertFalse(pendingJobs.containsKey(startingJobId));
            assertGroupBIsUnchanged(version);
        } finally {
            restoreBaseGroups();
        }
    }

    /**
     * A node that stops being the active master empties its job collections. A deletion that reads
     * them at that moment finds no job and must not take that for a group nobody uses.
     */
    @Test
    public void testGroupCannotBeDeletedByANodeThatStopsBeingTheActiveMaster() {
        JobMaster jobMaster = Mockito.mock(JobMaster.class);
        Mockito.when(jobMaster.getWorkerGroup()).thenReturn("B");
        Map<Long, PendingJobInfo> pendingJobs = new ConcurrentHashMap<>();
        Map<Long, JobMaster> runningJobs = new ConcurrentHashMap<>();
        runningJobs.put(707L, jobMaster);
        AtomicBoolean activeMaster = new AtomicBoolean(true);
        Runnable stepDown =
                () -> {
                    if (activeMaster.compareAndSet(true, false)) {
                        pendingJobs.clear();
                        runningJobs.clear();
                    }
                };
        long version = currentVersion();
        try {
            WorkerGroupConflictException notActive =
                    Assertions.assertThrows(
                            WorkerGroupConflictException.class,
                            () ->
                                    resourceManager
                                            .getWorkerGroupManager()
                                            .update(
                                                    WorkerGroupChange.deleteGroup("B"),
                                                    () ->
                                                            CoordinatorService.jobIdsByWorkerGroup(
                                                                    readThen(pendingJobs, stepDown),
                                                                    readThen(runningJobs, stepDown),
                                                                    activeMaster::get),
                                                    activeMaster::get));
            assertMessageContains(notActive, "This node is not the active master any more");
            assertGroupBIsUnchanged(version);
        } finally {
            restoreBaseGroups();
        }
    }

    /**
     * A job collection whose reader gets what is in it when it is first looked at, with {@code
     * afterRead} run before that look returns. For the reader, {@code afterRead} happens right
     * after it read this collection and before it reads the next one.
     */
    private static <V> Map<Long, V> readThen(Map<Long, V> jobs, Runnable afterRead) {
        AtomicReference<Map<Long, V>> read = new AtomicReference<>();
        return new AbstractMap<Long, V>() {
            @Override
            public Set<Map.Entry<Long, V>> entrySet() {
                if (read.compareAndSet(null, new HashMap<>(jobs))) {
                    afterRead.run();
                }
                return read.get().entrySet();
            }
        };
    }

    /** Group B is still defined at the given version, on the master and in the cluster state. */
    private void assertGroupBIsUnchanged(long version) {
        WorkerGroupSnapshot snapshot = workerGroupService.getWorkerGroups();
        Assertions.assertEquals(version, snapshot.getVersion());
        Assertions.assertTrue(
                snapshot.getGroups().stream().anyMatch(group -> "B".equals(group.getName())));
        WorkerGroupDefinition stored = storedDefinition();
        Assertions.assertEquals(version, stored.getVersion());
        Assertions.assertEquals(
                Collections.singletonList("worker-not-registered"),
                new ArrayList<>(stored.getGroups().get("B")));
    }

    /**
     * The same changes over HTTP: the method and the path select the change, and the status code
     * tells a malformed request (400) from something that does not exist (404) and from a change
     * that does not fit the current state (409).
     */
    @Test
    public void testGroupsAreChangedOverHttp() {
        String url = "http://localhost:" + HTTP_PORT + RestConstant.REST_URL_WORKER_GROUPS;
        int version = given().get(url).then().statusCode(200).extract().path("version");
        try {
            given().body("[\"worker-h1\", \"worker-h2\"]")
                    .post(url + "/H")
                    .then()
                    .statusCode(200)
                    .body("version", equalTo(version + 1))
                    .body("groups.name", hasItem("H"))
                    .body("groups.find { it.name == 'H' }.members.name.size()", equalTo(2));
            given().post(url + "/H/workers/worker-h3")
                    .then()
                    .statusCode(200)
                    .body("version", equalTo(version + 2))
                    .body("groups.find { it.name == 'H' }.members.name", hasItem("worker-h3"));
            given().delete(url + "/H/workers/worker-h1?version=" + (version + 2))
                    .then()
                    .statusCode(200)
                    .body("version", equalTo(version + 3))
                    .body("groups.find { it.name == 'H' }.members.name", not(hasItem("worker-h1")));
            given().delete(url + "/default/workers/worker-h2")
                    .then()
                    .statusCode(200)
                    .body("excludedFromDefault", hasItem("worker-h2"));
            given().post(url + "/default/workers/worker-h2")
                    .then()
                    .statusCode(200)
                    .body("version", equalTo(version + 5))
                    .body("excludedFromDefault", not(hasItem("worker-h2")));

            // 409: the definition moved on since the version the request names.
            given().post(url + "/H/workers/worker-h4?version=" + version)
                    .then()
                    .statusCode(409)
                    .body("status", equalTo("fail"))
                    .body("message", containsString("is at version " + (version + 5)));
            // 404: the worker is not a member, the group is not defined.
            given().delete(url + "/H/workers/worker-h1")
                    .then()
                    .statusCode(404)
                    .body("status", equalTo("fail"))
                    .body("message", containsString("is not a member of worker group 'H'"));
            given().post(url + "/HH/workers/worker-h1")
                    .then()
                    .statusCode(404)
                    .body("message", containsString("Worker group 'HH' is not defined"));
            // 400: the request itself is wrong. The path without a worker name behind /workers/
            // must not delete the group, and a POST without a body must not empty it.
            given().delete(url + "/H/workers/").then().statusCode(400);
            given().post(url + "/H").then().statusCode(400);
            given().post(url).then().statusCode(400);
            given().delete(url).then().statusCode(400);
            given().get(url + "/H")
                    .then()
                    .statusCode(400)
                    .body("message", containsString("use GET /worker-groups"));
            given().get(url)
                    .then()
                    .statusCode(200)
                    .body("version", equalTo(version + 5))
                    .body("groups.find { it.name == 'H' }.members.name.size()", equalTo(2));

            given().delete(url + "/H")
                    .then()
                    .statusCode(200)
                    .body("version", equalTo(version + 6))
                    .body("groups.name", not(hasItem("H")));
            given().delete(url + "/H").then().statusCode(404);
        } finally {
            restoreBaseGroups();
        }
    }

    /**
     * Another node stores a version of the definition, as a master does when it takes over, while
     * this node still acts as the active master. The next change of this node was made for the same
     * version number. It must not replace what the other node stored: the request is answered with
     * 409, and this node goes on with the stored definition.
     */
    @Test
    public void testChangeOvertakenByAnotherMasterIsAnsweredWithAConflictOverHttp() {
        String url = "http://localhost:" + HTTP_PORT + RestConstant.REST_URL_WORKER_GROUPS;
        IMap<Long, String> storedVersions =
                nodeEngine.getHazelcastInstance().getMap(EngineStateStoreNames.WORKER_GROUPS);
        int version = (int) currentVersion();
        WorkerGroupDefinition stored = storedDefinition();
        Map<String, Set<String>> groupsOfOtherMaster = new LinkedHashMap<>(stored.getGroups());
        groupsOfOtherMaster.put("M", Collections.singleton("worker-m1"));
        String storedByOtherMaster =
                WorkerGroupDefinition.of(
                                version + 1, groupsOfOtherMaster, stored.getExcludedFromDefault())
                        .toJson();
        // This node must not find the version of the other node on its own before the change
        // arrives, so its periodic check does not run during this test.
        AbstractResourceManager checkedManager = (AbstractResourceManager) resourceManager;
        boolean checkWasRunning = checkedManager.stopWorkerGroupCheck();
        try {
            storedVersions.set((long) version + 1, storedByOtherMaster);

            given().body("[\"worker-n1\"]")
                    .post(url + "/N")
                    .then()
                    .statusCode(409)
                    .body("status", equalTo("fail"))
                    .body(
                            "message",
                            containsString(
                                    "another version of the worker group definition was stored "
                                            + "in the meantime, as happens when another master "
                                            + "takes over. The definition is at version "
                                            + (version + 1)
                                            + " now."));
            // Nothing replaced the version of the other node, and this node works with it now.
            Assertions.assertEquals(storedByOtherMaster, storedVersions.get((long) version + 1));
            Assertions.assertEquals(version + 1, storedDefinition().getVersion());
            given().get(url)
                    .then()
                    .statusCode(200)
                    .body("version", equalTo(version + 1))
                    .body("groups.name", hasItem("M"))
                    .body("groups.name", not(hasItem("N")));

            // The change is repeated and is applied to the definition as it is now.
            given().body("[\"worker-n1\"]")
                    .post(url + "/N")
                    .then()
                    .statusCode(200)
                    .body("version", equalTo(version + 2))
                    .body("groups.name", hasItem("M"))
                    .body("groups.name", hasItem("N"));
            Assertions.assertEquals(version + 2, storedDefinition().getVersion());
        } finally {
            if (checkWasRunning) {
                checkedManager.startWorkerGroupCheck();
            }
            restoreBaseGroups();
        }
    }

    /**
     * A version that another node stored reaches this node without any request: the active master
     * compares the stored definition with its own every few seconds. That is how it learns of a
     * change that a node stored which had not noticed yet that it was replaced.
     */
    @Test
    public void testActiveMasterFollowsAVersionThatAnotherNodeStored() {
        String url = "http://localhost:" + HTTP_PORT + RestConstant.REST_URL_WORKER_GROUPS;
        IMap<Long, String> storedVersions =
                nodeEngine.getHazelcastInstance().getMap(EngineStateStoreNames.WORKER_GROUPS);
        int version = (int) currentVersion();
        WorkerGroupDefinition stored = storedDefinition();
        Map<String, Set<String>> groupsOfOtherNode = new LinkedHashMap<>(stored.getGroups());
        groupsOfOtherNode.put("M", Collections.singleton(WORKER_NAME));
        try {
            Assertions.assertThrows(
                    NoEnoughResourceException.class, () -> applyAndRelease(null, "M"));
            storedVersions.set(
                    (long) version + 1,
                    WorkerGroupDefinition.of(
                                    version + 1, groupsOfOtherNode, stored.getExcludedFromDefault())
                            .toJson());

            await().atMost(
                            6 * AbstractResourceManager.WORKER_GROUP_CHECK_INTERVAL_MILLIS,
                            TimeUnit.MILLISECONDS)
                    .untilAsserted(() -> Assertions.assertEquals(version + 1, currentVersion()));
            given().get(url)
                    .then()
                    .statusCode(200)
                    .body("state", equalTo("READY"))
                    .body("version", equalTo(version + 1))
                    .body("groups.name", hasItem("M"));
            // Jobs are placed with the groups this node follows now, and nothing was stored for
            // that.
            Assertions.assertDoesNotThrow(() -> applyAndRelease(null, "M"));
            Assertions.assertEquals(version + 1, storedDefinition().getVersion());
        } finally {
            // Whatever happened above, the next test starts from the stored version.
            resourceManager.getWorkerGroupManager().refresh();
            restoreBaseGroups();
        }
    }

    @Test
    public void testPlacementCheckFollowsTheCurrentDefinition() {
        Address worker = nodeEngine.getLocalMember().getAddress();

        Assertions.assertTrue(
                resourceManager.isPlacementInWorkerGroup("A", Collections.singleton(worker)));
        // Not a member of B, and excluded from the built-in group.
        Assertions.assertFalse(
                resourceManager.isPlacementInWorkerGroup("B", Collections.singleton(worker)));
        Assertions.assertFalse(
                resourceManager.isPlacementInWorkerGroup(null, Collections.singleton(worker)));
        Assertions.assertTrue(
                resourceManager.isPlacementInWorkerGroup("B", Collections.emptySet()));
    }

    @Test
    public void testSlotsGrantedBeforeAMemberWasRemovedAreNotDeployed() {
        CoordinatorService coordinatorService = server.getCoordinatorService();
        ResourceManager spiedManager = Mockito.spy(resourceManager);
        AtomicBoolean memberRemoved = new AtomicBoolean();
        List<Object> checkResults = new CopyOnWriteArrayList<>();
        // The check runs when the job holds all its slots and has not deployed anything yet. At
        // exactly that point an administrator takes the worker out of group A.
        Mockito.doAnswer(
                        invocation -> {
                            if (memberRemoved.compareAndSet(false, true)) {
                                delete("/A/workers/" + WORKER_NAME);
                            }
                            Object result = invocation.callRealMethod();
                            checkResults.add(result);
                            return result;
                        })
                .when(spiedManager)
                .isPlacementInWorkerGroup(Mockito.eq("A"), Mockito.any());
        ReflectionUtils.setField(coordinatorService, "resourceManager", spiedManager);
        long removedMemberJobId = 705;
        try {
            submitJob(
                            removedMemberJobId,
                            "batch_fake_to_console.conf",
                            Collections.singletonMap(EnvCommonOptions.WORKER_GROUP.key(), "A"))
                    .join();

            // The update succeeded first, so the placement is not confirmed. The second request
            // finds no member, which the default REJECT strategy answers by failing the job.
            await().atMost(120, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            JobStatus.FAILED,
                                            coordinatorService.getJobStatus(removedMemberJobId)));
            Assertions.assertEquals(Collections.singletonList(false), checkResults);
            // The slots that were granted before the change went back to the worker.
            await().atMost(30, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            0,
                                            resourceManager
                                                    .getRegisterWorker()
                                                    .values()
                                                    .iterator()
                                                    .next()
                                                    .getAssignedSlots()
                                                    .length));
        } finally {
            ReflectionUtils.setField(coordinatorService, "resourceManager", resourceManager);
            restoreBaseGroups();
        }
    }

    /** Builds the diagnostic of a pending job with one task group that got no slot. */
    private PendingJobDiagnostic collectPendingDiagnostic(
            String workerGroup, Map<String, String> jobTagFilter) {
        JobMaster jobMaster = Mockito.mock(JobMaster.class);
        Mockito.when(jobMaster.getJobId()).thenReturn(jobId);
        Mockito.when(jobMaster.getWorkerGroup()).thenReturn(workerGroup);
        JobImmutableInformation jobImmutableInformation =
                Mockito.mock(JobImmutableInformation.class);
        Mockito.when(jobImmutableInformation.getJobName()).thenReturn("pending-job");
        Mockito.when(jobMaster.getJobImmutableInformation()).thenReturn(jobImmutableInformation);
        Mockito.when(jobMaster.getJobStatus()).thenReturn(JobStatus.PENDING);

        PhysicalVertex vertex = Mockito.mock(PhysicalVertex.class);
        Mockito.when(vertex.getTaskGroupLocation()).thenReturn(new TaskGroupLocation(jobId, 1, 1L));
        Mockito.when(vertex.getTaskFullName()).thenReturn("task-without-slot");
        SubPlan subPlan = Mockito.mock(SubPlan.class);
        Mockito.when(subPlan.getPipelineId()).thenReturn(1);
        Mockito.when(subPlan.getPipelineFullName()).thenReturn("pipeline-1");
        Mockito.when(subPlan.getTags()).thenReturn(jobTagFilter);
        Mockito.when(subPlan.getCoordinatorVertexList()).thenReturn(Collections.emptyList());
        Mockito.when(subPlan.getPhysicalVertexList()).thenReturn(Collections.singletonList(vertex));
        PhysicalPlan physicalPlan = Mockito.mock(PhysicalPlan.class);
        Mockito.when(physicalPlan.getPipelineList()).thenReturn(Collections.singletonList(subPlan));
        Mockito.when(physicalPlan.getPreApplyResourceFutures()).thenReturn(new HashMap<>());
        Mockito.when(jobMaster.getPhysicalPlan()).thenReturn(physicalPlan);

        return PendingDiagnosticsCollector.collectJobDiagnostic(
                new PendingJobInfo(PendingSourceState.SUBMIT, jobMaster),
                Collections.emptyMap(),
                resourceManager);
    }

    private void applyAndRelease(Map<String, String> tagFilter, String workerGroup)
            throws Exception {
        List<SlotProfile> slotProfiles =
                resourceManager
                        .applyResources(
                                jobId,
                                Collections.singletonList(
                                        new ResourceProfile(CPU.of(0), Memory.of(100))),
                                tagFilter,
                                workerGroup)
                        .get();
        Assertions.assertEquals(1, slotProfiles.size());
        resourceManager.releaseResources(jobId, slotProfiles).get();
    }
}
