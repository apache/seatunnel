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
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.config.server.WorkerGroupConfig;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.server.AbstractSeaTunnelServerTest;
import org.apache.seatunnel.engine.server.resourcemanager.resource.CPU;
import org.apache.seatunnel.engine.server.resourcemanager.resource.Memory;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.rest.service.UpdateTagsService;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import com.hazelcast.spi.impl.NodeEngineImpl;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

public class WorkerTagTest extends AbstractSeaTunnelServerTest<WorkerTagTest> {

    private ResourceManager resourceManager;

    private final long jobId = 5;

    @BeforeAll
    public void before() {
        super.before();
        resourceManager = server.getCoordinatorService().getResourceManager();
        server.getSlotService();
    }

    @Override
    protected String getHazelcastConfig() {
        // for the use case not set node attribute, it tested in ResourceManagerTest and
        // FixSlotResourceTest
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
                + "          - 127.0.0.1\n"
                + "    port:\n"
                + "      auto-increment: true\n"
                + "      port-count: 100\n"
                + "      port: "
                + getHazelcastPort()
                + "\n"
                + "\n"
                + "  properties:\n"
                + "    hazelcast.invocation.max.retry.count: 200\n"
                + "    hazelcast.tcp.join.port.try.count: 100\n"
                + "    hazelcast.invocation.retry.pause.millis: 2000\n"
                + "    hazelcast.slow.operation.detector.stacktrace.logging.enabled: true\n"
                + "    hazelcast.logging.type: log4j2\n"
                + "    hazelcast.operation.generic.thread.count: 200\n"
                + "  member-attributes:\n"
                + "    group:\n"
                + "      type: string\n"
                + "      value: platform\n"
                + "    team:\n"
                + "      type: string\n"
                + "      value: team1";
    }

    @Test
    public void testTagMatch() {
        Map<String, String> tag = new HashMap<>();
        tag.put("group", "platform");
        tag.put("team", "team1");
        Assertions.assertDoesNotThrow(() -> testApplyResourceByTag(tag));
    }

    @Test
    public void testNullTag() {
        Assertions.assertDoesNotThrow(() -> testApplyResourceByTag(null));
    }

    @Test
    public void testTagNotMatch() {
        Map<String, String> tag = new HashMap<>();
        tag.put("group", "platform");
        tag.put("team", "team2");
        Assertions.assertThrows(NoEnoughResourceException.class, () -> testApplyResourceByTag(tag));
    }

    @Test
    public void testWorkerGroupIsIgnoredWhileTheFeatureIsDisabled() throws Exception {
        // No group is defined on this cluster. While the feature is disabled a group name must not
        // narrow the candidate workers, so the request behaves like one without a group.
        List<ResourceProfile> resourceProfiles = new ArrayList<>();
        resourceProfiles.add(new ResourceProfile(CPU.of(0), Memory.of(100)));
        List<SlotProfile> slotProfiles =
                resourceManager
                        .applyResources(jobId, resourceProfiles, null, "undefined-group")
                        .get();

        Assertions.assertEquals(1, slotProfiles.size());
        resourceManager.releaseResources(jobId, slotProfiles).get();
    }

    @Test
    public void testJobNamingWorkerGroupIsRejectedWhileTheFeatureIsDisabled() {
        long namedGroupJobId = 501;
        CompletionException error =
                Assertions.assertThrows(
                        CompletionException.class,
                        () ->
                                submitJob(
                                                namedGroupJobId,
                                                "batch_fake_to_console.conf",
                                                Collections.singletonMap(
                                                        EnvCommonOptions.WORKER_GROUP.key(), "A"))
                                        .join());
        Assertions.assertTrue(
                error.getMessage().contains("worker groups are not enabled on this cluster"),
                error.getMessage());
        Assertions.assertNull(server.getCoordinatorService().getJobMaster(namedGroupJobId));

        // Naming the built-in group is the same as naming no group.
        long defaultGroupJobId = 502;
        submitJob(
                        defaultGroupJobId,
                        "batch_fake_to_console.conf",
                        Collections.singletonMap(EnvCommonOptions.WORKER_GROUP.key(), "default"))
                .join();
        Awaitility.await()
                .atMost(120, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        JobStatus.FINISHED,
                                        server.getCoordinatorService()
                                                .getJobStatus(defaultGroupJobId)));
    }

    /**
     * This node has no worker name and worker groups are not enabled on it. The key that carries
     * the worker name on other nodes is then a tag like any other, as it was before worker groups
     * existed: it can be set, changed and removed.
     */
    @Test
    public void testWorkerNameKeyIsAnOrdinaryTagOnANodeWithoutWorkerGroups() {
        UpdateTagsService updateTagsService = new UpdateTagsService((NodeEngineImpl) nodeEngine);
        WorkerGroupConfig workerGroupConfig =
                server.getSeaTunnelConfig().getEngineConfig().getWorkerGroupConfig();
        String tagsOfThisNode = "\"group\":\"platform\",\"team\":\"team1\"";
        try {
            updateTags(updateTagsService, tagsOfThisNode, "legacy-value");
            Assertions.assertEquals("legacy-value", workerNameAttribute());
            updateTags(updateTagsService, tagsOfThisNode, "another-value");
            Assertions.assertEquals("another-value", workerNameAttribute());

            // The same node with worker groups enabled: the key is the worker name there, so it
            // cannot be changed through the tags and it survives an update that leaves it out.
            workerGroupConfig.setEnabled(true);
            IllegalArgumentException reserved =
                    Assertions.assertThrows(
                            IllegalArgumentException.class,
                            () -> updateTags(updateTagsService, tagsOfThisNode, "third-value"));
            Assertions.assertTrue(
                    reserved.getMessage().contains("reserved for the worker name"),
                    reserved.getMessage());
            updateTags(updateTagsService, tagsOfThisNode, null);
            Assertions.assertEquals("another-value", workerNameAttribute());
            workerGroupConfig.setEnabled(false);

            updateTags(updateTagsService, tagsOfThisNode, null);
            Assertions.assertNull(workerNameAttribute());
            Assertions.assertEquals(
                    "team1", nodeEngine.getLocalMember().getAttributes().get("team"));
        } finally {
            workerGroupConfig.setEnabled(false);
            updateTags(updateTagsService, tagsOfThisNode, null);
        }
    }

    private String workerNameAttribute() {
        return nodeEngine.getLocalMember().getAttributes().get(Constant.WORKER_NAME_ATTRIBUTE);
    }

    /** Replaces the tags of this node; a null worker name leaves the worker name key out. */
    private static void updateTags(
            UpdateTagsService updateTagsService, String tags, String workerName) {
        String workerNameTag =
                workerName == null
                        ? ""
                        : ",\"" + Constant.WORKER_NAME_ATTRIBUTE + "\":\"" + workerName + "\"";
        updateTagsService.updateTags(
                ("{" + tags + workerNameTag + "}").getBytes(StandardCharsets.UTF_8));
    }

    private void testApplyResourceByTag(Map<String, String> tag)
            throws ExecutionException, InterruptedException {
        List<ResourceProfile> resourceProfiles = new ArrayList<>();
        resourceProfiles.add(new ResourceProfile(CPU.of(0), Memory.of(100)));
        List<SlotProfile> slotProfiles =
                resourceManager.applyResources(jobId, resourceProfiles, tag).get();

        Assertions.assertEquals(
                resourceProfiles.get(0).getHeapMemory().getBytes(),
                slotProfiles.get(0).getResourceProfile().getHeapMemory().getBytes());

        resourceManager.releaseResources(jobId, slotProfiles).get();
    }
}
