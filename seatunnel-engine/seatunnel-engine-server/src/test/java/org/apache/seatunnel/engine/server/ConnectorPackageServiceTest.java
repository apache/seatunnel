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

import org.apache.seatunnel.shade.com.typesafe.config.Config;
import org.apache.seatunnel.shade.org.apache.commons.lang3.StringUtils;
import org.apache.seatunnel.shade.org.apache.commons.lang3.tuple.ImmutablePair;

import org.apache.seatunnel.api.common.JobContext;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.options.EnvCommonOptions;
import org.apache.seatunnel.common.Constants;
import org.apache.seatunnel.common.config.Common;
import org.apache.seatunnel.common.config.DeployMode;
import org.apache.seatunnel.common.utils.FileUtils;
import org.apache.seatunnel.core.starter.utils.ConfigBuilder;
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.server.ConnectorJarStorageConfig;
import org.apache.seatunnel.engine.common.exception.SeaTunnelEngineException;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.common.utils.IdGenerator;
import org.apache.seatunnel.engine.common.utils.MDUtil;
import org.apache.seatunnel.engine.core.dag.actions.Action;
import org.apache.seatunnel.engine.core.dag.logical.LogicalDag;
import org.apache.seatunnel.engine.core.dag.logical.LogicalDagGenerator;
import org.apache.seatunnel.engine.core.job.AbstractJobEnvironment;
import org.apache.seatunnel.engine.core.job.ConnectorJar;
import org.apache.seatunnel.engine.core.job.ConnectorJarIdentifier;
import org.apache.seatunnel.engine.core.job.ConnectorJarType;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;
import org.apache.seatunnel.engine.core.job.PipelineStatus;
import org.apache.seatunnel.engine.core.job.RefCount;
import org.apache.seatunnel.engine.core.parse.MultipleTableJobConfigParser;
import org.apache.seatunnel.engine.server.service.jar.ConnectorPackageService;
import org.apache.seatunnel.engine.server.task.operation.DeleteConnectorJarInExecutionNode;
import org.apache.seatunnel.engine.server.task.operation.SendConnectorJarToMemberNodeOperation;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.io.TempDir;

import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import com.hazelcast.internal.serialization.Data;
import com.hazelcast.logging.ILogger;
import com.hazelcast.logging.Logger;
import com.hazelcast.map.IMap;
import com.hazelcast.spi.impl.NodeEngineImpl;
import com.hazelcast.spi.properties.ClusterProperty;
import lombok.extern.slf4j.Slf4j;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.MalformedURLException;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.apache.seatunnel.engine.core.job.AbstractJobEnvironment.getJarUrlsFromIdentifiers;
import static org.awaitility.Awaitility.await;

@Slf4j
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
public class ConnectorPackageServiceTest {

    protected static ILogger LOGGER;
    private SeaTunnelConfig SEATUNNEL_CONFIG;

    @BeforeAll
    public void beforeClass() throws Exception {
        LOGGER = Logger.getLogger(ConnectorPackageServiceTest.class);
        String yaml =
                "seatunnel:\n"
                        + "    engine:\n"
                        + "        backup-count: 1\n"
                        + "        queue-type: blockingqueue\n"
                        + "        print-execution-info-interval: 60\n"
                        + "        slot-service:\n"
                        + "            dynamic-slot: true\n"
                        + "        checkpoint:\n"
                        + "            interval: 300000\n"
                        + "            timeout: 10000\n"
                        + "            storage:\n"
                        + "                type: hdfs\n"
                        + "                max-retained: 3\n"
                        + "                plugin-config:\n"
                        + "                    namespace: /tmp/seatunnel/checkpoint_snapshot/\n"
                        + "                    storage.type: hdfs\n"
                        + "                    fs.defaultFS: file:///tmp/\n"
                        + "        jar-storage:\n"
                        + "            enable: true\n"
                        + "            connector-jar-storage-mode: SHARED\n"
                        + "            connector-jar-storage-path: \"\"\n"
                        + "            connector-jar-cleanup-task-interval: 3600\n"
                        + "            connector-jar-expiry-time: 600\n"
                        // Without this section the config takes the default telemetry object,
                        // which every config in the JVM shares, so a test that turns metrics
                        // export on would turn it on for the servers of this class too.
                        + "        telemetry:\n"
                        + "            metric:\n"
                        + "                enabled: false";

        SEATUNNEL_CONFIG = ConfigProvider.locateAndGetSeaTunnelConfigFromString(yaml);
        // Keep the failover test fast when a listener registration briefly targets the old master.
        SEATUNNEL_CONFIG
                .getHazelcastConfig()
                .setProperty(ClusterProperty.INVOCATION_MAX_RETRY_COUNT.getName(), "3");
        SEATUNNEL_CONFIG
                .getHazelcastConfig()
                .setProperty(ClusterProperty.INVOCATION_RETRY_PAUSE.getName(), "1");
    }

    @Test
    public void testMasterNodeActive() {
        SEATUNNEL_CONFIG
                .getHazelcastConfig()
                .setClusterName(
                        TestUtils.getClusterName(
                                "ConnectorPackageServiceTest_testMasterNodeActive"));
        HazelcastInstanceImpl instance1 = null;
        HazelcastInstanceImpl instance2 = null;
        try {
            instance1 = SeaTunnelServerStarter.createHazelcastInstance(SEATUNNEL_CONFIG);
            instance2 = SeaTunnelServerStarter.createHazelcastInstance(SEATUNNEL_CONFIG);

            SeaTunnelServer server1 =
                    instance1.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
            SeaTunnelServer server2 =
                    instance2.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);

            Assertions.assertTrue(server1.isMasterNode());
            Assertions.assertNotNull(server1.getConnectorPackageService());
            Assertions.assertThrows(
                    SeaTunnelEngineException.class, server2::getConnectorPackageService);

            // shutdown instance1
            instance1.shutdown();
            await().atMost(20000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                try {
                                    Assertions.assertTrue(server2.isMasterNode());
                                    Assertions.assertNotNull(server2.getConnectorPackageService());
                                } catch (SeaTunnelEngineException e) {
                                    Assertions.fail(
                                            "Connector package service is not ready on the new master",
                                            e);
                                }
                            });
        } finally {
            if (instance2 != null && instance2.node.isRunning()) {
                instance2.shutdown();
            }
            if (instance1 != null && instance1.node.isRunning()) {
                instance1.shutdown();
            }
        }
    }

    @Test
    public void testConnectorJarOperationsSkipMasterOnlyNode() {
        SEATUNNEL_CONFIG
                .getHazelcastConfig()
                .setClusterName(
                        TestUtils.getClusterName(
                                "ConnectorPackageServiceTest_testConnectorJarOperationsSkipMasterOnlyNode"));
        HazelcastInstanceImpl instance1 = null;
        HazelcastInstanceImpl instance2 = null;
        try {
            instance1 = SeaTunnelServerStarter.createMasterHazelcastInstance(SEATUNNEL_CONFIG);
            instance2 = SeaTunnelServerStarter.createMasterHazelcastInstance(SEATUNNEL_CONFIG);
            HazelcastInstanceImpl finalInstance1 = instance1;
            HazelcastInstanceImpl finalInstance2 = instance2;
            await().atMost(20000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            2, finalInstance1.getCluster().getMembers().size()));

            SeaTunnelServer masterOnlyServer =
                    finalInstance2.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
            Assertions.assertNull(masterOnlyServer.getTaskExecutionService());

            ConnectorJar connectorJar =
                    ConnectorJar.createConnectorJar(
                            new byte[] {1},
                            ConnectorJarType.CONNECTOR_PLUGIN_JAR,
                            new byte[] {1},
                            "test-connector.jar");
            ConnectorJarIdentifier connectorJarIdentifier =
                    ConnectorJarIdentifier.of(connectorJar, "/tmp/test-connector.jar");

            Assertions.assertDoesNotThrow(
                    () ->
                            NodeEngineUtil.sendOperationToMemberNode(
                                            finalInstance1.node.getNodeEngine(),
                                            new SendConnectorJarToMemberNodeOperation(
                                                    connectorJar, connectorJarIdentifier),
                                            finalInstance2.node.getThisAddress())
                                    .join());
            Assertions.assertDoesNotThrow(
                    () ->
                            NodeEngineUtil.sendOperationToMemberNode(
                                            finalInstance1.node.getNodeEngine(),
                                            new DeleteConnectorJarInExecutionNode(
                                                    connectorJarIdentifier),
                                            finalInstance2.node.getThisAddress())
                                    .join());
        } finally {
            if (instance2 != null && instance2.node.isRunning()) {
                instance2.shutdown();
            }
            if (instance1 != null && instance1.node.isRunning()) {
                instance1.shutdown();
            }
        }
    }

    @Test
    public void testSharedConnectorJarReferenceCounting(@TempDir Path storageDir) {
        SEATUNNEL_CONFIG
                .getHazelcastConfig()
                .setClusterName(
                        TestUtils.getClusterName(
                                "ConnectorPackageServiceTest_testSharedConnectorJarReferenceCounting"));
        ConnectorJarStorageConfig jarStorageConfig =
                SEATUNNEL_CONFIG.getEngineConfig().getConnectorJarStorageConfig();
        String originalStoragePath = jarStorageConfig.getStoragePath();
        Integer originalCleanupTaskInterval = jarStorageConfig.getCleanupTaskInterval();
        // Store jars in a temp directory and run the cleanup task every second, so that the test
        // can observe an unreferenced jar being removed.
        jarStorageConfig.setStoragePath(storageDir.toString());
        jarStorageConfig.setCleanupTaskInterval(1);
        HazelcastInstanceImpl instance = null;
        try {
            instance = SeaTunnelServerStarter.createHazelcastInstance(SEATUNNEL_CONFIG);
            SeaTunnelServer server =
                    instance.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
            await().atMost(20000, TimeUnit.MILLISECONDS)
                    .untilAsserted(() -> Assertions.assertTrue(server.isCoordinatorActive()));
            ConnectorPackageService connectorPackageService = server.getConnectorPackageService();

            byte[] jarContent = "shared-connector-jar".getBytes(StandardCharsets.UTF_8);
            ConnectorJar connectorJar =
                    ConnectorJar.createConnectorJar(
                            MDUtil.createMessageDigest().digest(jarContent),
                            ConnectorJarType.CONNECTOR_PLUGIN_JAR,
                            jarContent,
                            "shared-ref-count-connector.jar");
            Data connectorJarData =
                    instance.node.getNodeEngine().getSerializationService().toData(connectorJar);

            // The first upload stores the jar and starts its reference count at one.
            ConnectorJarIdentifier identifier =
                    connectorPackageService.storageConnectorJarFile(1L, connectorJarData);
            Path storedJar = Paths.get(identifier.getStoragePath());
            Assertions.assertTrue(Files.exists(storedJar));
            Assertions.assertEquals(1, connectorPackageService.getTrackedConnectorJarCount());
            Assertions.assertEquals(1L, connectorPackageService.getTotalConnectorJarReferences());

            // A second job uploading the same jar only adds a reference.
            Assertions.assertEquals(
                    identifier,
                    connectorPackageService.storageConnectorJarFile(2L, connectorJarData));
            Assertions.assertEquals(1, connectorPackageService.getTrackedConnectorJarCount());
            Assertions.assertEquals(2L, connectorPackageService.getTotalConnectorJarReferences());

            // The counters must stay in the map that existing clusters and metrics read by name.
            IMap<ConnectorJarIdentifier, RefCount> refCounters =
                    instance.getMap("engine_connectorJarRefCounters");
            Assertions.assertEquals(2L, refCounters.get(identifier).getReferences());

            connectorPackageService.cleanUpWhenJobFinished(
                    1L, Collections.singletonList(identifier));
            Assertions.assertEquals(1L, connectorPackageService.getTotalConnectorJarReferences());

            connectorPackageService.cleanUpWhenJobFinished(
                    2L, Collections.singletonList(identifier));

            // With no reference left, the cleanup task deletes the jar file and its counter.
            await().atMost(20000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(
                                        0, connectorPackageService.getTrackedConnectorJarCount());
                                Assertions.assertFalse(refCounters.containsKey(identifier));
                                Assertions.assertFalse(Files.exists(storedJar));
                            });
        } finally {
            jarStorageConfig.setStoragePath(originalStoragePath);
            jarStorageConfig.setCleanupTaskInterval(originalCleanupTaskInterval);
            if (instance != null && instance.node.isRunning()) {
                instance.shutdown();
            }
        }
    }

    @Test
    public void testRefCounterMapIsNotCreatedWhenJarStorageIsDisabled() {
        SEATUNNEL_CONFIG
                .getHazelcastConfig()
                .setClusterName(
                        TestUtils.getClusterName(
                                "ConnectorPackageServiceTest_testRefCounterMapIsNotCreatedWhenJarStorageIsDisabled"));
        ConnectorJarStorageConfig jarStorageConfig =
                SEATUNNEL_CONFIG.getEngineConfig().getConnectorJarStorageConfig();
        Boolean originalEnable = jarStorageConfig.getEnable();
        jarStorageConfig.setEnable(false);
        HazelcastInstanceImpl instance = null;
        try {
            instance = SeaTunnelServerStarter.createHazelcastInstance(SEATUNNEL_CONFIG);
            SeaTunnelServer server =
                    instance.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
            await().atMost(20000, TimeUnit.MILLISECONDS)
                    .untilAsserted(() -> Assertions.assertTrue(server.isCoordinatorActive()));

            // Only shared connector jar storage uses the counters, so building the state store
            // bundle must not create their map on a cluster that does not use that storage.
            // Metrics export is off in this class: its exporter reads every engine map when it is
            // registered, which would create the map as well.
            Assertions.assertNotNull(
                    server.getEngineContext().getStateStores().connectorJarRefCountStore());
            Assertions.assertFalse(
                    instance.getDistributedObjects().stream()
                            .anyMatch(
                                    distributedObject ->
                                            "engine_connectorJarRefCounters"
                                                    .equals(distributedObject.getName())));
        } finally {
            jarStorageConfig.setEnable(originalEnable);
            if (instance != null && instance.node.isRunning()) {
                instance.shutdown();
            }
        }
    }

    @Test
    @Disabled("disabled because we can not know")
    public void testRestoreWhenMasterNodeSwitch() throws InterruptedException, IOException {
        SEATUNNEL_CONFIG
                .getHazelcastConfig()
                .setClusterName(
                        TestUtils.getClusterName(
                                "ConnectorPackageServiceTest_testRestoreWhenMasterNodeSwitch"));
        HazelcastInstanceImpl instance1 =
                SeaTunnelServerStarter.createHazelcastInstance(SEATUNNEL_CONFIG);
        HazelcastInstanceImpl instance2 =
                SeaTunnelServerStarter.createHazelcastInstance(SEATUNNEL_CONFIG);
        NodeEngineImpl nodeEngine = instance1.node.nodeEngine;

        SeaTunnelServer server1 =
                instance1.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
        SeaTunnelServer server2 =
                instance2.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);

        CoordinatorService coordinatorService = server1.getCoordinatorService();
        Assertions.assertTrue(coordinatorService.isCoordinatorActive());

        ConnectorPackageService connectorPackageService = server1.getConnectorPackageService();

        Long jobId = instance1.getFlakeIdGenerator(Constant.SEATUNNEL_ID_GENERATOR_NAME).newId();

        Common.setDeployMode(DeployMode.CLIENT);
        String filePath = TestUtils.getResource("stream_fakesource_to_file.conf");
        Config seaTunnelJobConfig = ConfigBuilder.of(Paths.get(filePath));
        ReadonlyConfig envOptions = ReadonlyConfig.fromConfig(seaTunnelJobConfig.getConfig("env"));
        JobConfig jobConfig = new JobConfig();
        jobConfig.setName("testRestoreWhenMasterNodeSwitch");
        jobConfig.setJobContext(new JobContext(jobId));
        fillJobConfig(jobConfig, envOptions);
        List<URL> commonPluginJars = new ArrayList<>(searchPluginJars());
        commonPluginJars.addAll(
                new ArrayList<>(
                        Common.getThirdPartyJars(
                                        jobConfig
                                                .getEnvOptions()
                                                .getOrDefault(EnvCommonOptions.JARS.key(), "")
                                                .toString())
                                .stream()
                                .map(Path::toUri)
                                .map(
                                        uri -> {
                                            try {
                                                return uri.toURL();
                                            } catch (MalformedURLException e) {
                                                throw new SeaTunnelEngineException(
                                                        "the uri of jar illegal:" + uri, e);
                                            }
                                        })
                                .collect(Collectors.toList())));
        MultipleTableJobConfigParser multipleTableJobConfigParser =
                new MultipleTableJobConfigParser(
                        filePath, new IdGenerator(), jobConfig, commonPluginJars, false);
        ImmutablePair<List<Action>, Set<URL>> immutablePair =
                multipleTableJobConfigParser.parse(null);
        Set<ConnectorJarIdentifier> commonJarIdentifiers = new HashSet<>();

        // Upload commonPluginJar
        for (URL commonPluginJar : commonPluginJars) {
            // handle the local file path
            // origin path : /${SEATUNNEL_HOME}/plugins/Jdbc/lib/mysql-connector-java-5.1.32.jar ->
            // handled path : ${SEATUNNEL_HOME}/plugins/Jdbc/lib/mysql-connector-java-5.1.32.jar
            Path path = Paths.get(commonPluginJar.getPath().substring(1));
            byte[] data = readFileData(path);
            String fileName = getFileNameFromURL(commonPluginJar);

            // compute the digest of the file
            MessageDigest messageDigest = MDUtil.createMessageDigest();
            byte[] digest = messageDigest.digest(data);

            ConnectorJar connectorJar =
                    ConnectorJar.createConnectorJar(
                            digest, ConnectorJarType.COMMON_PLUGIN_JAR, data, fileName);
            ConnectorJarIdentifier commonJarIdentifier =
                    connectorPackageService.storageConnectorJarFile(
                            jobId, nodeEngine.getSerializationService().toData(connectorJar));
            commonJarIdentifiers.add(commonJarIdentifier);
        }

        Set<URL> commonPluginJarUrls = getJarUrlsFromIdentifiers(commonJarIdentifiers);
        Set<ConnectorJarIdentifier> pluginJarIdentifiers = new HashSet<>();
        transformActionPluginJarUrls(
                immutablePair.getLeft(),
                pluginJarIdentifiers,
                jobId,
                connectorPackageService,
                nodeEngine);
        Set<URL> connectorPluginJarUrls = getJarUrlsFromIdentifiers(pluginJarIdentifiers);
        List<ConnectorJarIdentifier> connectorJarIdentifiers = new ArrayList<>();
        List<URL> jarUrls = new ArrayList<>();
        connectorJarIdentifiers.addAll(commonJarIdentifiers);
        connectorJarIdentifiers.addAll(pluginJarIdentifiers);
        jarUrls.addAll(commonPluginJarUrls);
        jarUrls.addAll(connectorPluginJarUrls);
        List<Action> actions = immutablePair.getLeft();
        actions.forEach(
                action -> {
                    AbstractJobEnvironment.addCommonPluginJarsToAction(
                            action, commonPluginJarUrls, commonJarIdentifiers);
                });
        LogicalDagGenerator logicalDagGenerator =
                new LogicalDagGenerator(actions, jobConfig, new IdGenerator());
        LogicalDag logicalDag = logicalDagGenerator.generate();

        JobImmutableInformation jobImmutableInformation =
                new JobImmutableInformation(
                        jobId,
                        "Test",
                        instance1.getSerializationService(),
                        logicalDag,
                        jarUrls,
                        connectorJarIdentifiers);

        Data data = instance1.getSerializationService().toData(jobImmutableInformation);

        coordinatorService
                .submitJob(jobId, data, jobImmutableInformation.isStartWithSavePoint())
                .join();

        // waiting for job status turn to running
        await().atMost(20000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        JobStatus.RUNNING, coordinatorService.getJobStatus(jobId)));

        // test master node shutdown
        instance1.shutdown();
        await().atMost(20000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            try {
                                Assertions.assertTrue(server2.isMasterNode());
                                Assertions.assertTrue(
                                        server2.getCoordinatorService().isCoordinatorActive());
                            } catch (SeaTunnelEngineException e) {
                                Assertions.assertTrue(false);
                            }
                        });

        // pipeline will leave running state
        await().atMost(200000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertNotEquals(
                                        PipelineStatus.RUNNING,
                                        server2.getCoordinatorService()
                                                .getJobMaster(jobId)
                                                .getPhysicalPlan()
                                                .getPipelineList()
                                                .get(0)
                                                .getPipelineState()));

        // pipeline will recovery running state
        await().atMost(200000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        PipelineStatus.RUNNING,
                                        server2.getCoordinatorService()
                                                .getJobMaster(jobId)
                                                .getPhysicalPlan()
                                                .getPipelineList()
                                                .get(0)
                                                .getPipelineState()));

        server2.getCoordinatorService().cancelJob(jobId);

        // because runningJobMasterMap is empty and we have no JobHistoryServer, so return
        await().atMost(200000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        JobStatus.CANCELED,
                                        server2.getCoordinatorService().getJobStatus(jobId)));
        instance2.shutdown();
    }

    private static String getFileNameFromURL(URL url) {
        String path = url.getPath();
        String[] segments = path.split("/");
        return segments[segments.length - 1];
    }

    private Set<URL> searchPluginJars() {
        try {
            if (Files.exists(Common.pluginRootDir())) {
                return new HashSet<>(FileUtils.searchJarFiles(Common.pluginRootDir()));
            }
        } catch (IOException | SeaTunnelEngineException e) {
            LOGGER.warning(
                    String.format("Can't search plugin jars in %s.", Common.pluginRootDir()), e);
        }
        return Collections.emptySet();
    }

    private Set<ConnectorJarIdentifier> uploadPluginJarUrls(
            Long jobId,
            Set<URL> pluginJarUrls,
            ConnectorPackageService connectorPackageService,
            NodeEngineImpl nodeEngine) {
        Set<ConnectorJarIdentifier> pluginJarIdentifiers = new HashSet<>();
        pluginJarUrls.forEach(
                pluginJarUrl -> {
                    Path connectorPluginJarPath = Paths.get(pluginJarUrl.getPath().substring(1));

                    byte[] data = readFileData(connectorPluginJarPath);
                    String fileName = connectorPluginJarPath.getFileName().toString();

                    // compute the digest of the file
                    MessageDigest messageDigest = MDUtil.createMessageDigest();
                    byte[] digest = messageDigest.digest(data);

                    ConnectorJar connectorJar =
                            ConnectorJar.createConnectorJar(
                                    digest, ConnectorJarType.CONNECTOR_PLUGIN_JAR, data, fileName);
                    ConnectorJarIdentifier connectorJarIdentifier =
                            connectorPackageService.storageConnectorJarFile(
                                    jobId,
                                    nodeEngine.getSerializationService().toData(connectorJar));
                    pluginJarIdentifiers.add(connectorJarIdentifier);
                });
        return pluginJarIdentifiers;
    }

    private void transformActionPluginJarUrls(
            List<Action> actions,
            Set<ConnectorJarIdentifier> result,
            Long jobId,
            ConnectorPackageService connectorPackageService,
            NodeEngineImpl nodeEngine) {
        actions.forEach(
                action -> {
                    Set<URL> jarUrls = action.getJarUrls();
                    Set<ConnectorJarIdentifier> jarIdentifiers =
                            uploadPluginJarUrls(
                                    jobId, jarUrls, connectorPackageService, nodeEngine);
                    result.addAll(jarIdentifiers);
                    // Reset the client URL of the jar package in Set
                    // add the URLs from remote master node
                    jarUrls.clear();
                    jarUrls.addAll(getJarUrlsFromIdentifiers(jarIdentifiers));
                    action.getConnectorJarIdentifiers().addAll(jarIdentifiers);
                    if (!action.getUpstream().isEmpty()) {
                        transformActionPluginJarUrls(
                                action.getUpstream(),
                                result,
                                jobId,
                                connectorPackageService,
                                nodeEngine);
                    }
                });
    }

    private JobConfig fillJobConfig(JobConfig jobConfig, ReadonlyConfig envOptions) {
        jobConfig.getJobContext().setJobMode(envOptions.get(EnvCommonOptions.JOB_MODE));
        if (StringUtils.isEmpty(jobConfig.getName())
                || jobConfig.getName().equals(Constants.LOGO)) {
            jobConfig.setName(envOptions.get(EnvCommonOptions.JOB_NAME));
        }
        envOptions
                .toMap()
                .forEach(
                        (k, v) -> {
                            jobConfig.getEnvOptions().put(k, v);
                        });
        return jobConfig;
    }

    private static byte[] readFileData(Path filePath) {
        // Read file data and convert it to a byte array.
        try {
            InputStream inputStream = Files.newInputStream(filePath);
            ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
            byte[] buffer = new byte[1024];
            int bytesRead;
            while ((bytesRead = inputStream.read(buffer)) != -1) {
                outputStream.write(buffer, 0, bytesRead);
            }
            return outputStream.toByteArray();
        } catch (IOException e) {
            LOGGER.warning(
                    String.format(
                            "Failed to read the connector jar package file : { %s } , the file to be read may not exist",
                            filePath.toString()));
            throw new RuntimeException();
        }
    }

    @AfterAll
    public void after() {}
}
