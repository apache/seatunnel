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

package org.apache.seatunnel.engine.e2e.k8s;

import org.apache.seatunnel.common.utils.JsonUtils;
import org.apache.seatunnel.e2e.common.util.MavenJarUtil;

import org.codehaus.plexus.util.FileUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.shaded.org.awaitility.Awaitility;
import org.testcontainers.shaded.org.awaitility.core.ConditionTimeoutException;

import com.github.dockerjava.api.DockerClient;
import io.kubernetes.client.openapi.ApiClient;
import io.kubernetes.client.openapi.ApiException;
import io.kubernetes.client.openapi.Configuration;
import io.kubernetes.client.openapi.apis.AppsV1Api;
import io.kubernetes.client.openapi.apis.CoreV1Api;
import io.kubernetes.client.openapi.models.V1EnvVar;
import io.kubernetes.client.openapi.models.V1Pod;
import io.kubernetes.client.openapi.models.V1PodList;
import io.kubernetes.client.openapi.models.V1Service;
import io.kubernetes.client.openapi.models.V1StatefulSet;
import io.kubernetes.client.util.Config;
import io.kubernetes.client.util.Yaml;
import lombok.extern.slf4j.Slf4j;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;

import static org.apache.seatunnel.e2e.common.util.ContainerUtil.PROJECT_ROOT_PATH;
import static org.apache.seatunnel.e2e.common.util.ContainerUtil.getZetaRuntimeLibDir;

@Slf4j
public class KubernetesIT {
    private static final File FIXTURES =
            Paths.get(
                            PROJECT_ROOT_PATH,
                            "seatunnel-e2e/seatunnel-engine-e2e/seatunnel-engine-k8s-e2e/src/test/resources")
                    .toFile();
    private static final String IMAGE = "seatunnel-discovery-e2e:local";
    private static final String namespace = "default";
    private static final String svcName = "seatunnel";
    private static final String stsName = "seatunnel";
    private static final String podName = "seatunnel-0";

    @BeforeAll
    static void buildImage() throws IOException {
        DockerClient dockerClient = DockerClientFactory.lazyClient();
        File context = Files.createTempDirectory("seatunnel-discovery-image-").toFile();
        try {
            stageImageContext(context);
            File dockerfile = new File(context, "Dockerfile");
            Files.copy(new File(FIXTURES, "seatunnel_dockerfile").toPath(), dockerfile.toPath());
            String imageId =
                    dockerClient
                            .buildImageCmd(dockerfile)
                            .withTags(Collections.singleton(IMAGE))
                            .start()
                            .awaitImageId();
            log.info("Built {} for both discovery modes: {}", IMAGE, imageId);
        } finally {
            FileUtils.deleteDirectory(context);
        }
    }

    @Test
    public void testTcpDiscovery() throws IOException, ApiException, InterruptedException {
        runDiscoveryTest("tcp");
    }

    @Test
    public void testKubernetesDiscovery() throws IOException, ApiException, InterruptedException {
        runDiscoveryTest("kubernetes");
    }

    private void runDiscoveryTest(String discovery)
            throws IOException, ApiException, InterruptedException {
        ApiClient client = Config.defaultClient();
        AppsV1Api appsV1Api = new AppsV1Api(client);
        CoreV1Api coreV1Api = new CoreV1Api(client);
        Configuration.setDefaultApiClient(client);
        V1Service yamlSvc = (V1Service) Yaml.load(new File(FIXTURES, "seatunnel-service.yaml"));
        V1StatefulSet yamlStatefulSet =
                (V1StatefulSet) Yaml.load(new File(FIXTURES, "seatunnel-statefulset.yaml"));
        yamlStatefulSet
                .getSpec()
                .getTemplate()
                .getSpec()
                .getContainers()
                .get(0)
                .addEnvItem(
                        new V1EnvVar()
                                .name("HAZELCAST_CONFIG")
                                .value(
                                        "/opt/seatunnel/config/hazelcast-"
                                                + discovery
                                                + "-discovery.yaml"));
        String rbac = new File(FIXTURES, "discovery-rbac.yaml").getPath();
        // Drop resources left over from a previous (possibly aborted) run so the creates below
        // do not fail with a 409 Conflict.
        cleanupResources(appsV1Api, coreV1Api);
        try {
            Assertions.assertEquals(0, runKubectl("apply", "-f", rbac));
            coreV1Api.createNamespacedService(namespace, yamlSvc, null, null, null, null);
            appsV1Api.createNamespacedStatefulSet(
                    namespace, yamlStatefulSet, null, null, null, null);
            try {
                Awaitility.await()
                        .atMost(360, TimeUnit.SECONDS)
                        .untilAsserted(
                                () -> {
                                    V1StatefulSet v1StatefulSet =
                                            appsV1Api.readNamespacedStatefulSet(
                                                    stsName, namespace, null);
                                    Assertions.assertEquals(
                                            2, v1StatefulSet.getStatus().getReadyReplicas());
                                    Process overview =
                                            new ProcessBuilder(
                                                            "kubectl",
                                                            "get",
                                                            "--raw",
                                                            "/api/v1/namespaces/"
                                                                    + namespace
                                                                    + "/pods/"
                                                                    + podName
                                                                    + ":8080/proxy/overview")
                                                    .redirectError(ProcessBuilder.Redirect.INHERIT)
                                                    .start();
                                    byte[] response = overview.getInputStream().readAllBytes();
                                    Assertions.assertEquals(0, overview.waitFor());
                                    Assertions.assertEquals(
                                            2,
                                            JsonUtils.readTree(response).path("workers").asInt());
                                });
            } catch (ConditionTimeoutException e) {
                // Dump pod state so a timeout is diagnosable instead of a bare
                // "expected: <2> but was: <null>" (the StatefulSet status is not populated
                // when the pods never become Ready).
                logPodStates(coreV1Api);
                throw e;
            }
            Assertions.assertEquals(0, submitJob("v2.batch.config.template"));
            Assertions.assertEquals(1, submitJob("v2.batch.config.template.error"));
        } finally {
            try {
                cleanupResources(appsV1Api, coreV1Api);
            } finally {
                Assertions.assertEquals(0, runKubectl("delete", "--ignore-not-found", "-f", rbac));
            }
        }
    }

    private int submitJob(String config) throws IOException, InterruptedException {
        return runKubectl(
                "exec",
                podName,
                "-n",
                namespace,
                "--",
                "/opt/seatunnel/bin/seatunnel.sh",
                "--config",
                "/opt/seatunnel/config/" + config);
    }

    private int runKubectl(String... args) throws IOException, InterruptedException {
        List<String> command = new ArrayList<>();
        command.add("kubectl");
        Collections.addAll(command, args);
        return new ProcessBuilder(command).inheritIO().start().waitFor();
    }

    private void cleanupResources(AppsV1Api appsV1Api, CoreV1Api coreV1Api) throws ApiException {
        try {
            appsV1Api.deleteNamespacedStatefulSet(
                    stsName, namespace, null, null, null, null, "Foreground", null);
        } catch (ApiException e) {
            if (e.getCode() != 404) {
                throw e;
            }
        }
        try {
            coreV1Api.deleteNamespacedService(
                    svcName, namespace, null, null, null, null, null, null);
        } catch (ApiException e) {
            if (e.getCode() != 404) {
                throw e;
            }
        }
        // The name stays reserved while the object terminates, so wait for the resources to be
        // actually gone before re-creating them.
        Awaitility.await()
                .atMost(60, TimeUnit.SECONDS)
                .pollInterval(2, TimeUnit.SECONDS)
                .until(
                        () -> {
                            try {
                                appsV1Api.readNamespacedStatefulSet(stsName, namespace, null);
                                return false;
                            } catch (ApiException e) {
                                return e.getCode() == 404;
                            }
                        });
        Awaitility.await()
                .atMost(60, TimeUnit.SECONDS)
                .pollInterval(2, TimeUnit.SECONDS)
                .until(
                        () -> {
                            try {
                                coreV1Api.readNamespacedService(svcName, namespace, null);
                                return false;
                            } catch (ApiException e) {
                                return e.getCode() == 404;
                            }
                        });
    }

    private void logPodStates(CoreV1Api coreV1Api) {
        try {
            V1PodList podList =
                    coreV1Api.listNamespacedPod(
                            namespace,
                            null,
                            null,
                            null,
                            null,
                            "app=seatunnel",
                            null,
                            null,
                            null,
                            null,
                            null,
                            null);
            log.error("Seatunnel pods are not ready. Pod states:");
            if (podList.getItems() != null) {
                for (V1Pod pod : podList.getItems()) {
                    log.error(
                            "  pod={} phase={} conditions={} containerStatuses={}",
                            pod.getMetadata().getName(),
                            pod.getStatus() == null ? null : pod.getStatus().getPhase(),
                            pod.getStatus() == null ? null : pod.getStatus().getConditions(),
                            pod.getStatus() == null
                                    ? null
                                    : pod.getStatus().getContainerStatuses());
                }
            }
        } catch (Exception e) {
            // Best effort only - never let the diagnostic mask the real timeout failure.
            log.error("Failed to fetch pod states for diagnostics", e);
        }
    }

    private static void stageImageContext(File context) throws IOException {
        Path home = context.toPath().resolve("seatunnel");
        Path root = Paths.get(PROJECT_ROOT_PATH);
        Path starterModule = root.resolve("seatunnel-core/seatunnel-starter");
        Path lib = Files.createDirectories(home.resolve("lib"));
        Path starter = Files.createDirectories(home.resolve("starter"));
        Path bin = Files.createDirectories(home.resolve("bin"));
        Path connectors = Files.createDirectories(home.resolve("connectors"));
        Path config = home.resolve("config");
        Path custom = FIXTURES.toPath().resolve("custom_config");

        FileUtils.copyDirectory(root.resolve("config").toFile(), config.toFile());
        for (String mode : new String[] {"tcp", "kubernetes"}) {
            String name = "hazelcast-" + mode + "-discovery.yaml";
            Files.copy(custom.resolve(name), config.resolve(name));
        }
        Files.copy(
                custom.resolve("hazelcast-client.yaml"),
                config.resolve("hazelcast-client.yaml"),
                StandardCopyOption.REPLACE_EXISTING);
        FileUtils.copyDirectory(getZetaRuntimeLibDir().toFile(), lib.toFile());
        Files.copy(
                Paths.get(MavenJarUtil.getHadoop3UberJarPath()),
                lib.resolve("seatunnel-shade-hadoop3-uber.jar"));
        Files.copy(
                root.resolve("seatunnel-transforms-v2/target/seatunnel-transforms-v2.jar"),
                lib.resolve("seatunnel-transforms-v2.jar"));
        Files.copy(
                starterModule.resolve("target/seatunnel-starter.jar"),
                starter.resolve("seatunnel-starter.jar"));
        for (String launcher : new String[] {"seatunnel.sh", "seatunnel-cluster.sh"}) {
            Files.copy(
                    starterModule.resolve("src/main/bin").resolve(launcher), bin.resolve(launcher));
        }
        Files.copy(
                custom.resolve("plugin-mapping.properties"),
                connectors.resolve("plugin-mapping.properties"));
        for (String connector : new String[] {"connector-fake", "connector-console"}) {
            fuzzyCopy(
                    root.resolve("seatunnel-connectors-v2")
                            .resolve(connector)
                            .resolve("target")
                            .toFile(),
                    connectors,
                    connector + ".*\\.jar");
        }
    }

    private static void fuzzyCopy(File dir, Path target, String pattern) throws IOException {
        File[] files = dir.listFiles();
        Assertions.assertNotNull(files);
        for (File file : files) {
            if (Pattern.matches(pattern, file.getName())) {
                Files.copy(
                        file.toPath(),
                        target.resolve(file.getName()),
                        StandardCopyOption.REPLACE_EXISTING);
            }
        }
    }
}
