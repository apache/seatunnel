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

package org.apache.seatunnel.resource.e2e.kubernetes;

import org.apache.seatunnel.e2e.common.TestResource;
import org.apache.seatunnel.e2e.common.junit.TimingExtension;
import org.apache.seatunnel.e2e.common.util.DependencyJar;
import org.apache.seatunnel.engine.client.deployment.ApplicationClusterDeployer;
import org.apache.seatunnel.engine.client.deployment.ClusterDescriptor;
import org.apache.seatunnel.engine.common.config.SeatunnelApplicationConfig;
import org.apache.seatunnel.engine.common.config.spec.ApplicationSpecification;
import org.apache.seatunnel.engine.common.runtime.ApplicationStatus;
import org.apache.seatunnel.engine.common.runtime.DeployType;
import org.apache.seatunnel.resource.kubernetes.KubernetesApplicationClusterDescriptorFactory;
import org.apache.seatunnel.resource.kubernetes.client.KubernetesApplicationClient;
import org.apache.seatunnel.resource.kubernetes.config.KubernetesOptions;
import org.apache.seatunnel.resource.kubernetes.kubeclient.KubernetesClient;
import org.apache.seatunnel.resource.kubernetes.kubeclient.KubernetesClientFactory;

import org.codehaus.plexus.util.FileUtils;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.extension.ExtendWith;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.Container;
import org.testcontainers.containers.output.Slf4jLogConsumer;
import org.testcontainers.k3s.K3sContainer;
import org.testcontainers.shaded.org.awaitility.Awaitility;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.DockerLoggerFactory;
import org.testcontainers.utility.MountableFile;

import com.github.dockerjava.api.DockerClient;
import io.kubernetes.client.openapi.ApiClient;
import io.kubernetes.client.openapi.ApiException;
import io.kubernetes.client.openapi.apis.BatchV1Api;
import io.kubernetes.client.openapi.apis.CoreV1Api;
import io.kubernetes.client.openapi.apis.RbacAuthorizationV1Api;
import io.kubernetes.client.openapi.models.AuthenticationV1TokenRequest;
import io.kubernetes.client.openapi.models.CoreV1Event;
import io.kubernetes.client.openapi.models.CoreV1EventList;
import io.kubernetes.client.openapi.models.V1ConfigMap;
import io.kubernetes.client.openapi.models.V1Job;
import io.kubernetes.client.openapi.models.V1JobCondition;
import io.kubernetes.client.openapi.models.V1Namespace;
import io.kubernetes.client.openapi.models.V1ObjectMeta;
import io.kubernetes.client.openapi.models.V1Pod;
import io.kubernetes.client.openapi.models.V1Role;
import io.kubernetes.client.openapi.models.V1RoleBinding;
import io.kubernetes.client.openapi.models.V1ServiceAccount;
import io.kubernetes.client.openapi.models.V1TokenRequestSpec;
import io.kubernetes.client.openapi.models.V1TokenRequestStatus;
import io.kubernetes.client.util.Config;
import io.kubernetes.client.util.KubeConfig;
import io.kubernetes.client.util.Yaml;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.Reader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.apache.seatunnel.e2e.common.util.ContainerUtil.PROJECT_ROOT_PATH;
import static org.apache.seatunnel.e2e.common.util.ContainerUtil.getResourcesFile;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Disposable K3s cluster, shared fixtures and test-facing helpers for the application-mode
 * integration scenarios.
 *
 * <p>{@link #startUp()} builds the application image and starts the cluster on first use; the
 * cluster is shared by every scenario class in the JVM because that setup costs minutes, and the
 * shutdown hook removes it after the suite. Scenario classes extend this base, override {@link
 * #startScenarioFixtures()} when they need class-scoped fixtures, and only contain scenario tests;
 * the helpers here cover the polling, inspection and assertion work they share.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@ExtendWith(TimingExtension.class)
public abstract class AbstractKubernetesApplicationIT implements TestResource {
    private static final String K3S_IMAGE = "rancher/k3s:v1.31.6-k3s1";
    private static final String CONTAINER_NAME = "seatunnel";
    protected static final String CONTAINERD_SOCKET = "/run/k3s/containerd/containerd.sock";
    protected static final long STATUS_TIMEOUT_SECONDS = 300;
    private static final long WORKERS_TIMEOUT_SECONDS = 240;
    protected static final long CLEANUP_TIMEOUT_SECONDS = 60;
    protected static final String APPLICATION_LABEL = "seatunnel.apache.org/application-id";
    protected static final String ROLE_LABEL = "seatunnel.apache.org/role";
    protected static final String RUNTIME_CONFIG_MAP = "seatunnel-runtime-configuration";
    private static final Logger LOG =
            LoggerFactory.getLogger(AbstractKubernetesApplicationIT.class);

    private static boolean started;
    protected static String namespace;
    protected static CoreV1Api core;
    protected static BatchV1Api batch;
    protected static ApiClient apiClient;
    protected static ClusterDescriptor<String> deployer;
    private static K3sContainer k3s;
    private static Path kubeconfig;
    private static KubernetesClient platformMonitor;
    private static boolean namespaceCreated;

    @BeforeAll
    @Override
    public void startUp() throws Exception {
        startCluster();
        startScenarioFixtures();
    }

    /**
     * Releases the class-scoped fixtures only. The disposable cluster is JVM-scoped: it is removed
     * by the shutdown hook registered in {@link #startCluster()} because the scenario classes that
     * run later in the same JVM still need it.
     */
    @AfterAll
    @Override
    public void tearDown() throws Exception {
        stopScenarioFixtures();
    }

    /**
     * Cancels the application and waits until every resource it owned is gone. Cancellation is safe
     * to call after a failed test, so scenarios use this in {@code finally} blocks.
     */
    protected static void cancelAndAwait(KubernetesApplicationClient application) throws Exception {
        try {
            deployer.cancelApplication(application.getClusterId());
            awaitAllResourcesRemoved(application);
        } catch (Exception | Error failure) {
            recordApplicationDiagnostics(application);
            throw failure;
        }
    }

    /**
     * Scenario classes override to create the class-scoped fixtures their tests need. The shared
     * cluster is already available when this hook runs; the base environment stays generic and the
     * cluster itself is removed by its JVM shutdown hook after the suite.
     */
    protected void startScenarioFixtures() throws Exception {}

    /** Scenario classes override to release what {@link #startScenarioFixtures()} created. */
    protected void stopScenarioFixtures() throws Exception {}

    /** Returns one of the suite-level Kubernetes resources of {@code test/resources/kubernetes}. */
    protected static File suiteFile(String name) {
        return getResourcesFile("/kubernetes/" + name);
    }

    /** Returns one of the files a scenario keeps under {@code test/resources/kubernetes/<name>}. */
    protected static File scenarioFile(String scenario, String name) {
        return getResourcesFile("/kubernetes/" + scenario + "/" + name);
    }

    /** Creates short-lived, token-only credentials while retaining the disposable cluster's CA. */
    protected static Path serviceAccountKubeconfig(String serviceAccount) throws Exception {
        AuthenticationV1TokenRequest issued =
                core.createNamespacedServiceAccountToken(
                        serviceAccount,
                        namespace,
                        new AuthenticationV1TokenRequest()
                                .spec(
                                        new V1TokenRequestSpec()
                                                .expirationSeconds(TimeUnit.HOURS.toSeconds(1))),
                        null,
                        null,
                        null,
                        null);
        V1TokenRequestStatus status = issued.getStatus();
        assertNotNull(status, "Missing status for the fixture ServiceAccount token request");
        String token = status.getToken();
        assertTrue(token != null && !token.isBlank(), "Missing fixture ServiceAccount token");
        KubeConfig cluster;
        try (Reader input = Files.newBufferedReader(kubeconfig, StandardCharsets.UTF_8)) {
            cluster = KubeConfig.loadKubeConfig(input);
        }
        Map<String, Object> configuration = new HashMap<>();
        configuration.put("apiVersion", "v1");
        configuration.put("kind", "Config");
        configuration.put("current-context", "fixture");
        configuration.put(
                "clusters",
                Collections.singletonList(
                        Map.of(
                                "name",
                                "fixture",
                                "cluster",
                                Map.of(
                                        "server", cluster.getServer(),
                                        "certificate-authority-data",
                                                cluster.getCertificateAuthorityData()))));
        configuration.put(
                "users",
                Collections.singletonList(
                        Map.of("name", "fixture", "user", Map.of("token", token))));
        configuration.put(
                "contexts",
                Collections.singletonList(
                        Map.of(
                                "name",
                                "fixture",
                                "context",
                                Map.of("cluster", "fixture", "user", "fixture"))));
        Path credentials = Files.createTempFile("kubernetes-application-rbac-", ".yaml");
        try {
            Files.writeString(credentials, Yaml.dump(configuration), StandardCharsets.UTF_8);
            return credentials;
        } catch (Exception failure) {
            Files.deleteIfExists(credentials);
            throw failure;
        }
    }

    /** Runs one command inside the disposable cluster for scenario-level fault injection. */
    protected static Container.ExecResult execInCluster(String... command) throws Exception {
        return k3s.execInContainer(command);
    }

    protected static KubernetesApplicationClient deployApplication(String scenario)
            throws Exception {
        return deployApplication(specification(scenario), scenario);
    }

    protected static KubernetesApplicationClient deployApplication(
            ApplicationSpecification specification, String scenario) throws Exception {
        Map<String, String> options =
                SeatunnelApplicationConfig.load(
                        scenarioFile(scenario, "application.config").toPath(),
                        Collections.emptyMap());
        return deployApplication(specification, options);
    }

    protected static KubernetesApplicationClient deployApplication(
            ApplicationSpecification specification, Map<String, String> options) throws Exception {
        ApplicationClusterDeployer applicationDeployer =
                new ApplicationClusterDeployer(DeployType.KUBERNETES, specification, options);
        return new KubernetesApplicationClient(platformMonitor, applicationDeployer.run());
    }

    protected static void awaitStatus(
            KubernetesApplicationClient application, ApplicationStatus expected) {
        withPodDiagnostics(
                application,
                () ->
                        Awaitility.await()
                                .atMost(STATUS_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                                .pollInterval(2, TimeUnit.SECONDS)
                                .untilAsserted(
                                        () ->
                                                assertEquals(
                                                        expected,
                                                        deployer.getApplicationStatus(
                                                                application.getClusterId()))));
    }

    /** Runs a polling assertion and captures the application Pods when it fails. */
    protected static void withPodDiagnostics(
            KubernetesApplicationClient application, Runnable assertion) {
        try {
            assertion.run();
        } catch (RuntimeException | Error failure) {
            recordApplicationDiagnostics(application);
            throw failure;
        }
    }

    /**
     * Captures everything needed to explain a failure: the application status, the Job status and
     * conditions, the Job events and the retained Pod logs. The Pods may already be gone when a
     * startup failure is detected, so the Job state and events are the durable evidence.
     */
    protected static void recordApplicationDiagnostics(KubernetesApplicationClient application) {
        recordApplicationDiagnostics(application, 200);
    }

    protected static void recordApplicationDiagnostics(
            KubernetesApplicationClient application, Integer tailLines) {
        String applicationId = application.getClusterId();
        try {
            LOG.error("Application {} status: {}", applicationId, application.getStatus());
        } catch (Exception failure) {
            LOG.warn("Cannot read the status of application {}", applicationId, failure);
        }
        recordJobDiagnostics(applicationId);
        try {
            Path reports = diagnosticsDirectory();
            Files.createDirectories(reports);
            for (V1Pod pod : pods(application, null)) {
                String name = pod.getMetadata().getName();
                LOG.error("Application Pod {} status: {}", name, pod.getStatus());
                try {
                    String logs =
                            core.readNamespacedPodLog(
                                    name,
                                    namespace,
                                    CONTAINER_NAME,
                                    false,
                                    false,
                                    null,
                                    null,
                                    false,
                                    null,
                                    tailLines,
                                    false);
                    Files.write(
                            reports.resolve(name + ".log"),
                            (logs == null ? "" : logs).getBytes(StandardCharsets.UTF_8));
                    LOG.error("Application Pod {} logs: {}", name, logs);
                } catch (ApiException e) {
                    LOG.warn("Cannot read logs for Pod {}", name, e);
                }
                if (pod.getStatus() != null
                        && pod.getStatus().getContainerStatuses() != null
                        && pod.getStatus().getContainerStatuses().stream()
                                .anyMatch(
                                        status ->
                                                status.getRestartCount() != null
                                                        && status.getRestartCount() > 0)) {
                    try {
                        String previous =
                                core.readNamespacedPodLog(
                                        name,
                                        namespace,
                                        CONTAINER_NAME,
                                        false,
                                        false,
                                        null,
                                        null,
                                        true,
                                        null,
                                        tailLines,
                                        false);
                        Files.writeString(
                                reports.resolve(name + "-previous.log"),
                                previous == null ? "" : previous);
                    } catch (ApiException unavailable) {
                        LOG.warn(
                                "Cannot read previous container logs for Pod {}",
                                name,
                                unavailable);
                    }
                }
            }
        } catch (Exception e) {
            LOG.warn("Cannot collect application diagnostics", e);
        }
    }

    private static void recordJobDiagnostics(String applicationId) {
        try {
            V1Job job = batch.readNamespacedJob(applicationId, namespace, null);
            LOG.error("Application Job {} status: {}", applicationId, job.getStatus());
            if (job.getStatus() != null && job.getStatus().getConditions() != null) {
                for (V1JobCondition condition : job.getStatus().getConditions()) {
                    LOG.error(
                            "Application Job {} condition: type={}, status={}, reason={}, message={}",
                            applicationId,
                            condition.getType(),
                            condition.getStatus(),
                            condition.getReason(),
                            condition.getMessage());
                }
            }
        } catch (Exception failure) {
            LOG.warn("Cannot read the Job of application {}", applicationId, failure);
        }
        try {
            CoreV1EventList events =
                    core.listNamespacedEvent(
                            namespace,
                            null,
                            null,
                            null,
                            "involvedObject.name=" + applicationId,
                            null,
                            null,
                            null,
                            null,
                            null,
                            null,
                            null);
            for (CoreV1Event event : events.getItems()) {
                LOG.error(
                        "Application event: type={}, reason={}, count={}, message={}",
                        event.getType(),
                        event.getReason(),
                        event.getCount(),
                        event.getMessage());
            }
        } catch (Exception failure) {
            LOG.warn("Cannot read the events of application {}", applicationId, failure);
        }
    }

    protected static void awaitWorkersRunning(
            KubernetesApplicationClient application, int expected) {
        withPodDiagnostics(
                application,
                () ->
                        Awaitility.await()
                                .atMost(WORKERS_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                                .pollInterval(2, TimeUnit.SECONDS)
                                .untilAsserted(
                                        () -> {
                                            ApplicationStatus status = application.getStatus();
                                            assertFalse(
                                                    status.isTerminal(),
                                                    () ->
                                                            "Application is "
                                                                    + status
                                                                    + " while waiting for "
                                                                    + expected
                                                                    + " workers");
                                            assertEquals(
                                                    1,
                                                    pods(application, "master").size(),
                                                    "The master Pod must stay alive while its workers start");
                                            List<V1Pod> workers = workers(application);
                                            assertEquals(expected, workers.size());
                                            assertTrue(
                                                    workers.stream()
                                                            .allMatch(
                                                                    pod ->
                                                                            pod.getStatus() != null
                                                                                    && "Running"
                                                                                            .equals(
                                                                                                    pod.getStatus()
                                                                                                            .getPhase())));
                                        }));
    }

    protected static void awaitWorkersRemoved(KubernetesApplicationClient application) {
        withPodDiagnostics(
                application,
                () ->
                        Awaitility.await()
                                .atMost(CLEANUP_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                                .untilAsserted(() -> assertTrue(workers(application).isEmpty())));
    }

    /** Checks that {@code path} is mounted into the Pod's container as a read-only file. */
    protected static boolean mountedReadOnly(V1Pod pod, String path) {
        return pod.getSpec().getContainers().get(0).getVolumeMounts().stream()
                .anyMatch(
                        mount ->
                                path.equals(mount.getMountPath())
                                        && Boolean.TRUE.equals(mount.getReadOnly()));
    }

    /** Failure diagnostics land next to the Maven integration-test reports. */
    private static Path diagnosticsDirectory() {
        String baseDir =
                System.getProperty(
                        "basedir",
                        PROJECT_ROOT_PATH + "/seatunnel-e2e/seatunnel-resource-managers-e2e");
        return Paths.get(baseDir, "target", "failsafe-reports");
    }

    private static void awaitAllResourcesRemoved(KubernetesApplicationClient application) {
        Awaitility.await()
                .atMost(CLEANUP_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .untilAsserted(() -> assertAllResourcesRemoved(application));
    }

    protected static void assertAllResourcesRemoved(KubernetesApplicationClient application)
            throws Exception {
        assertTrue(pods(application, null).isEmpty());
        assertTrue(
                missing(
                        () ->
                                batch.readNamespacedJob(
                                        application.getClusterId(), namespace, null)));
        assertTrue(
                missing(
                        () ->
                                core.readNamespacedService(
                                        application.getClusterId(), namespace, null)));
        assertTrue(
                missing(
                        () ->
                                core.readNamespacedSecret(
                                        application.getClusterId(), namespace, null)));
        assertTrue(
                missing(
                        () ->
                                core.readNamespacedConfigMap(
                                        application.getClusterId(), namespace, null)));
    }

    protected static boolean missing(ApiRead read) throws Exception {
        try {
            read.run();
            return false;
        } catch (ApiException e) {
            if (e.getCode() == 404) {
                return true;
            }
            throw e;
        }
    }

    protected interface ApiRead {
        void run() throws Exception;
    }

    protected static List<V1Pod> workers(KubernetesApplicationClient application) throws Exception {
        return pods(application, "worker");
    }

    protected static V1Pod masterPod(KubernetesApplicationClient application) throws Exception {
        return pods(application, "master").get(0);
    }

    private static List<V1Pod> pods(KubernetesApplicationClient application, String role)
            throws Exception {
        String selector = APPLICATION_LABEL + "=" + application.getClusterId();
        if (role != null) {
            selector += "," + ROLE_LABEL + "=" + role;
        }
        return core.listNamespacedPod(
                        namespace, null, null, null, null, selector, null, null, null, null, null,
                        null)
                .getItems();
    }

    /** Reads the two complete scenario files directly, without option overrides or templates. */
    protected static ApplicationSpecification specification(String scenario) {
        return SeatunnelApplicationConfig.parse(
                scenarioFile(scenario, "job.conf").toPath(),
                SeatunnelApplicationConfig.load(
                        scenarioFile(scenario, "application.config").toPath(),
                        Collections.emptyMap()));
    }

    /**
     * Reads the logs of a Pod of a running application; fails when the application already ended.
     */
    protected static String livePodLogs(KubernetesApplicationClient application, String name)
            throws Exception {
        ApplicationStatus status = application.getStatus();
        if (status.isTerminal() || status == ApplicationStatus.UNKNOWN) {
            throw new IllegalStateException(
                    "Application stopped while waiting for Pod " + name + " logs: " + status);
        }
        return retainedPodLogs(name);
    }

    /** Reads retained Pod logs even after the application has finished, for failure diagnostics. */
    protected static String retainedPodLogs(String name) throws Exception {
        try {
            String logs =
                    core.readNamespacedPodLog(
                            name,
                            namespace,
                            CONTAINER_NAME,
                            false,
                            false,
                            null,
                            null,
                            false,
                            null,
                            null,
                            false);
            // The API client can return null for an empty successful log response.
            return logs == null ? "" : logs;
        } catch (ApiException failure) {
            // Pod phase can become Running before kubelet makes its container log available.
            if (failure.getCode() == 400 || failure.getCode() == 404) {
                LOG.warn(
                        "Pod {} logs not yet available (HTTP {}): {}",
                        name,
                        failure.getCode(),
                        failure.getResponseBody());
                return "";
            }
            throw new ApiException(
                    "Cannot read logs for Pod "
                            + name
                            + " (HTTP "
                            + failure.getCode()
                            + "): "
                            + failure.getResponseBody(),
                    failure,
                    failure.getCode(),
                    failure.getResponseHeaders(),
                    failure.getResponseBody());
        }
    }

    /** Brings up the disposable cluster once per JVM and registers its cleanup. */
    private static synchronized void startCluster() throws Exception {
        if (started) {
            return;
        }
        started = true;
        try {
            Map<String, String> options =
                    SeatunnelApplicationConfig.load(
                            suiteFile("suite.config").toPath(), Collections.emptyMap());
            namespace = options.get(KubernetesOptions.NAMESPACE.key());
            kubeconfig = Paths.get(options.get(KubernetesOptions.KUBE_CONFIG.key()));
            String image = options.get(KubernetesOptions.IMAGE.key());
            buildApplicationImage(image);
            startK3s();
            importImage(image);
            releaseSystemCpuRequests();
            connectKubernetes();
            createNamespace();
            createSharedFixtures();
            deployer = new KubernetesApplicationClusterDescriptorFactory().create(options);
            platformMonitor = KubernetesClientFactory.create(options, false);
        } catch (Exception | AssertionError failure) {
            stopCluster();
            throw failure;
        }
        Runtime.getRuntime()
                .addShutdownHook(
                        new Thread(
                                AbstractKubernetesApplicationIT::stopCluster,
                                "kubernetes-application-e2e-cleanup"));
    }

    /** Starts the K3s container and writes the kubeconfig the submitting client uses. */
    private static void startK3s() throws Exception {
        k3s =
                new K3sContainer(DockerImageName.parse(K3S_IMAGE))
                        .withStartupTimeout(Duration.ofMinutes(3))
                        .withLogConsumer(
                                new Slf4jLogConsumer(DockerLoggerFactory.getLogger(K3S_IMAGE)));
        k3s.start();
        Files.createDirectories(kubeconfig.getParent());
        Files.write(kubeconfig, k3s.getKubeConfigYaml().getBytes(StandardCharsets.UTF_8));
    }

    /**
     * Frees CPU reservations of the cluster's system deployments. The isolation case runs two
     * masters and two workers (four CPUs and 3 GiB in total), which has to fit the standard public
     * GitHub Actions runner; actual CPU use stays shared and memory reservations are unchanged.
     */
    private static void releaseSystemCpuRequests() throws Exception {
        Container.ExecResult systemCpuRequests =
                k3s.execInContainer(
                        "kubectl",
                        "set",
                        "resources",
                        "deployment",
                        "--all",
                        "--namespace=kube-system",
                        "--requests=cpu=0");
        assertEquals(0, systemCpuRequests.getExitCode(), systemCpuRequests.getStderr());
        assertTrue(systemCpuRequests.getStdout().contains("coredns"));
    }

    /** Builds the Kubernetes clients and fails when the freshly started cluster is unreachable. */
    private static void connectKubernetes() throws Exception {
        apiClient = Config.fromConfig(kubeconfig.toString());
        apiClient.setReadTimeout(30000);
        core = new CoreV1Api(apiClient);
        batch = new BatchV1Api(apiClient);
        core.listNamespace(null, null, null, null, null, null, null, null, null, 10, null);
    }

    private static void createNamespace() throws Exception {
        core.createNamespace(
                new V1Namespace().metadata(new V1ObjectMeta().name(namespace)),
                null,
                null,
                null,
                null);
        namespaceCreated = true;
    }

    /** Removes the disposable cluster; also invoked by the JVM shutdown hook after the suite. */
    private static synchronized void stopCluster() {
        if (!started) {
            return;
        }
        started = false;
        try {
            if (deployer != null) {
                deployer.close();
            }
        } catch (Exception failure) {
            LOG.warn("Cannot close the application deployer", failure);
        } finally {
            try {
                if (namespaceCreated && core != null) {
                    core.deleteNamespace(namespace, null, null, 0, null, "Foreground", null);
                }
            } catch (Exception failure) {
                LOG.warn("Cannot delete the test namespace", failure);
            } finally {
                try {
                    if (platformMonitor != null) {
                        platformMonitor.close();
                    }
                } catch (Exception failure) {
                    LOG.warn("Cannot close the platform monitor", failure);
                }
                if (apiClient != null) {
                    apiClient.getHttpClient().dispatcher().executorService().shutdown();
                    apiClient.getHttpClient().connectionPool().evictAll();
                }
                if (k3s != null) {
                    k3s.close();
                }
                try {
                    if (kubeconfig != null) {
                        Files.deleteIfExists(kubeconfig);
                    }
                } catch (Exception failure) {
                    LOG.warn("Cannot delete the generated kubeconfig", failure);
                }
            }
        }
    }

    /**
     * Creates the suite-wide fixtures every scenario class shares: the runtime ConfigMap, the
     * application ServiceAccount and its RBAC Role/RoleBinding. Class-scoped fixtures belong in
     * {@link #startScenarioFixtures()}.
     */
    private static void createSharedFixtures() throws Exception {
        core.createNamespacedServiceAccount(
                namespace,
                Yaml.loadAs(suiteFile("service-account.yaml"), V1ServiceAccount.class),
                null,
                null,
                null,
                null);
        Map<String, String> runtimeConfiguration = new HashMap<>();
        runtimeConfiguration.put(
                "seatunnel.yaml",
                new String(
                        Files.readAllBytes(suiteFile("seatunnel.yaml").toPath()),
                        StandardCharsets.UTF_8));
        runtimeConfiguration.put(
                "log4j2_client.properties", distributionConfig("log4j2_client.properties"));
        // No hardcoded runtime files: take them from the distribution configuration.
        for (String name :
                Arrays.asList(
                        "hazelcast-master.yaml",
                        "hazelcast-worker.yaml",
                        "jvm_options",
                        "jvm_master_options",
                        "jvm_worker_options")) {
            runtimeConfiguration.put(name, distributionConfig(name));
        }
        core.createNamespacedConfigMap(
                namespace,
                new V1ConfigMap()
                        .metadata(new V1ObjectMeta().name(RUNTIME_CONFIG_MAP))
                        .data(runtimeConfiguration),
                null,
                null,
                null,
                null);
        RbacAuthorizationV1Api rbac = new RbacAuthorizationV1Api(apiClient);
        rbac.createNamespacedRole(
                namespace,
                Yaml.loadAs(suiteFile("role.yaml"), V1Role.class),
                null,
                null,
                null,
                null);
        V1RoleBinding roleBinding =
                Yaml.loadAs(suiteFile("role-binding.yaml"), V1RoleBinding.class);
        rbac.createNamespacedRoleBinding(namespace, roleBinding, null, null, null, null);
    }

    /**
     * Adds or replaces one entry of the shared runtime ConfigMap. Scenario classes that need extra
     * runtime configuration change it through this method and {@link #removeRuntimeConfigMapEntry}.
     */
    protected static void putRuntimeConfigMapEntry(String key, String value) throws Exception {
        V1ConfigMap runtime = core.readNamespacedConfigMap(RUNTIME_CONFIG_MAP, namespace, null);
        runtime.getData().put(key, value);
        core.replaceNamespacedConfigMap(
                RUNTIME_CONFIG_MAP, namespace, runtime, null, null, null, null);
    }

    /** Removes one entry that {@link #putRuntimeConfigMapEntry} added. */
    protected static void removeRuntimeConfigMapEntry(String key) throws Exception {
        V1ConfigMap runtime = core.readNamespacedConfigMap(RUNTIME_CONFIG_MAP, namespace, null);
        runtime.getData().remove(key);
        core.replaceNamespacedConfigMap(
                RUNTIME_CONFIG_MAP, namespace, runtime, null, null, null, null);
    }

    /** Reads one file of the distribution {@code config/} directory. */
    private static String distributionConfig(String name) throws IOException {
        return new String(
                Files.readAllBytes(Paths.get(PROJECT_ROOT_PATH, "config", name)),
                StandardCharsets.UTF_8);
    }

    private static void importImage(String image) throws Exception {
        LOG.info("Importing application image {} into disposable K3s", image);
        Path archive = Files.createTempFile("seatunnel-k3s-image-", ".tar");
        try {
            try (InputStream input = docker().saveImageCmd(image).exec()) {
                Files.copy(input, archive, StandardCopyOption.REPLACE_EXISTING);
            }
            k3s.copyFileToContainer(
                    MountableFile.forHostPath(archive), "/tmp/seatunnel-application-image.tar");
            Container.ExecResult imported =
                    k3s.execInContainer(
                            "ctr",
                            "--address",
                            CONTAINERD_SOCKET,
                            "--namespace",
                            "k8s.io",
                            "images",
                            "import",
                            "/tmp/seatunnel-application-image.tar");
            assertEquals(0, imported.getExitCode(), imported.getStderr());
            k3s.execInContainer("rm", "/tmp/seatunnel-application-image.tar");
        } finally {
            Files.deleteIfExists(archive);
        }
    }

    private static void buildApplicationImage(String image) throws Exception {
        LOG.info("Building application image from staged Maven test dependencies");
        Path context = Files.createTempDirectory("seatunnel-kubernetes-image-");
        try {
            Path home = context.resolve("seatunnel");
            Path starter = Files.createDirectories(home.resolve("starter"));
            Path lib = Files.createDirectories(home.resolve("lib"));
            Path connectors = Files.createDirectories(home.resolve("connectors"));
            Path platform = Files.createDirectories(home.resolve("resource-managers/kubernetes"));
            Files.copy(
                    DependencyJar.staged("seatunnel-starter.jar").path(),
                    starter.resolve("seatunnel-starter.jar"));
            Files.copy(
                    DependencyJar.staged("seatunnel-shade-hadoop3-uber.jar").path(),
                    lib.resolve("seatunnel-shade-hadoop3-uber.jar"));
            for (String connector : Arrays.asList("fake", "console", "assert", "file-local")) {
                String name = "connector-" + connector + ".jar";
                Files.copy(DependencyJar.staged(name).path(), connectors.resolve(name));
            }
            Files.copy(
                    DependencyJar.staged("seatunnel-resource-manager-kubernetes.jar").path(),
                    platform.resolve("seatunnel-resource-manager-kubernetes.jar"));
            FileUtils.copyDirectory(
                    Paths.get(PROJECT_ROOT_PATH, "config").toFile(),
                    home.resolve("config").toFile());
            FileUtils.copyDirectory(
                    Paths.get(PROJECT_ROOT_PATH, "seatunnel-core/seatunnel-starter/src/main/bin")
                            .toFile(),
                    home.resolve("bin").toFile());
            Files.copy(
                    Paths.get(PROJECT_ROOT_PATH, "plugin-mapping.properties"),
                    connectors.resolve("plugin-mapping.properties"));
            // Ship only the tiny gate fixture and its existing checkpointable split protocol.
            // No production connector or worker checkpoint-volume behavior changes.
            try (java.util.jar.JarOutputStream jar =
                    new java.util.jar.JarOutputStream(
                            Files.newOutputStream(
                                    connectors.resolve("connector-kubernetes-gated.jar")))) {
                java.util.List<Class<?>> classes = new java.util.ArrayList<>();
                classes.add(KubernetesGatedSequenceSource.class);
                classes.addAll(
                        Arrays.asList(KubernetesGatedSequenceSource.class.getDeclaredClasses()));
                for (String name :
                        Arrays.asList(
                                "CheckpointableSequenceSource",
                                "CheckpointableSequenceSourceFactory",
                                "CheckpointableSequenceSourceReader",
                                "CheckpointableSequenceSplit",
                                "CheckpointableSequenceSplitEnumerator",
                                "CheckpointableSequenceState")) {
                    classes.add(
                            Class.forName(
                                    "org.apache.seatunnel.e2e.source.checkpointable." + name));
                }
                for (Class<?> type : classes) {
                    String resource = type.getName().replace('.', '/') + ".class";
                    jar.putNextEntry(new java.util.jar.JarEntry(resource));
                    try (InputStream input = type.getClassLoader().getResourceAsStream(resource)) {
                        if (input == null)
                            throw new IOException("Missing test fixture " + resource);
                        input.transferTo(jar);
                    }
                    jar.closeEntry();
                }
                jar.putNextEntry(
                        new java.util.jar.JarEntry(
                                "META-INF/services/org.apache.seatunnel.api.table.factory.Factory"));
                jar.write(
                        (KubernetesGatedSequenceSource.Factory.class.getName() + "\n")
                                .getBytes(StandardCharsets.UTF_8));
                jar.closeEntry();
            }
            Files.writeString(
                    connectors.resolve("plugin-mapping.properties"),
                    "\nseatunnel.source.KubernetesGatedSequence = connector-kubernetes-gated\n",
                    java.nio.file.StandardOpenOption.APPEND);
            String probeClass =
                    KubernetesApplicationProbe.class.getName().replace('.', '/') + ".class";
            Path probe = home.resolve("test-probe").resolve(probeClass);
            Files.createDirectories(probe.getParent());
            try (InputStream input =
                    KubernetesApplicationProbe.class
                            .getClassLoader()
                            .getResourceAsStream(probeClass)) {
                if (input == null) {
                    throw new IOException("Missing compiled Kubernetes test probe");
                }
                Files.copy(input, probe);
            }
            Files.copy(suiteFile("Dockerfile").toPath(), context.resolve("Dockerfile"));
            docker().buildImageCmd(context.toFile())
                    .withBuildArg("JAVA_VERSION", String.valueOf(Runtime.version().feature()))
                    .withTags(Collections.singleton(image))
                    .start()
                    .awaitImageId();
        } finally {
            FileUtils.deleteDirectory(context.toFile());
        }
    }

    private static DockerClient docker() {
        return DockerClientFactory.lazyClient();
    }
}
