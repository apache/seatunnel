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

package org.apache.seatunnel.e2e.common.container.flink;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.common.utils.FileUtils;
import org.apache.seatunnel.e2e.common.container.AbstractTestContainer;
import org.apache.seatunnel.e2e.common.container.ContainerExtendedFactory;
import org.apache.seatunnel.e2e.common.container.TestContainer;
import org.apache.seatunnel.e2e.common.util.ContainerUtil;

import org.testcontainers.containers.BindMode;
import org.testcontainers.containers.Container;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.output.Slf4jLogConsumer;
import org.testcontainers.containers.wait.strategy.LogMessageWaitStrategy;
import org.testcontainers.lifecycle.Startables;
import org.testcontainers.utility.DockerLoggerFactory;

import lombok.NoArgsConstructor;
import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Paths;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

/**
 * This class is the base class of FlinkEnvironment test. The before method will create a Flink
 * cluster, and after method will close the Flink cluster. You can use {@link
 * TestContainer#executeJob} to submit a seatunnel config and run a seatunnel job.
 */
@NoArgsConstructor
@Slf4j
public abstract class AbstractTestFlinkContainer extends AbstractTestContainer {

    private static final Pattern FLINK_JOB_ID_PATTERN =
            Pattern.compile("(?i)(?:JobID|Job ID)[: ]+([0-9a-f]{32})");
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();
    private static final HttpClient HTTP_CLIENT =
            HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();
    private static final int FLINK_REST_PORT = 8081;
    private static final String SAVEPOINT_DIRECTORY =
            "file://" + CONTAINER_VOLUME_MOUNT_PATH + "/flink-savepoints";
    private static final long SAVEPOINT_TIMEOUT_MILLIS = 120_000L;

    protected static final List<String> DEFAULT_FLINK_PROPERTIES =
            Arrays.asList(
                    "jobmanager.rpc.address: jobmanager",
                    "taskmanager.numberOfTaskSlots: 10",
                    "parallelism.default: 4",
                    "env.java.opts: -Doracle.jdbc.timezoneAsRegion=false",
                    // One TaskManager serves every job of a test class, and each SeaTunnel job
                    // loads its connector jars through a fresh user-code ClassLoader. With the
                    // Flink default of 256mb the metaspace is exhausted part-way through a long
                    // class ("OutOfMemoryError: Metaspace"), which kills the TaskManager and fails
                    // whichever job happens to be running. Raise the process budget alongside it so
                    // the extra metaspace is not taken out of the derived heap/network/managed
                    // pools.
                    "taskmanager.memory.process.size: 2048m",
                    "taskmanager.memory.jvm-metaspace.size: 512m",
                    // CI runners host several containers at once, so a TaskManager can be starved
                    // of CPU for longer than the 50s Flink default before it answers a heartbeat.
                    // A missed heartbeat fails the job outright, because SeaTunnel jobs run with
                    // NoRestartBackoffTimeStrategy unless the job config asks for restarts.
                    "heartbeat.timeout: 120000",
                    "heartbeat.interval: 10000",
                    // limit restart attempts in e2e to avoid infinite retries
                    "restart-strategy: fixed-delay",
                    "restart-strategy.fixed-delay.attempts: 2",
                    "restart-strategy.fixed-delay.delay: 1000");

    // Pinned to the java11 flavour: SeaTunnel is built to Java 11 bytecode, so a Flink image on a
    // Java 8 runtime cannot load its classes.
    protected static final String DEFAULT_DOCKER_IMAGE = "flink:1.13.6-scala_2.11-java11";

    protected GenericContainer<?> jobManager;
    protected GenericContainer<?> taskManager;
    private final List<GenericContainer<?>> additionalTaskManagers = new ArrayList<>();
    private final List<ContainerExtendedFactory> extendedFactories = new ArrayList<>();

    @Override
    protected String getDockerImage() {
        return DEFAULT_DOCKER_IMAGE;
    }

    @Override
    public void startUp() throws Exception {
        FileUtils.createNewDir(HOST_VOLUME_MOUNT_PATH);
        final String dockerImage = getDockerImage();
        final String properties = String.join("\n", getFlinkProperties());
        jobManager =
                new GenericContainer<>(dockerImage)
                        .withCommand("jobmanager")
                        .withNetwork(NETWORK)
                        .withNetworkAliases("jobmanager")
                        .withExposedPorts(FLINK_REST_PORT)
                        .withEnv("FLINK_PROPERTIES", properties)
                        .withLogConsumer(
                                new Slf4jLogConsumer(
                                        DockerLoggerFactory.getLogger(dockerImage + ":jobmanager")))
                        .waitingFor(
                                new LogMessageWaitStrategy()
                                        .withRegEx(".*Starting the resource manager.*")
                                        .withStartupTimeout(Duration.ofMinutes(2)))
                        .withFileSystemBind(
                                HOST_VOLUME_MOUNT_PATH,
                                CONTAINER_VOLUME_MOUNT_PATH,
                                BindMode.READ_WRITE);
        applyJavaToolOptions(jobManager);
        copySeaTunnelStarterToContainer(jobManager);
        copySeaTunnelStarterLoggingToContainer(jobManager);
        taskManager = createTaskManagerContainer(dockerImage, properties, "taskmanager");

        Startables.deepStart(Stream.of(jobManager)).join();
        Startables.deepStart(Stream.of(taskManager)).join();
        executeExtraCommands(jobManager);
    }

    protected List<String> getFlinkProperties() {
        return DEFAULT_FLINK_PROPERTIES;
    }

    /**
     * Returns test-scoped JVM options injected through the standard launcher hook for every Java
     * process started in the Flink containers.
     *
     * @return JVM option string or {@code null} when no extra options are required
     */
    protected String getJavaToolOptions() {
        return null;
    }

    /** Creates a TaskManager container that can join the currently running JobManager. */
    protected GenericContainer<?> createTaskManagerContainer(
            String dockerImage, String properties, String logName) {
        GenericContainer<?> container =
                new GenericContainer<>(dockerImage)
                        .withCommand("taskmanager")
                        .withNetwork(NETWORK)
                        .withNetworkAliases(logName)
                        .withEnv("FLINK_PROPERTIES", properties)
                        .dependsOn(jobManager)
                        .withLogConsumer(
                                new Slf4jLogConsumer(
                                        DockerLoggerFactory.getLogger(dockerImage + ":" + logName)))
                        .waitingFor(
                                new LogMessageWaitStrategy()
                                        .withRegEx(
                                                ".*Successful registration at resource manager.*")
                                        .withStartupTimeout(Duration.ofMinutes(2)))
                        .withFileSystemBind(
                                HOST_VOLUME_MOUNT_PATH,
                                CONTAINER_VOLUME_MOUNT_PATH,
                                BindMode.READ_WRITE);
        applyJavaToolOptions(container);
        return container;
    }

    @Override
    public void tearDown() throws Exception {
        List<GenericContainer<?>> containers = new ArrayList<>(additionalTaskManagers);
        containers.add(taskManager);
        containers.add(jobManager);
        stopContainersAndDeleteVolume(containers.toArray(new GenericContainer<?>[0]));
        additionalTaskManagers.clear();
    }

    @Override
    protected String getSavePointCommand() {
        throw new UnsupportedOperationException("Not implemented");
    }

    @Override
    protected String getCancelJobCommand() {
        throw new UnsupportedOperationException("Not implemented");
    }

    @Override
    protected String getRestoreCommand() {
        throw new UnsupportedOperationException("Not implemented");
    }

    @Override
    protected List<String> getExtraStartShellCommands() {
        return Collections.emptyList();
    }

    public void executeExtraCommands(ContainerExtendedFactory extendedFactory)
            throws IOException, InterruptedException {
        extendedFactory.extend(jobManager);
        extendedFactory.extend(taskManager);
        for (GenericContainer<?> additionalTaskManager : additionalTaskManagers) {
            extendedFactory.extend(additionalTaskManager);
        }
        extendedFactories.add(extendedFactory);
    }

    @Override
    public Container.ExecResult executeJob(String confFile)
            throws IOException, InterruptedException {
        return executeJob(confFile, Collections.emptyList());
    }

    /**
     * Upper bound for one SeaTunnel job submitted through {@link #executeJob}. Every green Flink
     * E2E job finishes within minutes, so a job still running after this long has hung. Letting it
     * run until the workflow's timeout-minutes kills the whole job discards the only evidence that
     * explains the hang, the JVM thread dumps, and burns the rest of the job budget.
     */
    private static final long JOB_TIMEOUT_MINUTES = 30;

    /**
     * Upper bound, enforced on the host, for one thread dump request. The request is itself a
     * {@code docker exec}; if the Docker transport stalls instead of failing, an unbounded request
     * would block the test past {@link #JOB_TIMEOUT_MINUTES} and recreate the silent workflow-level
     * cancellation this class exists to prevent. The in-container command only needs a few seconds
     * (signal the JVMs, then sleep 5 so HotSpot can write the dumps), so a request that misses this
     * deadline is abandoned and logged. Stopping the containers in teardown remains the cleanup
     * boundary for whatever the abandoned exec left behind.
     */
    private static final long THREAD_DUMP_TIMEOUT_SECONDS = 60;

    /**
     * Shell command that asks every JVM in a container for a thread dump. SIGQUIT makes HotSpot
     * print the dump to the process's own stdout, which testcontainers already forwards into the
     * test log, so this works on images without jstack or jcmd. The JVMs are found through /proc
     * because the Flink images do not ship pgrep.
     */
    private static final String THREAD_DUMP_COMMAND =
            "for proc in /proc/[0-9]*; do"
                    + " if [ \"$(cat \"$proc/comm\" 2>/dev/null)\" = java ]; then"
                    + " kill -QUIT \"${proc#/proc/}\"; fi; done; sleep 5";

    @Override
    public Container.ExecResult executeJob(String confFile, List<String> variables)
            throws IOException, InterruptedException {
        log.info("test in container: {}", identifier());
        ExecutorService executor = newDaemonExecutor("flink-e2e-job-" + identifier());
        Future<Container.ExecResult> result =
                executor.submit(() -> executeJob(jobManager, confFile, null, variables));
        try {
            return result.get(getJobTimeout().toMillis(), TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            // Capture the state of both JVMs before anything is torn down. Each request is bounded
            // on the host (see THREAD_DUMP_TIMEOUT_SECONDS), so a stalled first request cannot
            // prevent the second one or the timeout failure below.
            dumpJvmThreads("jobmanager", jobManager);
            dumpJvmThreads("taskmanager", taskManager);
            result.cancel(true);
            throw new IllegalStateException(
                    "SeaTunnel job "
                            + confFile
                            + " did not finish within "
                            + getJobTimeout().toMinutes()
                            + " minutes on "
                            + identifier()
                            + "; thread dumps of the JobManager and TaskManager JVMs were"
                            + " requested and are in their container logs above",
                    e);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof IOException) {
                throw (IOException) cause;
            }
            if (cause instanceof InterruptedException) {
                throw (InterruptedException) cause;
            }
            if (cause instanceof RuntimeException) {
                throw (RuntimeException) cause;
            }
            throw new IllegalStateException(cause);
        } finally {
            executor.shutdownNow();
        }
    }

    /**
     * How long {@link #executeJob} waits for the job before treating it as hung. Overridden by unit
     * tests so the timeout path can be exercised without a real 30-minute job.
     */
    Duration getJobTimeout() {
        return Duration.ofMinutes(JOB_TIMEOUT_MINUTES);
    }

    /**
     * How long {@link #dumpJvmThreads} waits for one thread dump request on the host side.
     * Overridden by unit tests so a stalled request can be simulated within a test budget.
     */
    Duration getThreadDumpTimeout() {
        return Duration.ofSeconds(THREAD_DUMP_TIMEOUT_SECONDS);
    }

    /**
     * Requests thread dumps from every JVM in the container and waits at most {@link
     * #getThreadDumpTimeout()} for the request to return. Failures and timeouts are only logged:
     * the dumps are diagnostics for the job timeout, and must never replace or delay it.
     */
    private void dumpJvmThreads(String role, GenericContainer<?> container) {
        ExecutorService executor = newDaemonExecutor("flink-e2e-thread-dump-" + role);
        Future<Container.ExecResult> dump =
                executor.submit(() -> container.execInContainer("bash", "-c", THREAD_DUMP_COMMAND));
        try {
            Container.ExecResult result =
                    dump.get(getThreadDumpTimeout().toMillis(), TimeUnit.MILLISECONDS);
            log.warn(
                    "Requested thread dumps from the {} JVMs (exit code {}) {}{}",
                    role,
                    result.getExitCode(),
                    result.getStdout(),
                    result.getStderr());
        } catch (TimeoutException e) {
            log.warn(
                    "Thread dump request to the {} JVMs did not return within {}; abandoning it so"
                            + " the job timeout can still be reported",
                    role,
                    getThreadDumpTimeout());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.warn("Interrupted while requesting thread dumps from the {} JVMs", role, e);
        } catch (Exception e) {
            log.warn("Could not request thread dumps from the {} JVMs", role, e);
        } finally {
            // Also interrupts a request that missed the deadline, so the daemon thread does not
            // keep a stalled docker exec alive for the rest of the JVM's life.
            dump.cancel(true);
            executor.shutdownNow();
        }
    }

    /**
     * Daemon threads keep a stalled docker exec from pinning the JVM after the test has already
     * failed; the surefire/failsafe fork must still be able to exit.
     */
    private static ExecutorService newDaemonExecutor(String threadName) {
        return Executors.newSingleThreadExecutor(
                runnable -> {
                    Thread thread = new Thread(runnable, threadName);
                    thread.setDaemon(true);
                    return thread;
                });
    }

    @Override
    public String getServerLogs() {
        StringBuilder logs = new StringBuilder(jobManager.getLogs()).append('\n');
        logs.append(taskManager.getLogs());
        for (GenericContainer<?> additionalTaskManager : additionalTaskManagers) {
            logs.append('\n').append(additionalTaskManager.getLogs());
        }
        return logs.toString();
    }

    public String executeJobManagerInnerCommand(String command)
            throws IOException, InterruptedException {
        return jobManager.execInContainer("bash", "-c", command).getStdout();
    }

    /**
     * Executes a shell command inside the TaskManager container after the cluster has started.
     *
     * @param command shell command evaluated by bash
     * @return standard output captured from the TaskManager container
     * @throws IOException when docker exec fails
     * @throws InterruptedException when the docker exec call is interrupted
     */
    public String executeTaskManagerInnerCommand(String command)
            throws IOException, InterruptedException {
        return taskManager.execInContainer("bash", "-c", command).getStdout();
    }

    public String getJobManagerHost() {
        return jobManager.getHost();
    }

    public int getJobManagerRestPort() {
        return jobManager.getMappedPort(FLINK_REST_PORT);
    }

    /** Submits a detached Flink job and returns its Flink job ID. */
    public String submitDetachedJob(String confFile, List<String> variables)
            throws IOException, InterruptedException {
        return submitDetachedJob(confFile, variables, null);
    }

    /** Submits a detached Flink job restored from the supplied savepoint. */
    public String submitDetachedJob(String confFile, List<String> variables, String savepointPath)
            throws IOException, InterruptedException {
        List<String> engineArguments = new ArrayList<>();
        engineArguments.add("-d");
        if (savepointPath != null) {
            // Passing -s reaches Flink's savepoint-specific commons-cli path. Connector jars can
            // carry an older commons-cli version, so use Flink's equivalent dynamic configuration
            // to keep savepoint restore compatible across all tested Flink versions.
            engineArguments.add("-Dexecution.savepoint.path=" + savepointPath);
        }
        Container.ExecResult result =
                executeJob(jobManager, confFile, null, variables, engineArguments);
        if (result.getExitCode() != 0) {
            throw new IllegalStateException(
                    "Failed to submit detached Flink job: " + result.getStderr());
        }
        return submittedJobId(result.getStdout());
    }

    private static String submittedJobId(String output) {
        Matcher matcher = FLINK_JOB_ID_PATTERN.matcher(output);
        if (!matcher.find()) {
            throw new IllegalStateException(
                    "Cannot find Flink job ID in submission output: " + output);
        }
        return matcher.group(1);
    }

    /** Triggers a savepoint through Flink's REST API and returns its external path. */
    public String triggerSavepoint(String jobId) throws IOException, InterruptedException {
        prepareSavepointDirectory(jobManager);
        prepareSavepointDirectory(taskManager);
        ObjectNode requestBody = OBJECT_MAPPER.createObjectNode();
        requestBody.put("target-directory", SAVEPOINT_DIRECTORY);
        requestBody.put("cancel-job", false);
        JsonNode triggerResponse =
                executeFlinkRestRequest(
                        "POST",
                        flinkRestEndpoint() + "/jobs/" + jobId + "/savepoints",
                        requestBody.toString());
        String triggerId = triggerResponse.path("request-id").asText();
        if (triggerId.isEmpty()) {
            throw new IllegalStateException(
                    "Cannot find savepoint request ID in Flink response: " + triggerResponse);
        }

        long deadline = System.currentTimeMillis() + SAVEPOINT_TIMEOUT_MILLIS;
        while (System.currentTimeMillis() < deadline) {
            JsonNode status =
                    executeFlinkRestRequest(
                            "GET",
                            flinkRestEndpoint() + "/jobs/" + jobId + "/savepoints/" + triggerId,
                            null);
            String statusId = status.path("status").path("id").asText();
            if ("COMPLETED".equals(statusId)) {
                JsonNode operation = status.path("operation");
                JsonNode failureCause = operation.path("failure-cause");
                if (!failureCause.isMissingNode() && !failureCause.isNull()) {
                    throw new IllegalStateException("Failed to trigger savepoint: " + failureCause);
                }
                String location = operation.path("location").asText();
                if (location.isEmpty()) {
                    throw new IllegalStateException(
                            "Completed savepoint has no external path: " + status);
                }
                return location;
            }
            if ("FAILED".equals(statusId)) {
                throw new IllegalStateException("Failed to trigger savepoint: " + status);
            }
            Thread.sleep(200L);
        }
        throw new IllegalStateException(
                "Timed out waiting for savepoint " + triggerId + " of job " + jobId);
    }

    private void prepareSavepointDirectory(GenericContainer<?> container)
            throws IOException, InterruptedException {
        Container.ExecResult result =
                container.execInContainer(
                        "bash",
                        "-c",
                        "mkdir -p "
                                + CONTAINER_VOLUME_MOUNT_PATH
                                + "/flink-savepoints && chmod 777 "
                                + CONTAINER_VOLUME_MOUNT_PATH
                                + "/flink-savepoints");
        if (result.getExitCode() != 0) {
            throw new IllegalStateException(
                    "Failed to prepare savepoint directory: " + result.getStderr());
        }
    }

    /** Cancels a running Flink job through Flink's REST API. */
    public void cancelFlinkJob(String jobId) throws IOException {
        executeFlinkRestRequest(
                "PATCH", flinkRestEndpoint() + "/jobs/" + jobId + "?mode=cancel", null);
    }

    /** Returns the number of TaskManagers currently registered with the Flink cluster. */
    public int getRegisteredTaskManagerCount() throws IOException {
        return executeFlinkRestRequest("GET", flinkRestEndpoint() + "/taskmanagers", null)
                .path("taskmanagers")
                .size();
    }

    /** Reads the archived errors for the Flink job identified by this CLI invocation. */
    public String getJobExceptions(Container.ExecResult result) throws IOException {
        String jobId = submittedJobId(result.getStdout() + "\n" + result.getStderr());
        return executeFlinkRestRequest(
                        "GET", flinkRestEndpoint() + "/jobs/" + jobId + "/exceptions", null)
                .toString();
    }

    private String flinkRestEndpoint() {
        return "http://" + jobManager.getHost() + ":" + jobManager.getMappedPort(FLINK_REST_PORT);
    }

    private JsonNode executeFlinkRestRequest(String method, String url, String body)
            throws IOException {
        HttpRequest.BodyPublisher publisher =
                body == null
                        ? HttpRequest.BodyPublishers.noBody()
                        : HttpRequest.BodyPublishers.ofString(body);
        HttpRequest request =
                HttpRequest.newBuilder(URI.create(url))
                        .timeout(Duration.ofSeconds(10))
                        .header("Content-Type", "application/json")
                        .method(method, publisher)
                        .build();
        HttpResponse<String> response;
        try {
            response = HTTP_CLIENT.send(request, HttpResponse.BodyHandlers.ofString());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted while calling Flink REST API", e);
        }
        if (response.statusCode() < 200 || response.statusCode() >= 300) {
            throw new IllegalStateException(
                    "Flink REST request failed with status "
                            + response.statusCode()
                            + ": "
                            + response.body());
        }
        return response.body().isEmpty()
                ? OBJECT_MAPPER.createObjectNode()
                : OBJECT_MAPPER.readTree(response.body());
    }

    /**
     * Restarts the TaskManager container and reapplies connector extensions. The JobManager stays
     * alive so Flink must recover the running job from its latest completed checkpoint.
     */
    public synchronized void restartTaskManager() throws Exception {
        taskManager.stop();
        Startables.deepStart(Stream.of(taskManager)).join();
        applyExtendedFactories(taskManager);
    }

    /** Starts another TaskManager while leaving the primary TaskManager running. */
    public synchronized void startAdditionalTaskManager() throws Exception {
        int taskManagerNumber = additionalTaskManagers.size() + 2;
        GenericContainer<?> additionalTaskManager =
                createTaskManagerContainer(
                        getDockerImage(),
                        String.join("\n", getFlinkProperties()),
                        "taskmanager-" + taskManagerNumber);
        try {
            Startables.deepStart(Stream.of(additionalTaskManager)).join();
            applyExtendedFactories(additionalTaskManager);
            additionalTaskManagers.add(additionalTaskManager);
        } catch (Exception e) {
            additionalTaskManager.stop();
            throw e;
        }
    }

    /** Stops only the primary TaskManager, leaving any additional TaskManagers available. */
    public synchronized void stopTaskManager() {
        taskManager.stop();
    }

    /** Stops and forgets all additional TaskManagers created for a test. */
    public synchronized void stopAdditionalTaskManagers() {
        for (GenericContainer<?> additionalTaskManager : additionalTaskManagers) {
            additionalTaskManager.stop();
        }
        additionalTaskManagers.clear();
    }

    private void applyExtendedFactories(GenericContainer<?> container) throws Exception {
        for (ContainerExtendedFactory extendedFactory : extendedFactories) {
            extendedFactory.extend(container);
        }
    }

    @Override
    public void copyFileToContainer(String path, String targetPath) {
        ContainerUtil.copyFileIntoContainers(
                ContainerUtil.getResourcesFile(path).toPath(), targetPath, jobManager);
    }

    @Override
    public void copyAbsolutePathToContainer(String path, String targetPath) {
        ContainerUtil.copyFileIntoContainers(Paths.get(path), targetPath, jobManager);
    }

    /**
     * Uses the standard JVM launcher environment hook so both Flink daemons and helper Java
     * processes observe the same system properties in E2E tests.
     *
     * @param container Flink runtime container being prepared before startup
     */
    protected void applyJavaToolOptions(GenericContainer<?> container) {
        String javaToolOptions = getJavaToolOptions();
        if (javaToolOptions != null && !javaToolOptions.trim().isEmpty()) {
            container.withEnv("JAVA_TOOL_OPTIONS", javaToolOptions);
        }
    }
}
