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

package org.apache.seatunnel.core.starter.seatunnel;

import org.apache.seatunnel.api.annotation.Experimental;
import org.apache.seatunnel.api.event.EventProcessor;
import org.apache.seatunnel.engine.cluster.exception.ClusterUnavailableException;
import org.apache.seatunnel.engine.cluster.rpc.InMemoryRpcDispatcher;
import org.apache.seatunnel.engine.cluster.serialization.JavaTaskPayloadSerializer;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.cluster.ClusterBackend;
import org.apache.seatunnel.engine.common.config.cluster.ClusterConfig;
import org.apache.seatunnel.engine.common.config.cluster.ClusterWorkerConfig;
import org.apache.seatunnel.engine.common.config.server.DedicatedWorkerConfig;
import org.apache.seatunnel.engine.common.config.server.WorkerMode;
import org.apache.seatunnel.engine.common.runtime.ExecutionMode;
import org.apache.seatunnel.engine.core.classloader.ClassLoaderService;
import org.apache.seatunnel.engine.core.classloader.DefaultClassLoaderService;
import org.apache.seatunnel.engine.rpc.GrpcRpcClient;
import org.apache.seatunnel.engine.rpc.GrpcRpcServer;
import org.apache.seatunnel.engine.rpc.NodeRole;
import org.apache.seatunnel.engine.server.CheckpointService;
import org.apache.seatunnel.engine.server.CoordinatorService;
import org.apache.seatunnel.engine.server.EngineRpcTarget;
import org.apache.seatunnel.engine.server.JettyService;
import org.apache.seatunnel.engine.server.SeaTunnelHealthMonitor;
import org.apache.seatunnel.engine.server.TaskExecutionService;
import org.apache.seatunnel.engine.server.checkpoint.monitor.CheckpointMonitorService;
import org.apache.seatunnel.engine.server.common.SeaTunnelEngineContext;
import org.apache.seatunnel.engine.server.common.statestore.inmemory.InMemoryEngineStateStores;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.metrics.QuorumTaskMetricsSource;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;
import org.apache.seatunnel.engine.server.metrics.TaskMetricsSource;
import org.apache.seatunnel.engine.server.resourcemanager.dedicated.DedicatedWorkerAttributes;
import org.apache.seatunnel.engine.server.resourcemanager.dedicated.process.LocalWorkerAgent;
import org.apache.seatunnel.engine.server.resourcemanager.dedicated.process.ScriptWorkerProcessLauncher;
import org.apache.seatunnel.engine.server.resourcemanager.dedicated.process.rpc.WorkerAgentRpcService;
import org.apache.seatunnel.engine.server.rpc.CheckpointRpcService;
import org.apache.seatunnel.engine.server.rpc.CoordinatorReporter;
import org.apache.seatunnel.engine.server.rpc.CoordinatorRpc;
import org.apache.seatunnel.engine.server.rpc.GrpcTaskRpcTransport;
import org.apache.seatunnel.engine.server.rpc.QuorumCoordinatorReporter;
import org.apache.seatunnel.engine.server.rpc.ResourceRpcService;
import org.apache.seatunnel.engine.server.rpc.TaskRpcService;
import org.apache.seatunnel.engine.server.service.jar.ConnectorPackageService;
import org.apache.seatunnel.engine.server.service.slot.QuorumSlotService;
import org.apache.seatunnel.engine.server.service.slot.SlotService;
import org.apache.seatunnel.engine.server.telemetry.log.TaskLogManagerService;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.hazelcast.cluster.Address;

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.lang.management.OperatingSystemMXBean;
import java.lang.reflect.Method;
import java.net.InetAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Collections;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.CountDownLatch;

/**
 * One data-plane worker of the quorum control plane.
 *
 * <p>The process starts no Hazelcast member. It owns the task execution service, a fixed-slot
 * service, an in-process state-store bundle and one engine RPC listener, registers with the
 * coordinator through {@link QuorumWorkerMembership}, and reports task state, metrics and job
 * events back over the engine gRPC transport.
 *
 * <p>The node serves the worker-facing engine methods. Coordinator-only methods stay on the
 * controller: a handler that needs a coordinator fails with a control-plane error that names the
 * controller instead of a null pointer.
 *
 * <p>Usage: {@code seatunnel-quorum-worker.sh [-c config/seatunnel.yaml]}.
 */
@Experimental
public final class QuorumWorkerNode implements EngineRpcTarget, AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(QuorumWorkerNode.class);

    private final SeaTunnelConfig seaTunnelConfig;
    private final ClusterWorkerConfig workerConfig;
    private final InMemoryRpcDispatcher dispatcher = new InMemoryRpcDispatcher();

    private volatile boolean running;
    private SeaTunnelEngineContext engineContext;
    private ClassLoaderService classLoaderService;
    private TaskExecutionService taskExecutionService;
    private QuorumSlotService slotService;
    private TaskMetricsSource taskMetricsSource;
    private GrpcRpcServer rpcServer;
    private QuorumWorkerMembership membership;
    private LocalWorkerAgent dedicatedWorkerAgent;
    private GrpcTaskRpcTransport taskRpcTransport;
    private QuorumWorkerMembership.WorkerDiscovery discovery;
    private String workerAddress;
    private JettyService jettyService;
    private volatile int httpPort = -1;

    private QuorumWorkerNode(SeaTunnelConfig seaTunnelConfig) {
        this.seaTunnelConfig = seaTunnelConfig;
        this.workerConfig = seaTunnelConfig.getEngineConfig().getClusterConfig().getWorker();
    }

    /**
     * Validates the configuration, starts the node and registers it with the coordinator.
     *
     * @param seaTunnelConfig parsed engine configuration
     * @return the started node, owned by the caller
     * @throws Exception when the configuration cannot run a quorum worker, no controller answers or
     *     the worker's RPC listener cannot bind
     */
    public static QuorumWorkerNode start(SeaTunnelConfig seaTunnelConfig) throws Exception {
        QuorumWorkerNode node = new QuorumWorkerNode(seaTunnelConfig);
        try {
            node.startComponents();
            return node;
        } catch (Throwable t) {
            node.close();
            throw t;
        }
    }

    private void startComponents() throws Exception {
        EngineConfig engineConfig = seaTunnelConfig.getEngineConfig();
        if (engineConfig.getMode() == ExecutionMode.LOCAL) {
            throw new IllegalStateException(
                    "A local-mode configuration cannot run a quorum worker; run this script "
                            + "with the cluster seatunnel.yaml");
        }
        ClusterConfig clusterConfig = engineConfig.getClusterConfig();
        if (clusterConfig.getBackend() != ClusterBackend.RAFT) {
            throw new IllegalStateException(
                    "cluster.backend is "
                            + clusterConfig.getBackend()
                            + "; set cluster.backend: raft to run a quorum worker");
        }
        if (engineConfig.getClusterRole() == EngineConfig.ClusterRole.MASTER) {
            throw new IllegalStateException(
                    "A master-only role cannot run a quorum worker; use role worker, and start "
                            + "controllers with seatunnel-quorum-controller.sh");
        }

        // A child worker inherits the machine's seatunnel.yaml, so it must take its identity, slot
        // count and inbound port from the launch environment before it discovers the coordinator.
        Map<String, String> dedicatedAttributes = applyChildWorkerOverrides(engineConfig);
        String bindHost = workerConfig.getHost() == null ? "0.0.0.0" : workerConfig.getHost();
        String advertisedHost = advertisedHost(workerConfig);
        if (dedicatedAttributes.isEmpty() && engineConfig.getWorkerMode() == WorkerMode.DEDICATED) {
            dedicatedAttributes = startDedicatedAgent(engineConfig, advertisedHost);
        }

        // The cluster id is needed before this worker can start its own listener, and the listener
        // must exist before the worker registers the address peers will call.
        discovery = QuorumWorkerMembership.discover(seaTunnelConfig);
        rpcServer =
                GrpcRpcServer.builder()
                        .setClusterId(discovery.getClusterId())
                        .setHost(bindHost)
                        .setPort(workerConfig.getRpcPort())
                        .setRole(NodeRole.WORKER)
                        .setWorkerMode(engineConfig.getWorkerMode().name().toLowerCase(Locale.ROOT))
                        .setRegistry(dispatcher)
                        .build();
        workerAddress = advertisedHost + ":" + rpcServer.getPort();

        engineContext = SeaTunnelEngineContext.builder(new InMemoryEngineStateStores()).build();
        classLoaderService =
                new DefaultClassLoaderService(engineConfig.isClassloaderCacheMode(), null);
        taskExecutionService =
                new TaskExecutionService(
                        classLoaderService,
                        null,
                        engineContext,
                        null,
                        new JavaTaskPayloadSerializer());
        // Frames that name the sender carry this worker's advertised address.
        taskExecutionService.setLocalAddress(new Address(advertisedHost, rpcServer.getPort()));
        // A pull-based metrics request is answered from this worker's task contexts.
        taskMetricsSource = new QuorumTaskMetricsSource(taskExecutionService);
        slotService =
                new QuorumSlotService(
                        new Address(advertisedHost, rpcServer.getPort()),
                        taskExecutionService,
                        engineConfig.getSlotServiceConfig());
        slotService.setAttributes(dedicatedAttributes);
        if (dedicatedWorkerAgent != null) {
            // A resident worker in dedicated mode only launches children; it must never be picked
            // by a slot request.
            slotService.markSlotless();
        }
        slotService.init();

        // Register before the coordinator learns the address, so the first call it makes after the
        // registration always finds its handler.
        TaskRpcService.register(dispatcher, this);
        CheckpointRpcService.register(dispatcher, this);
        ResourceRpcService.register(dispatcher, this);
        if (dedicatedWorkerAgent != null) {
            WorkerAgentRpcService.register(dispatcher, dedicatedWorkerAgent);
        }
        // The worker binds its own REST listener, so it answers the node-local port lookup
        // itself; the coordinator uses this to fan out log and metric requests to every member.
        dispatcher.register(
                CoordinatorRpc.NODE_HTTP_PORT,
                request -> {
                    CoordinatorRpc.decodeNodeHttpPortRequest(request);
                    return CoordinatorRpc.encodeNodeHttpPortResponse(getHttpPort());
                });

        membership = QuorumWorkerMembership.start(discovery, workerAddress, seaTunnelConfig);
        membership.setIsolationListener(this::stopIsolatedDataPlane);
        discovery.close();
        // The metric MEMBER tag carries the id the coordinator assigned this worker.
        taskExecutionService.setLocalMemberId(membership.getWorkerId());

        GrpcRpcClient client = membership.getClient();
        long generation = membership.getCoordinatorGeneration();
        taskRpcTransport = new GrpcTaskRpcTransport(client, membership::getCoordinatorGeneration);
        CoordinatorReporter reporter =
                new QuorumCoordinatorReporter(
                        (method, payload) -> client.callCoordinator(method, generation, payload),
                        this::isRunning);
        taskExecutionService.setCoordinatorReporter(reporter);
        taskExecutionService.setTaskRpcTransport(taskRpcTransport);
        taskExecutionService.start();
        if (engineConfig.getHttpConfig().isEnabled()
                || engineConfig.getHttpConfig().isEnableHttps()) {
            if (engineConfig.getClusterRole() == EngineConfig.ClusterRole.MASTER_AND_WORKER
                    && engineConfig.getHttpConfig().isEnabled()
                    && !engineConfig.getHttpConfig().isEnableDynamicPort()) {
                // In a merged process the controller has already bound the configured REST port,
                // so a second listener on it cannot start. Peers learn the worker's port from the
                // node-local NODE_HTTP_PORT lookup, so the next free port in the range is enough.
                engineConfig.getHttpConfig().setEnableDynamicPort(true);
            }
            // The worker exposes its node-local endpoints; coordinator-bound requests are
            // forwarded to the leader by the REST forwarding filter.
            jettyService =
                    new JettyService(
                            new QuorumWorkerRestNodeContext(
                                    this,
                                    seaTunnelConfig,
                                    new Address(advertisedHost, rpcServer.getPort()),
                                    client,
                                    membership::getCoordinatorGeneration,
                                    membership),
                            seaTunnelConfig);
            jettyService.createJettyServer();
            httpPort = jettyService.getHttpPort();
        }
        running = true;

        LOG.info(
                "Quorum worker {} started at {} with {} fixed slot(s), REST port {}; report "
                        + "generation {}",
                membership.getWorkerId(),
                workerAddress,
                engineConfig.getSlotServiceConfig().getSlotNum(),
                httpPort,
                generation);
    }

    /**
     * Stops the data plane after the lease could not be renewed.
     *
     * <p>The coordinator will fence this process and reschedule its work, so the local tasks must
     * stop instead of running beside their replacements. Reporting also stops: retrying against a
     * coordinator that has already fenced this worker would never succeed.
     */
    private void stopIsolatedDataPlane() {
        LOG.error(
                "Quorum worker {} isolated itself; cancelling all local task groups",
                getWorkerId());
        running = false;
        TaskExecutionService service = taskExecutionService;
        if (service != null) {
            service.cancelAllTaskGroups();
        }
    }

    /**
     * Applies the identity a child worker receives from its agent.
     *
     * <p>A child shares the machine's {@code seatunnel.yaml}, so its node id, fixed slot count and
     * inbound port would otherwise collide with the resident worker and its siblings. Identity and
     * limits come only from the agent's launch environment, never from the job configuration.
     *
     * @param engineConfig engine configuration to adjust in place
     * @return child-worker registration attributes, or an empty map when this is not a child
     */
    private static Map<String, String> applyChildWorkerOverrides(EngineConfig engineConfig) {
        String ownerText = System.getenv(ScriptWorkerProcessLauncher.OWNER_JOB_ENV);
        if (ownerText == null || ownerText.trim().isEmpty()) {
            return Collections.emptyMap();
        }
        String resourceId = System.getenv(ScriptWorkerProcessLauncher.RESOURCE_ID_ENV);
        if (resourceId == null || resourceId.trim().isEmpty()) {
            throw new IllegalStateException(
                    "A dedicated child worker needs "
                            + ScriptWorkerProcessLauncher.RESOURCE_ID_ENV
                            + "; start it through the resident worker's agent");
        }
        long ownerJobId;
        int slots;
        int rpcPort;
        try {
            ownerJobId = Long.parseLong(ownerText.trim());
            slots = Integer.parseInt(requireEnv(ScriptWorkerProcessLauncher.SLOTS_ENV).trim());
            String port = System.getenv(ScriptWorkerProcessLauncher.RPC_PORT_ENV);
            rpcPort = port == null || port.trim().isEmpty() ? 0 : Integer.parseInt(port.trim());
        } catch (NumberFormatException e) {
            throw new IllegalStateException(
                    "The dedicated worker launch environment is malformed: " + e.getMessage(), e);
        }
        ClusterConfig clusterConfig = engineConfig.getClusterConfig();
        // The membership worker id is the node id, so the resource id also gives the child a
        // cluster-wide unique identity and lets the coordinator match it to the driver's record.
        clusterConfig.setNodeId(resourceId);
        engineConfig.getSlotServiceConfig().setDynamicSlot(false);
        engineConfig.getSlotServiceConfig().setSlotNum(slots);
        if (rpcPort > 0) {
            clusterConfig.getWorker().setRpcPort(rpcPort);
        }
        // Siblings on one host share the machine's REST port; let each child pick its own.
        engineConfig.getHttpConfig().setEnableDynamicPort(true);
        return DedicatedWorkerAttributes.worker(ownerJobId, resourceId);
    }

    /**
     * Starts the agent of a resident worker in dedicated mode.
     *
     * <p>The agent owns child processes, adopts those recorded before an agent restart and answers
     * the coordinator's launch, terminate and process-list calls. Its host capacity is advertised
     * through the worker's registration attributes.
     *
     * @param engineConfig engine configuration
     * @param hostId host identity the coordinator uses for placement
     * @return agent registration attributes
     */
    private Map<String, String> startDedicatedAgent(EngineConfig engineConfig, String hostId) {
        DedicatedWorkerConfig config = engineConfig.getDedicatedWorkerConfig();
        Path home = seatunnelHome();
        Path stateDirectory = home.resolve("tmp").resolve("dedicated-worker");
        Path logRoot = home.resolve("logs").resolve("dedicated-worker");
        try {
            Files.createDirectories(stateDirectory);
            Files.createDirectories(logRoot);
        } catch (IOException e) {
            throw new IllegalStateException(
                    "Cannot create the dedicated worker directories under " + home, e);
        }
        Map<String, String> environment = new HashMap<>();
        // The child must read the same seatunnel.yaml the agent received on its command line.
        String selectedConfig = System.getProperty("seatunnel.config");
        if (selectedConfig != null && !selectedConfig.trim().isEmpty()) {
            environment.put("SEATUNNEL_CONFIG", selectedConfig);
        }
        LocalWorkerAgent agent =
                new LocalWorkerAgent(
                        hostId,
                        new ScriptWorkerProcessLauncher(home, environment),
                        stateDirectory,
                        logRoot,
                        config.getMaxConcurrentLaunchesPerHost(),
                        config.getPortRange());
        agent.recover();
        this.dedicatedWorkerAgent = agent;
        int capacity = Math.max(1, detectHostMemoryMb());
        if (config.getMaxMemoryMbPerHost() != null) {
            capacity = Math.min(capacity, config.getMaxMemoryMbPerHost());
        }
        LOG.info(
                "Dedicated worker agent started on {} with {} MiB capacity; it launches children "
                        + "from {} and keeps their logs under {}",
                hostId,
                capacity,
                home,
                logRoot);
        return DedicatedWorkerAttributes.agent(capacity);
    }

    private static Path seatunnelHome() {
        String home = System.getProperty("seatunnel.home");
        if (home == null || home.trim().isEmpty()) {
            home = System.getenv("SEATUNNEL_HOME");
        }
        if (home == null || home.trim().isEmpty()) {
            throw new IllegalStateException(
                    "worker-mode=dedicated needs a packaged SeaTunnel installation with "
                            + "bin/seatunnel-cluster.sh; set -Dseatunnel.home or SEATUNNEL_HOME");
        }
        Path path = Paths.get(home);
        if (!Files.isRegularFile(path.resolve("bin").resolve("seatunnel-cluster.sh"))) {
            throw new IllegalStateException(
                    "worker-mode=dedicated launches child workers with "
                            + path.resolve("bin").resolve("seatunnel-cluster.sh")
                            + ", but that script does not exist");
        }
        return path.toAbsolutePath().normalize();
    }

    private static int detectHostMemoryMb() {
        try {
            OperatingSystemMXBean bean = ManagementFactory.getOperatingSystemMXBean();
            Method totalMemory = bean.getClass().getMethod("getTotalMemorySize");
            Object value = totalMemory.invoke(bean);
            if (value instanceof Long && (Long) value > 0) {
                return (int) ((Long) value / (1024L * 1024L));
            }
        } catch (ReflectiveOperationException | RuntimeException ignored) {
            // A JDK without the com.sun extension falls back to the heap the JVM was given.
        }
        return (int) (Runtime.getRuntime().maxMemory() / (1024L * 1024L));
    }

    private static String requireEnv(String name) {
        String value = System.getenv(name);
        if (value == null || value.trim().isEmpty()) {
            throw new IllegalStateException(
                    "A dedicated child worker needs the " + name + " environment variable");
        }
        return value;
    }

    private static String advertisedHost(ClusterWorkerConfig workerConfig) throws Exception {
        if (workerConfig.getHost() != null) {
            return workerConfig.getHost();
        }
        // Binding every interface but advertising the local host name keeps the registered
        // address reachable from other nodes instead of inviting them to call 0.0.0.0.
        return InetAddress.getLocalHost().getHostName();
    }

    /** @return the address this worker registered with the coordinator */
    public String getWorkerAddress() {
        return workerAddress;
    }

    /** @return the worker id this process registered */
    public String getWorkerId() {
        return membership == null ? null : membership.getWorkerId();
    }

    /** @return the membership lease epoch */
    public long getEpoch() {
        return membership == null ? -1L : membership.getEpoch();
    }

    /** @return whether the lease could not be renewed and the data plane must stop */
    public boolean isIsolated() {
        return membership != null && membership.isIsolated();
    }

    @Override
    public SeaTunnelEngineContext getEngineContext() {
        return engineContext;
    }

    @Override
    public TaskExecutionService getTaskExecutionService() {
        return taskExecutionService;
    }

    @Override
    public CoordinatorService getCoordinatorService() {
        throw new ClusterUnavailableException(
                "This is a quorum worker and has no coordinator service; call the controller "
                        + "that owns job "
                        + "coordination instead");
    }

    @Override
    public EventProcessor getEventProcessor() {
        // Events are forwarded to the coordinator, which owns the handler fan-out.
        return null;
    }

    @Override
    public SlotService getSlotService() {
        return slotService;
    }

    @Override
    public TaskMetricsSource getTaskMetricsSource() {
        return taskMetricsSource;
    }

    @Override
    public CheckpointService getCheckpointService() {
        // Checkpointing is coordinated by the controller; a worker only executes barriers.
        return null;
    }

    @Override
    public CheckpointMonitorService getCheckpointMonitorService() {
        return null;
    }

    @Override
    public TaskLogManagerService getTaskLogManagerService() {
        // Task logging is a coordinator-side feature today; the worker has no log manager.
        return null;
    }

    @Override
    public SeaTunnelHealthMonitor getSeaTunnelHealthMonitor() {
        return null;
    }

    @Override
    public boolean taskIsEnded(TaskGroupLocation taskGroupLocation) {
        return taskExecutionService != null
                && taskExecutionService.isTaskGroupEnded(taskGroupLocation);
    }

    @Override
    public void updateMetrics(Map<TaskLocation, SeaTunnelMetricsContext> localMap) {
        engineContext.getStateStores().metricsSnapshotStore().merge(localMap);
    }

    @Override
    public String printMessage(String message) {
        LOG.info("{}:{}", workerAddress, message);
        return message;
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    @Override
    public int getHttpPort() {
        return httpPort;
    }

    /** @return class loader service used to load connector jars in this worker */
    public ClassLoaderService getClassLoaderService() {
        return classLoaderService;
    }

    @Override
    public ConnectorPackageService getConnectorPackageService() {
        // Jars are stored and distributed by the coordinator; a worker only receives them.
        return null;
    }

    @Override
    public void close() {
        running = false;
        if (jettyService != null) {
            try {
                jettyService.shutdownJettyServer();
            } catch (Exception e) {
                LOG.warn("Failed to stop the worker REST server: {}", e.getMessage());
            }
            jettyService = null;
        }
        QuorumWorkerMembership currentMembership = membership;
        if (currentMembership != null) {
            LOG.info(
                    "Stopping quorum worker {} at {}",
                    currentMembership.getWorkerId(),
                    workerAddress);
        }
        if (taskExecutionService != null) {
            taskExecutionService.shutdown();
        }
        if (slotService != null) {
            slotService.close();
        }
        if (classLoaderService != null) {
            classLoaderService.close();
        }
        if (taskRpcTransport != null) {
            taskRpcTransport.close();
        }
        if (currentMembership != null) {
            currentMembership.close();
        }
        if (discovery != null) {
            discovery.close();
        }
        if (rpcServer != null) {
            rpcServer.close();
        }
        if (engineContext != null) {
            engineContext.close();
        }
    }

    /**
     * Runs one quorum worker process until the JVM stops.
     *
     * @param args ignored; configuration comes from {@code seatunnel.config}
     */
    public static void main(String[] args) {
        try (QuorumWorkerNode ignored = start(ConfigProvider.locateAndGetSeaTunnelConfig())) {
            new CountDownLatch(1).await();
        } catch (IllegalArgumentException | IllegalStateException e) {
            System.err.println("Quorum worker cannot start: " + e.getMessage());
            System.exit(1);
        } catch (Exception e) {
            System.err.println("Quorum worker failed: " + e.getMessage());
            System.exit(1);
        }
    }
}
