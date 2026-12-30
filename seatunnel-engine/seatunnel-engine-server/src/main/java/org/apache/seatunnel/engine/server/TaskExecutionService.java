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

import org.apache.seatunnel.api.common.metrics.MetricTags;
import org.apache.seatunnel.api.event.Event;
import org.apache.seatunnel.api.tracing.MDCTracer;
import org.apache.seatunnel.common.utils.ExceptionUtils;
import org.apache.seatunnel.common.utils.StringFormatUtils;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.utils.PassiveCompletableFuture;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.classloader.ClassLoaderService;
import org.apache.seatunnel.engine.core.classloader.DefaultClassLoaderService;
import org.apache.seatunnel.engine.core.job.ConnectorJarIdentifier;
import org.apache.seatunnel.engine.server.checkpoint.operation.CheckpointErrorReportOperation;
import org.apache.seatunnel.engine.server.common.SeaTunnelEngineContext;
import org.apache.seatunnel.engine.server.common.statestore.counter.CounterStateStore;
import org.apache.seatunnel.engine.server.exception.TaskGroupContextNotFoundException;
import org.apache.seatunnel.engine.server.execution.ExecutionBackend;
import org.apache.seatunnel.engine.server.execution.ExecutionSnapshot;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.ProgressState;
import org.apache.seatunnel.engine.server.execution.SlotAdmission;
import org.apache.seatunnel.engine.server.execution.SlotAllocation;
import org.apache.seatunnel.engine.server.execution.Task;
import org.apache.seatunnel.engine.server.execution.TaskCallTimer;
import org.apache.seatunnel.engine.server.execution.TaskDeployState;
import org.apache.seatunnel.engine.server.execution.TaskExecutionContext;
import org.apache.seatunnel.engine.server.execution.TaskExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroup;
import org.apache.seatunnel.engine.server.execution.TaskGroupContext;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.execution.TaskRuntimeGateway;
import org.apache.seatunnel.engine.server.execution.TaskTracker;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.service.jar.ServerConnectorPackageClient;
import org.apache.seatunnel.engine.server.service.slot.SlotService;
import org.apache.seatunnel.engine.server.service.slot.WrongTargetSlotException;
import org.apache.seatunnel.engine.server.task.SeaTunnelTask;
import org.apache.seatunnel.engine.server.task.SourceSeaTunnelTask;
import org.apache.seatunnel.engine.server.task.TaskGroupImmutableInformation;
import org.apache.seatunnel.engine.server.task.operation.ReportMetricsOperation;
import org.apache.seatunnel.engine.server.task.operation.TracingOperation;
import org.apache.seatunnel.engine.server.telemetry.metrics.entity.ReportMetricsOperationStats;

import org.apache.commons.collections4.CollectionUtils;

import com.hazelcast.instance.impl.NodeState;
import com.hazelcast.internal.metrics.DynamicMetricsProvider;
import com.hazelcast.internal.metrics.MetricDescriptor;
import com.hazelcast.internal.metrics.MetricsCollectionContext;
import com.hazelcast.internal.metrics.MetricsRegistry;
import com.hazelcast.internal.serialization.Data;
import com.hazelcast.internal.serialization.InternalSerializationService;
import com.hazelcast.logging.ILogger;
import com.hazelcast.logging.Logger;
import com.hazelcast.spi.impl.NodeEngineImpl;
import com.hazelcast.spi.impl.operationservice.impl.InvocationFuture;
import lombok.NonNull;
import lombok.SneakyThrows;

import java.net.URL;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.LinkedBlockingDeque;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static com.hazelcast.jet.impl.util.ExceptionUtil.withTryCatch;
import static java.lang.Thread.currentThread;
import static java.util.Collections.emptyList;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static org.apache.seatunnel.api.common.metrics.MetricTags.JOB_ID;
import static org.apache.seatunnel.api.common.metrics.MetricTags.PIPELINE_ID;
import static org.apache.seatunnel.api.common.metrics.MetricTags.TASK_GROUP_ID;
import static org.apache.seatunnel.api.common.metrics.MetricTags.TASK_GROUP_LOCATION;
import static org.apache.seatunnel.api.common.metrics.MetricTags.TASK_ID;

/**
 * Owns the Worker's deployment registry and routes task commands to the selected backend. A JVM
 * that runs tasks also has one {@link TaskGroupRuntime}. A parent Worker that only coordinates
 * isolated processes has no local task scheduler.
 */
public class TaskExecutionService implements DynamicMetricsProvider {

    /** The name of the Hazelcast instance this service runs on. */
    private final String hzInstanceName;

    /** The NodeEngine implementation for this Hazelcast node. */
    private final NodeEngineImpl nodeEngine;

    private final WorkerExecution execution;
    private final WorkerTerminalReporter terminalReporter;
    private final TaskRuntimeGateway runner;
    private final ExecutorService terminalExecutor;
    private final TaskGroupRuntime runtime;

    /** Shared engine context exposing state-store abstractions. */
    private final SeaTunnelEngineContext engineContext;

    /** Service for managing class loaders for connector jars. */
    private final ClassLoaderService classLoaderService;

    /** Logger for this service. */
    private final ILogger logger;

    /** Flag indicating whether the service is running. */
    private volatile boolean isRunning = true;

    /** Executor service for running task workers. */
    private final ExecutorService executorService =
            newCachedThreadPool(new BlockingTaskThreadFactory());

    /**
     * The single active deployment for each logical task-group location.
     *
     * <p>This map is intentionally not a history of deployments: one {@link TaskGroupLocation} key
     * can have only one active {@link TaskGroupContext} value. Deployment serializes the
     * check-and-publish path, while terminal cleanup uses {@link ConcurrentMap#compute(Object,
     * java.util.function.BiFunction)} and removes the value only when its execution ID matches the
     * finishing tracker. Therefore a stale tracker cannot remove a newer active deployment.
     * Execution-scoped resource maps and each {@code TaskTracker} retain their concrete contexts
     * independently, so replacing the active mapping does not lose the old deployment's cleanup
     * identity.
     */
    private final ConcurrentMap<TaskGroupLocation, TaskGroupContext> executionContexts =
            new ConcurrentHashMap<>();

    /**
     * Cache of finished execution contexts, keyed by TaskGroupLocation. Contains context for tasks
     * that have completed but have not been cleaned up yet.
     */
    private final ConcurrentMap<TaskGroupLocation, TaskGroupContext> finishedExecutionContexts =
            new ConcurrentHashMap<>();

    // A takeover can race with metrics publication and the asynchronous terminal RPC. This
    // marker is independent of retained checkpoint callbacks and does not keep a task active.
    private final ConcurrentMap<TaskGroupLocation, Long> pendingTerminals =
            new ConcurrentHashMap<>();

    /**
     * Async operations grouped by the context that created them.
     *
     * <p>Do not change the key back to {@link TaskGroupLocation}. A location identifies a logical
     * task group and is reused by every restore generation, whereas a {@link TaskGroupContext}
     * identifies one concrete deployment. A stale deployment must only cancel its own operations.
     */
    private final ConcurrentMap<TaskGroupContext, Set<Future<?>>> asyncTasks =
            new ConcurrentHashMap<>();

    /**
     * Cancellation signal for each concrete task-group deployment.
     *
     * <p>The active {@link TaskGroupContext} is first resolved from {@code executionContexts}; that
     * same context is then used here so a cancel request is delivered to the active generation.
     */
    private final ConcurrentMap<TaskGroupContext, CompletableFuture<Void>> cancellationFutures =
            new ConcurrentHashMap<>();

    /**
     * Timer-flush tasks grouped by their owning deployment context.
     *
     * <p>Task locations are also reused after restore, so the outer context key is required to keep
     * timers from different generations isolated.
     */
    private final ConcurrentMap<TaskGroupContext, ConcurrentMap<TaskLocation, ScheduledFuture<?>>>
            timerFlushFutures = new ConcurrentHashMap<>();

    private final SeaTunnelConfig seaTunnelConfig;
    // Track worker-side metrics reporting cost without changing the report path semantics.
    private final AtomicLong reportMetricsOperationSuccessCount = new AtomicLong();
    private final AtomicLong reportMetricsOperationFailureCount = new AtomicLong();
    private final AtomicLong reportMetricsOperationInterruptedCount = new AtomicLong();
    private final AtomicLong reportMetricsOperationLastPayloadTaskCount = new AtomicLong();
    private final AtomicLong reportMetricsOperationLastInvocationLatencyMs = new AtomicLong();
    private final AtomicLong reportMetricsOperationMaxInvocationLatencyMs = new AtomicLong();

    /** Scheduled executor for periodic tasks like metrics backup. */
    private final ScheduledExecutorService scheduledExecutorService;

    /** Resolves connector packages on the Worker before a child receives its deployment. */
    private final ServerConnectorPackageClient serverConnectorPackageClient;

    /** Service for reporting events. */
    private final EventService eventService;

    /**
     * Creates a new TaskExecutionService.
     *
     * @param classLoaderService service for managing class loaders
     * @param nodeEngine the Hazelcast node engine
     * @param eventService service for reporting events
     */
    public TaskExecutionService(
            ClassLoaderService classLoaderService,
            NodeEngineImpl nodeEngine,
            SeaTunnelEngineContext engineContext,
            EventService eventService) {
        this(classLoaderService, nodeEngine, engineContext, eventService, null);
    }

    TaskExecutionService(
            ClassLoaderService classLoaderService,
            NodeEngineImpl nodeEngine,
            SeaTunnelEngineContext engineContext,
            EventService eventService,
            SeaTunnelConfig config) {
        WorkerExecution.Factory factory = new WorkerExecution.Factory(config);
        seaTunnelConfig = factory.config;
        this.runner = null;
        this.terminalExecutor = executorService;

        this.hzInstanceName = nodeEngine.getHazelcastInstance().getName();
        this.nodeEngine = nodeEngine;
        this.terminalReporter = new WorkerTerminalReporter(nodeEngine, () -> isRunning);
        this.engineContext = engineContext;
        this.classLoaderService = classLoaderService;
        this.logger = nodeEngine.getLoggingService().getLogger(TaskExecutionService.class);

        MetricsRegistry registry = nodeEngine.getMetricsRegistry();
        MetricDescriptor descriptor =
                registry.newMetricDescriptor()
                        .withTag(MetricTags.SERVICE, this.getClass().getSimpleName());
        registry.registerStaticMetrics(descriptor, this);

        serverConnectorPackageClient =
                new ServerConnectorPackageClient(nodeEngine, seaTunnelConfig);
        this.eventService = eventService;
        this.execution = factory.bind(this, engineContext, executorService);
        this.runtime =
                factory.runsTasksLocally()
                        ? new TaskGroupRuntime(
                                seaTunnelConfig,
                                classLoaderService,
                                nodeEngine.getSerializationService(),
                                hzInstanceName,
                                false)
                        : null;
        // Publish the periodic callback only after all local services have been constructed.
        scheduledExecutorService = scheduleMetrics(0);
    }

    /**
     * A child binds the local runtime directly. Re-entering Worker discovery here could start
     * another JVM for the very same deployment.
     */
    public TaskExecutionService(
            TaskRuntimeGateway runner,
            SeaTunnelConfig config,
            InternalSerializationService serializer) {
        this.runner = runner;
        // At most one frozen terminal per deployment. Report in completion order without
        // occupying a task, lease or IPC thread while waiting for the previous receipt.
        this.terminalExecutor =
                Executors.newSingleThreadExecutor(
                        task -> new Thread(task, "job-terminal-reporter"));

        this.execution = localExecution();
        this.seaTunnelConfig = config;
        this.hzInstanceName = "job-" + ProcessHandle.current().pid();
        this.nodeEngine = null;
        this.terminalReporter = null;
        this.engineContext = null;
        this.serverConnectorPackageClient = null;
        this.eventService = null;
        this.classLoaderService =
                new DefaultClassLoaderService(
                        config.getEngineConfig().isClassloaderCacheMode(), null);
        this.logger = Logger.getLogger(TaskExecutionService.class);
        this.runtime =
                new TaskGroupRuntime(config, classLoaderService, serializer, hzInstanceName, true);
        this.scheduledExecutorService = scheduleMetrics(1);
    }

    private ScheduledExecutorService scheduleMetrics(long delaySeconds) {
        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
        scheduler.scheduleAtFixedRate(
                this::updateMetricsContextInImap,
                delaySeconds,
                seaTunnelConfig.getEngineConfig().getJobMetricsBackupInterval(),
                TimeUnit.SECONDS);
        return scheduler;
    }

    private TaskExecutionContext createTaskExecutionContext(
            Task task, TaskGroupLocation group, long executionId) {
        return runner == null
                ? new TaskExecutionContext(task, nodeEngine, engineContext, this)
                : runner.createExecutionContext(task, this, group, executionId);
    }

    /**
     * Reserve before the master sends a data task its state. Keep the permit through the
     * asynchronous restore, including the wait for the enumerator. Task termination also cancels a
     * pending restore if it cannot complete normally.
     */
    public boolean tryStartProcessRestore(CompletableFuture<Void> restored) {
        if (runner == null) {
            return true;
        }
        if (!runner.tryAcquireRestorePermit()) {
            return false;
        }
        restored.whenComplete((ignored, error) -> runner.releaseRestorePermit());
        return true;
    }

    /** Restore the previous metrics snapshot through the owning worker. */
    public SeaTunnelMetricsContext loadProcessMetrics(TaskLocation location) {
        return runner.loadMetrics(location);
    }

    /** Keep error limits shared by all subtasks, including those on other workers. */
    public CounterStateStore<String> processErrorCounters() {
        return runner == null ? null : runner.counters();
    }

    public SlotAdmission getSlotAdmission() {
        return execution.admission;
    }

    final WorkerExecution localExecution() {
        return WorkerExecution.local(this, new ThreadBackend());
    }

    /** Forward worker-bound operations only. The child executes their existing handlers. */
    public boolean forwardToJobProcess(TaskLocation location, TracingOperation operation) {
        return execution.forward(location, operation);
    }

    /** Active groups are cancellable. Only recovery can wait for a matching terminal report. */
    public Object probeExecution(TaskGroupLocation location) {
        return probeExecution(location, null);
    }

    public Object probeExecution(TaskGroupLocation location, Long expectedId) {
        return execution.probe.apply(location, expectedId).probe(expectedId);
    }

    /** A deployment may be owned and cancelable before the child confirms acceptance. */
    public Object probeDeployment(TaskGroupLocation location, Long expectedId) {
        return execution.probe.apply(location, expectedId).deploymentProbe(expectedId);
    }

    final ExecutionSnapshot probeLocalExecution(TaskGroupLocation location, Long expectedId) {
        TaskGroupContext current = executionContexts.get(location);
        TaskGroupContext retained = finishedExecutionContexts.get(location);
        return new ExecutionSnapshot(
                current == null ? null : current.getExecutionId(),
                pendingTerminals.get(location),
                retained == null ? null : retained.getExecutionId());
    }

    /** Include live subprocess deployments in master-side reconciliation and cancellation. */
    public boolean isGroupActive(TaskGroupLocation location) {
        return execution.active.test(location);
    }

    final boolean isLocalGroupActive(TaskGroupLocation location) {
        return getActiveExecutionContext(location) != null;
    }

    /**
     * Gets the Hazelcast node engine backing this task execution service.
     *
     * @return the Hazelcast node engine
     */
    public NodeEngineImpl getNodeEngine() {
        return nodeEngine;
    }

    /** Start the cooperative scheduler only in a JVM that executes tasks. */
    public void start() {
        if (runtime != null) {
            new RunBusWorkSupplier(executorService, runtime.sharedQueue()).runNewBusWork(false);
        }
    }

    /**
     * Shuts down the task execution service. This method stops accepting new tasks and interrupts
     * all running tasks.
     */
    public void shutdown() {
        isRunning = false;
        try {
            execution.commands.close();
        } finally {
            if (runner != null) {
                terminalExecutor.shutdownNow();
            }
            executorService.shutdownNow();
            scheduledExecutorService.shutdown();
            if (runtime != null) {
                runtime.close();
            }
        }
    }

    /**
     * Gets the execution context for a task group. First checks active execution contexts, then
     * falls back to finished execution contexts.
     *
     * @param taskGroupLocation the location of the task group
     * @return the TaskGroupContext for the task group
     * @throws TaskGroupContextNotFoundException if the task group is not found
     */
    public TaskGroupContext getExecutionContext(TaskGroupLocation taskGroupLocation) {
        TaskGroupContext taskGroupContext = executionContexts.get(taskGroupLocation);

        if (taskGroupContext == null) {
            taskGroupContext = finishedExecutionContexts.get(taskGroupLocation);
        }
        if (taskGroupContext == null) {
            throw new TaskGroupContextNotFoundException(
                    String.format("task group %s not found.", taskGroupLocation));
        }
        return taskGroupContext;
    }

    /**
     * Gets the active execution context for a task group. Only checks active execution contexts,
     * does not check finished contexts.
     *
     * @param taskGroupLocation the location of the task group
     * @return the TaskGroupContext for the task group
     * @throws TaskGroupContextNotFoundException if the task group is not found or not active
     */
    public TaskGroupContext getActiveExecutionContext(TaskGroupLocation taskGroupLocation) {
        TaskGroupContext taskGroupContext = executionContexts.get(taskGroupLocation);

        if (taskGroupContext == null) {
            throw new TaskGroupContextNotFoundException(
                    String.format("task group %s not found.", taskGroupLocation));
        }
        return taskGroupContext;
    }

    public ClassLoaderService getClassLoaderService() {
        return classLoaderService;
    }

    /**
     * Deploys a task from serialized data.
     *
     * @param taskImmutableInformation serialized task information
     * @return the deployment state indicating success or failure
     */
    public TaskDeployState deployTask(@NonNull Data taskImmutableInformation) {
        TaskGroupImmutableInformation taskImmutableInfo =
                nodeEngine.getSerializationService().toObject(taskImmutableInformation);
        return deployTask(taskImmutableInfo);
    }

    /**
     * Close before probing for active work. A deployment that already read the slot must either
     * publish before the probe or fail its final admission check. Released slots may still own
     * retained checkpoint callbacks, so the caller must also deliver the original execution ID.
     */
    public void closeAllocation(String sequence, TaskGroupLocation location, long executionId) {
        if (!SlotProfile.issuedBy(sequence, nodeEngine.getLocalMember().getUuid())) {
            throw new WrongTargetSlotException("Wrong worker for allocation " + sequence);
        }
        SeaTunnelServer server = nodeEngine.getService(SeaTunnelServer.SERVICE_NAME);
        SlotService slots = server.getSlotService();
        synchronized (slots) {
            SlotAllocation allocation = slots.allocation(sequence);
            if (allocation != null && !allocation.close(location, executionId)) {
                throw new WrongTargetSlotException("Another execution owns allocation " + sequence);
            }
        }
    }

    /**
     * Close admission before cancelling the exact deployment. A child can finish or fail startup
     * during cancellation, so only its post-cancel snapshot can tell the Master to keep waiting.
     * The thread backend keeps its original pre-cancel reply.
     */
    public boolean cancelAllocated(TaskGroupLocation location, long executionId, String sequence) {
        closeAllocation(sequence, location, executionId);
        if (runtime == null) {
            cancelTaskGroup(location, executionId);
            return Boolean.TRUE.equals(probeExecution(location, executionId));
        }
        boolean active = Boolean.TRUE.equals(probeExecution(location, executionId));
        if (active) {
            cancelTaskGroup(location, executionId);
        }
        return active;
    }

    /** Preserve the allocation token on remote deployments. */
    public TaskDeployState deployAllocated(Data data, String sequence) {
        TaskGroupImmutableInformation info = nodeEngine.getSerializationService().toObject(data);
        return deployAllocated(info, sequence);
    }

    /** Check the allocation atomically with process startup on either deployment path. */
    public TaskDeployState deployAllocated(TaskGroupImmutableInformation info, String sequence) {
        try {
            SlotAllocation allocation = null;
            if (sequence != null) {
                SeaTunnelServer server = nodeEngine.getService(SeaTunnelServer.SERVICE_NAME);
                allocation = server.getSlotService().allocation(sequence);
                if (allocation == null
                        || !allocation.admit(info.getTaskGroupLocation(), info.getExecutionId())) {
                    throw new WrongTargetSlotException(
                            "Expired or closed slot allocation " + sequence);
                }
            }
            return execution.commands.deploy(info, allocation);
        } catch (Exception failure) {
            return TaskDeployState.failed(failure);
        }
    }

    /**
     * Gets a task by its location.
     *
     * @param taskLocation the location of the task
     * @param <T> the task type
     * @return the task
     */
    public <T extends Task> T getTask(@NonNull TaskLocation taskLocation) {
        TaskGroupContext executionContext =
                this.getActiveExecutionContext(taskLocation.getTaskGroupLocation());
        return executionContext.getTaskGroup().getTask(taskLocation.getTaskID());
    }

    /**
     * Deploys a task group from TaskGroupImmutableInformation. This method handles task
     * deserialization, class loader setup, and task group creation.
     *
     * @param taskImmutableInfo the task group information
     * @return the deployment state indicating success or failure
     */
    public TaskDeployState deployTask(@NonNull TaskGroupImmutableInformation taskImmutableInfo) {
        return deployAllocated(taskImmutableInfo, null);
    }

    private TaskDeployState deployTaskLocal(
            TaskGroupImmutableInformation info, SlotAllocation allocation) {
        try {
            TaskGroupContext context =
                    runtime.load(info, allocation, index -> localJars(info, index));
            Runnable launch;
            try {
                synchronized (this) {
                    // Only one command can reserve a location. No connector is started here.
                    launch =
                            alreadyDeployed(context)
                                    ? null
                                    : prepareLocalTask(context, new CompletableFuture<>());
                }
            } catch (Throwable failure) {
                runtime.recycleClassLoader(context);
                throw failure;
            }
            if (launch == null) {
                // A replay or failed initialization published no new tracker to own these jars.
                runtime.recycleClassLoader(context);
            } else {
                launch.run();
            }
            return TaskDeployState.success();
        } catch (Throwable failure) {
            logger.severe(
                    "Task group "
                            + info.getTaskGroupLocation()
                            + " deployment failed for execution "
                            + info.getExecutionId(),
                    failure);
            return TaskDeployState.failed(failure);
        }
    }

    /** The parent resolves uploaded connectors once. The child only receives local URLs. */
    private Collection<URL> localJars(TaskGroupImmutableInformation info, int index) {
        Set<ConnectorJarIdentifier> identifiers = info.getConnectorJarIdentifiers().get(index);
        if (runner == null && !CollectionUtils.isEmpty(identifiers)) {
            return serverConnectorPackageClient.getConnectorJarFromLocal(identifiers);
        }
        Set<URL> jars = info.getJars().get(index);
        return jars == null ? emptyList() : jars;
    }

    /**
     * A takeover may resend a deployment after its last task finished. Match the original
     * allocation and execution even when only an outstanding terminal report is visible.
     */
    private boolean alreadyDeployed(TaskGroupContext context) {
        TaskGroupLocation location = context.getTaskGroup().getTaskGroupLocation();
        long id = context.getExecutionId();
        TaskGroupContext active = executionContexts.get(location);
        TaskGroupContext prior = active == null ? finishedExecutionContexts.get(location) : active;
        Long pending = pendingTerminals.get(location);
        if (pending != null && pending != id) {
            throw new WrongTargetSlotException("Terminal report outstanding for " + location);
        }
        if (prior != null && (prior.getExecutionId() == id || active != null)) {
            if (prior.getExecutionId() != id || prior.getAllocation() != context.getAllocation()) {
                throw new WrongTargetSlotException("Another execution owns " + location);
            }
            publishIfAssigned(context.getAllocation(), location, id, () -> {});
            return true;
        }
        if (pending != null) {
            throw new WrongTargetSlotException("Execution already retired for " + location);
        }
        return false;
    }

    /**
     * Initializes and publishes one concrete task-group deployment on this worker.
     *
     * <p>The {@code executionId} identifies this deployment, while {@link TaskGroupLocation}
     * identifies the logical task group and may be reused by a later restore. The method creates a
     * {@link TaskGroupContext}, registers all resources under that context, publishes it as the
     * active context, and then submits the group's cooperative and blocking tasks.
     *
     * <p>{@code onContextPublished} marks the point at which ownership of the supplied classloaders
     * and jars has transferred to the published context. If initialization fails before that point,
     * {@code onFailureBeforeContextPublished} is invoked so the caller can release resources it
     * still owns.
     *
     * @param executionId unique ID generated for this deployment attempt
     * @param taskGroup task group to initialize and execute
     * @param classLoaders classloaders acquired for the tasks in this deployment
     * @param jars connector jars associated with each task
     * @param onContextPublished callback invoked after the context becomes active
     * @param onFailureBeforeContextPublished callback invoked when deployment fails before context
     *     publication
     * @return future completed with this task group's terminal execution state
     */
    PassiveCompletableFuture<TaskExecutionState> deployLocalTask(
            long executionId,
            @NonNull TaskGroup taskGroup,
            @NonNull ConcurrentHashMap<Long, ClassLoader> classLoaders,
            ConcurrentHashMap<Long, Collection<URL>> jars,
            Runnable onContextPublished,
            Consumer<Throwable> onFailureBeforeContextPublished) {
        TaskGroupContext context = new TaskGroupContext(executionId, taskGroup, classLoaders, jars);
        CompletableFuture<TaskExecutionState> result = new CompletableFuture<>();
        Runnable launch;
        try {
            launch = prepareLocalTask(context, result);
        } catch (WrongTargetSlotException expired) {
            onFailureBeforeContextPublished.accept(expired);
            throw expired;
        }
        if (launch != null) {
            onContextPublished.run();
            launch.run();
        } else {
            result.whenComplete(
                    (state, failure) -> onFailureBeforeContextPublished.accept(failure));
        }
        return new PassiveCompletableFuture<>(result);
    }

    /**
     * Publish the cancellation handle and execution-scoped buckets before exposing the active
     * context. The returned launch runs outside the Worker registry and Slot locks. Initialization
     * failures before publication use the existing asynchronous terminal reporting path.
     */
    private Runnable prepareLocalTask(
            TaskGroupContext context, CompletableFuture<TaskExecutionState> resultFuture) {
        TaskGroup taskGroup = context.getTaskGroup();
        TaskGroupLocation location = taskGroup.getTaskGroupLocation();
        long executionId = context.getExecutionId();
        observeCompletion(taskGroup, executionId, resultFuture);
        TaskGroupRuntime.PreparedTasks prepared;
        try {
            prepared =
                    runtime.prepare(
                            taskGroup,
                            task -> createTaskExecutionContext(task, location, executionId));
        } catch (WrongTargetSlotException expired) {
            // The expired attempt never started. Do not publish a terminal for it.
            throw expired;
        } catch (Throwable failure) {
            if (runner != null) {
                runner.finishExecution(location, executionId, false);
            }
            resultFuture.completeExceptionally(failure);
            return null;
        }
        CompletableFuture<Void> cancellation = new CompletableFuture<>();
        TaskGroupExecutionTracker tracker =
                new TaskGroupExecutionTracker(cancellation, context, resultFuture);
        publishIfAssigned(
                context.getAllocation(),
                location,
                executionId,
                () -> {
                    cancellationFutures.put(context, cancellation);
                    asyncTasks.put(context, ConcurrentHashMap.newKeySet());
                    timerFlushFutures.put(context, new ConcurrentHashMap<>());
                    executionContexts.put(location, context);
                });
        return () -> {
            try {
                // A replacement was authorized only after the predecessor's callbacks drained.
                // A lost CLEAN must not strand its loader in a surviving sibling's JVM.
                if (runner != null) {
                    TaskGroupContext previous = finishedExecutionContexts.remove(location);
                    if (previous != null) {
                        runtime.recycleClassLoader(previous);
                    }
                }
                runtime.submit(tracker, prepared, executorService);
            } catch (Throwable failure) {
                resultFuture.completeExceptionally(failure);
            }
        };
    }

    private void observeCompletion(
            TaskGroup taskGroup,
            long executionId,
            CompletableFuture<TaskExecutionState> resultFuture) {
        resultFuture.whenCompleteAsync(
                withTryCatch(
                        logger,
                        (r, s) -> {
                            if (s != null) {
                                logger.severe(
                                        String.format(
                                                "Task %s complete with error %s",
                                                taskGroup.getTaskGroupLocation(),
                                                ExceptionUtils.getMessage(s)));
                            }
                            if (r == null) {
                                r =
                                        new TaskExecutionState(
                                                taskGroup.getTaskGroupLocation(),
                                                ExecutionState.FAILED,
                                                s);
                            }
                            logger.info(
                                    String.format(
                                            "Task %s complete with state %s",
                                            r.getTaskGroupLocation(), r.getExecutionState()));
                            if (runner == null) {
                                TaskGroupLocation location = taskGroup.getTaskGroupLocation();
                                notifyTaskStatusToMaster(location, r);
                                pendingTerminals.remove(location, executionId);
                            } else {
                                reportChildTerminal(taskGroup, r.withExecutionId(executionId));
                            }
                        }),
                MDCTracer.tracing(terminalExecutor));
    }

    /** Order the final publication against release and reset on the worker's slot monitor. */
    private void publishIfAssigned(
            SlotAllocation allocation, TaskGroupLocation location, long id, Runnable publish) {
        if (allocation == null) {
            // Direct deployments and child runtimes have no local slot service.
            publish.run();
            return;
        }
        SeaTunnelServer server = nodeEngine.getService(SeaTunnelServer.SERVICE_NAME);
        SlotService slots = server.getSlotService();
        synchronized (slots) {
            if (slots.allocation(allocation.sequence()) != allocation
                    || !allocation.admit(location, id)) {
                throw new WrongTargetSlotException(
                        "Expired or closed slot allocation " + allocation.sequence());
            }
            publish.run();
        }
    }

    /**
     * Notifies the master node of the task execution state. This method retries indefinitely until
     * successful or the service is shutdown.
     *
     * @param taskGroupLocation the location of the task group
     * @param taskExecutionState the execution state to report
     */
    public void notifyTaskStatusToMaster(
            TaskGroupLocation taskGroupLocation, TaskExecutionState taskExecutionState) {
        if (runner != null) {
            try {
                runner.reportTaskStatus(taskExecutionState);
            } catch (RuntimeException failure) {
                // A missing terminal event would leave a live reservation on the worker.
                runner.closeChannel();
                throw failure;
            }
            return;
        }
        terminalReporter.report(taskGroupLocation, taskExecutionState);
    }

    /**
     * JobMaster call this method to cancel a task, and then {@link TaskExecutionService} cancel
     * this task and send the {@link TaskExecutionState} to JobMaster.
     *
     * @param taskGroupLocation TaskGroup.getTaskGroupLocation()
     */
    public void cancelTaskGroup(TaskGroupLocation taskGroupLocation) {
        cancelTaskGroup(taskGroupLocation, null);
    }

    /** Match and cancel the same context, even if a restore concurrently reuses the location. */
    public void cancelTaskGroup(TaskGroupLocation taskGroupLocation, Long expectedExecutionId) {
        execution.commands.cancel(taskGroupLocation, expectedExecutionId);
    }

    private void cancelLocal(TaskGroupLocation taskGroupLocation, Long expectedExecutionId) {
        TaskGroupContext context = executionContexts.get(taskGroupLocation);
        if (expectedExecutionId != null
                && (context == null
                        || context.getExecutionId() != expectedExecutionId.longValue())) {
            return;
        }
        logger.info(String.format("Task (%s) need cancel.", taskGroupLocation));
        CompletableFuture<Void> cancellationFuture =
                context == null ? null : cancellationFutures.get(context);
        if (cancellationFuture != null) {
            try {
                cancellationFuture.cancel(false);
            } catch (CancellationException ignore) {
                // ignore
            }
        } else {
            logger.warning(
                    String.format("need cancel taskId : %s is not exist", taskGroupLocation));
        }
    }

    /**
     * Executes and tracks an asynchronous function for the currently active deployment of a task
     * group.
     *
     * <p>{@link TaskGroupLocation} identifies a logical task group and may be reused after a
     * restore. This method therefore resolves the location to its active {@link TaskGroupContext}
     * exactly once and records the future in that deployment's bucket. Cancellation or terminal
     * cleanup can then cancel only the functions owned by that deployment; a late cleanup from an
     * older deployment cannot affect functions registered by a newer deployment at the same
     * location.
     *
     * <p>The completion callback removes the future from the captured bucket instead of resolving
     * the location again. By the time the callback runs, the location may already refer to a newer
     * deployment. The deployment-level bucket itself is retained until task-group cleanup removes
     * it.
     *
     * @param taskGroupLocation the task group location
     * @param task the function to execute on the shared task executor
     * @throws TaskGroupContextNotFoundException if the task group has no active deployment
     */
    public void asyncExecuteFunction(TaskGroupLocation taskGroupLocation, Runnable task) {
        asyncExecuteFunction(getActiveExecutionContext(taskGroupLocation), task);
    }

    /**
     * Admit reader snapshots before they allocate state. Nested callbacks must never queue here.
     */
    public void asyncExecuteBarrier(TaskGroupContext context, Task task, Runnable trigger) {
        if (runner == null || !(task instanceof SourceSeaTunnelTask)) {
            asyncExecuteFunction(context, trigger);
            return;
        }
        asyncExecuteFunction(context, () -> runner.runReaderSnapshot(trigger));
    }

    /** A cancellation detaches its async tasks before interrupting any running snapshot. */
    public boolean isActiveExecution(TaskGroupContext context) {
        return executionContexts.get(context.getTaskGroup().getTaskGroupLocation()) == context
                && asyncTasks.containsKey(context);
    }

    /** The error RPC identifies only a location. Drop callbacks from detached executions. */
    public void reportCheckpointErrorIfActive(
            TaskGroupContext context, TaskLocation location, Throwable failure) {
        if (isActiveExecution(context)) {
            Task task = context.getTaskGroup().getTask(location.getTaskID());
            task.getExecutionContext()
                    .sendToMaster(new CheckpointErrorReportOperation(location, failure));
        }
    }

    /** Register before submitting so cancellation can always reach the thread doing the work. */
    public void asyncExecuteFunction(TaskGroupContext context, Runnable task) {
        Set<Future<?>> pending = asyncTasks.get(context);
        if (pending == null) {
            throw new TaskGroupContextNotFoundException(
                    "No active async tasks for "
                            + context.getTaskGroup().getTaskGroupLocation()
                            + " execution "
                            + context.getExecutionId());
        }
        // CompletableFuture.cancel does not interrupt an already running reader. FutureTask
        // interrupts the actual callable, while its finally block still owns the memory permit.
        FutureTask<Void> work =
                new FutureTask<Void>(task, null) {
                    @Override
                    protected void done() {
                        pending.remove(this);
                    }
                };
        pending.add(work);
        if (asyncTasks.get(context) != pending) {
            work.cancel(false);
            return;
        }
        try {
            MDCTracer.tracing(executorService).execute(work);
        } catch (RuntimeException rejected) {
            work.cancel(false);
            throw rejected;
        }
    }

    /**
     * Notifies the service to clean up the execution context for a finished task group. This is
     * called when the task group context is no longer needed.
     *
     * @param taskGroupLocation the task group location to clean up
     */
    public java.util.concurrent.CompletionStage<Void> notifyCleanTaskGroupContext(
            TaskGroupLocation taskGroupLocation, long executionId) {
        return execution.commands.cleanAsync(taskGroupLocation, executionId);
    }

    @Override
    public void provideDynamicMetrics(
            MetricDescriptor descriptor, MetricsCollectionContext context) {
        try {
            MetricDescriptor copy1 =
                    descriptor.copy().withTag(MetricTags.SERVICE, this.getClass().getSimpleName());
            execution.metrics.provideDynamicMetrics(copy1, context);
        } catch (Throwable t) {
            logger.warning("Dynamic metric collection failed", t);
            throw t;
        }
    }

    final void provideLocalMetrics(MetricDescriptor copy1, MetricsCollectionContext context) {
        Map<TaskGroupLocation, TaskGroupContext> contextMap = new HashMap<>();
        contextMap.putAll(finishedExecutionContexts);
        contextMap.putAll(executionContexts);
        contextMap.forEach(
                (taskGroupLocation, taskGroupContext) -> {
                    MetricDescriptor copy2 =
                            copy1.copy()
                                    .withTag(TASK_GROUP_LOCATION, taskGroupLocation.toString())
                                    .withTag(JOB_ID, String.valueOf(taskGroupLocation.getJobId()))
                                    .withTag(
                                            PIPELINE_ID,
                                            String.valueOf(taskGroupLocation.getPipelineId()))
                                    .withTag(
                                            TASK_GROUP_ID,
                                            String.valueOf(taskGroupLocation.getTaskGroupId()));
                    taskGroupContext
                            .getTaskGroup()
                            .getTasks()
                            .forEach(
                                    task -> {
                                        Long taskID = task.getTaskID();
                                        MetricDescriptor copy3 =
                                                copy2.copy()
                                                        .withTag(TASK_ID, String.valueOf(taskID));
                                        task.provideDynamicMetrics(copy3, context);
                                    });
                });
    }

    private final class ThreadBackend implements ExecutionBackend {
        @Override
        public TaskDeployState deploy(
                TaskGroupImmutableInformation info, SlotAllocation allocation) {
            return deployTaskLocal(info, allocation);
        }

        @Override
        public void cancel(TaskGroupLocation location, Long expectedId) {
            cancelLocal(location, expectedId);
        }

        @Override
        public java.util.concurrent.CompletionStage<Void> cleanAsync(
                TaskGroupLocation taskGroupLocation, long executionId) {
            // Completion publishes the finished context before removing the active one.
            // Never acknowledge a cleanup that would miss that transition.
            TaskGroupContext active = executionContexts.get(taskGroupLocation);
            if (active != null && active.getExecutionId() == executionId) {
                throw new IllegalStateException("Cleanup before execution stopped: " + executionId);
            }
            TaskGroupContext retained = finishedExecutionContexts.get(taskGroupLocation);
            if (retained != null
                    && retained.getExecutionId() == executionId
                    && finishedExecutionContexts.remove(taskGroupLocation, retained)
                    && runner != null) {
                runtime.recycleClassLoader(retained);
            }
            return java.util.concurrent.CompletableFuture.completedFuture(null);
        }

        @Override
        public void close() {}
    }

    /**
     * Hand off this exact execution after local teardown. Only the Worker receipt is synchronous. A
     * proven size rejection permits one terminal retry with an explicit missing-snapshot marker.
     */
    private void reportChildTerminal(TaskGroup group, TaskExecutionState state) {
        try {
            Map<TaskLocation, String> names = new HashMap<>();
            Map<TaskLocation, SeaTunnelMetricsContext> snapshot = new HashMap<>();
            collectGroupMetrics(group, names, snapshot);
            runner.reportMetricsSnapshot(
                    snapshot,
                    names,
                    Map.of(state.getTaskGroupLocation(), state.getExecutionId()),
                    state);
        } catch (TaskRuntimeGateway.TerminalMetricsTooLarge failure) {
            logger.warning(
                    "Final metrics exceed IPC limit for "
                            + state.getTaskGroupLocation()
                            + " execution "
                            + state.getExecutionId(),
                    failure);
            notifyTaskStatusToMaster(state.getTaskGroupLocation(), state);
        } catch (RuntimeException failure) {
            // An unknown outcome must not be replaced by a status-only receipt.
            runner.closeChannel();
            throw failure;
        }
    }

    private void updateMetricsContextInImap() {
        if (runner != null) {
            // The Worker filters late ticks by execution. No task should wait for this IPC call.
            try {
                Map<TaskGroupLocation, Long> executions = new HashMap<>();
                Map<TaskLocation, String> names = new HashMap<>();
                Map<TaskLocation, SeaTunnelMetricsContext> snapshot = new HashMap<>();
                executionContexts.forEach(
                        (location, context) -> {
                            executions.put(location, context.getExecutionId());
                            collectGroupMetrics(context.getTaskGroup(), names, snapshot);
                        });
                if (!snapshot.isEmpty()) {
                    runner.reportMetricsSnapshot(snapshot, names, executions, null);
                }
            } catch (RuntimeException error) {
                logger.warning(
                        "Could not report child task metrics, will retry on next interval", error);
            }
            return;
        }
        if (!nodeEngine.getNode().getState().equals(NodeState.ACTIVE)) {
            logger.warning(
                    String.format(
                            "The Node is not ready yet, Node state %s,looking forward to the next "
                                    + "scheduling",
                            nodeEngine.getNode().getState()));
            return;
        }

        long invocationStartNanos = System.nanoTime();
        HashMap<TaskLocation, SeaTunnelMetricsContext> localMetricsMap =
                collectLocalMetricsMap(null);
        int payloadTaskCount = localMetricsMap.size();
        InvocationFuture<Object> invoke =
                nodeEngine
                        .getOperationService()
                        .createInvocationBuilder(
                                SeaTunnelServer.SERVICE_NAME,
                                new ReportMetricsOperation(localMetricsMap),
                                nodeEngine.getMasterAddress())
                        .invoke();

        try {
            invoke.get();
            recordReportMetricsOperationSuccess(
                    payloadTaskCount, elapsedMillisSince(invocationStartNanos));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            long elapsedMillis = elapsedMillisSince(invocationStartNanos);
            recordReportMetricsOperationInterruption(payloadTaskCount, elapsedMillis);
            logger.severe(
                    String.format(
                            "update metrics context stopped due to thread interruption, "
                                    + "payloadTaskCount=%d, invocationLatencyMs=%d.",
                            payloadTaskCount, elapsedMillis),
                    e);
        } catch (Exception e) {
            long elapsedMillis = elapsedMillisSince(invocationStartNanos);
            recordReportMetricsOperationFailure(payloadTaskCount, elapsedMillis);
            logger.severe(
                    String.format(
                            "failed to update metrics, payloadTaskCount=%d, "
                                    + "invocationLatencyMs=%d.",
                            payloadTaskCount, elapsedMillis),
                    e);
        }
        this.printTaskExecutionRuntimeInfo();
    }

    private void recordReportMetricsOperationSuccess(int payloadTaskCount, long elapsedMillis) {
        updateReportMetricsOperationObservability(payloadTaskCount, elapsedMillis);
        reportMetricsOperationSuccessCount.incrementAndGet();
    }

    private void recordReportMetricsOperationFailure(int payloadTaskCount, long elapsedMillis) {
        updateReportMetricsOperationObservability(payloadTaskCount, elapsedMillis);
        reportMetricsOperationFailureCount.incrementAndGet();
    }

    private void recordReportMetricsOperationInterruption(
            int payloadTaskCount, long elapsedMillis) {
        updateReportMetricsOperationObservability(payloadTaskCount, elapsedMillis);
        reportMetricsOperationInterruptedCount.incrementAndGet();
    }

    private void updateReportMetricsOperationObservability(
            int payloadTaskCount, long elapsedMillis) {
        reportMetricsOperationLastPayloadTaskCount.set(payloadTaskCount);
        reportMetricsOperationLastInvocationLatencyMs.set(elapsedMillis);
        reportMetricsOperationMaxInvocationLatencyMs.accumulateAndGet(elapsedMillis, Math::max);
    }

    private long elapsedMillisSince(long startNanos) {
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
    }

    /** Returns the latest worker-side ReportMetricsOperation observability snapshot. */
    public ReportMetricsOperationStats getReportMetricsOperationStats() {
        return new ReportMetricsOperationStats(
                reportMetricsOperationSuccessCount.get(),
                reportMetricsOperationFailureCount.get(),
                reportMetricsOperationInterruptedCount.get(),
                reportMetricsOperationLastPayloadTaskCount.get(),
                reportMetricsOperationLastInvocationLatencyMs.get(),
                reportMetricsOperationMaxInvocationLatencyMs.get());
    }

    private HashMap<TaskLocation, SeaTunnelMetricsContext> collectLocalMetricsMap(
            Map<TaskLocation, String> names) {
        Map<TaskGroupLocation, TaskGroupContext> contextMap = new HashMap<>();
        contextMap.putAll(finishedExecutionContexts);
        contextMap.putAll(executionContexts);
        HashMap<TaskLocation, SeaTunnelMetricsContext> localMap = new HashMap<>();
        contextMap.forEach(
                (location, context) ->
                        collectGroupMetrics(context.getTaskGroup(), names, localMap));
        return localMap;
    }

    private static void collectGroupMetrics(
            TaskGroup group,
            Map<TaskLocation, String> names,
            Map<TaskLocation, SeaTunnelMetricsContext> snapshot) {
        for (Task task : group.getTasks()) {
            if (task instanceof SeaTunnelTask) {
                SeaTunnelTask seaTunnelTask = (SeaTunnelTask) task;
                SeaTunnelMetricsContext metrics = seaTunnelTask.getMetricsContext();
                if (metrics != null) {
                    TaskLocation location = seaTunnelTask.getTaskLocation();
                    if (names != null) {
                        names.put(location, task.getClass().getSimpleName());
                    }
                    snapshot.put(location, metrics);
                }
            }
        }
    }

    /**
     * Prints task execution runtime information to the log. This includes thread pool status like
     * active count, queue size, and task counts. Only logs when fine level logging is enabled.
     */
    public void printTaskExecutionRuntimeInfo() {
        if (logger.isFineEnabled()) {
            ThreadPoolExecutor threadPoolExecutor = (ThreadPoolExecutor) executorService;
            int activeCount = threadPoolExecutor.getActiveCount();
            int taskQueueSize = runtime == null ? 0 : runtime.sharedQueue().size();
            long completedTaskCount = threadPoolExecutor.getCompletedTaskCount();
            long taskCount = threadPoolExecutor.getTaskCount();
            logger.fine(
                    StringFormatUtils.formatTable(
                            "TaskExecutionServer Thread Pool Status",
                            "activeCount",
                            activeCount,
                            "threadShareTaskQueueSize",
                            taskQueueSize,
                            "completedTaskCount",
                            completedTaskCount,
                            "taskCount",
                            taskCount));
        }
    }

    /**
     * Register or replace a periodic timer-flush task for one source subtask.
     *
     * <p>If a timer already exists for the same {@link TaskLocation}, cancel it first. The task is
     * scheduled with fixed delay on {@code timerFlushWorker} and owned by the active task-group
     * context.
     *
     * @param taskLocation source subtask location (map key)
     * @param callback flush callback to run on each tick
     * @param intervalMs flush interval in milliseconds, must be > 0
     * @return scheduled future for later cancellation
     * @throws IllegalArgumentException if intervalMs <= 0
     */
    public ScheduledFuture<?> registerTimerFlushTask(
            TaskLocation taskLocation, Runnable callback, long intervalMs) {
        if (intervalMs <= 0) {
            throw new IllegalArgumentException("intervalMs must be positive, got: " + intervalMs);
        }
        TaskGroupLocation groupLocation = taskLocation.getTaskGroupLocation();
        // Bind the timer to the currently active deployment rather than to the reusable location.
        TaskGroupContext context = getActiveExecutionContext(groupLocation);
        ConcurrentMap<TaskLocation, ScheduledFuture<?>> groupFutures =
                timerFlushFutures.get(context);
        if (groupFutures == null) {
            // Deployment publishes this bucket before publishing the active context. Never
            // recreate a bucket after cleanup, otherwise the new timer could no longer be found
            // and cancelled by the owning tracker.
            throw new TaskGroupContextNotFoundException(
                    String.format(
                            "Timer-flush resources for task group %s execution %s not found.",
                            groupLocation, context.getExecutionId()));
        }

        ScheduledFuture<?> existing = groupFutures.remove(taskLocation);
        if (existing != null && !existing.isDone()) {
            existing.cancel(false);
        }

        ScheduledFuture<?> future = runtime.scheduleFlush(taskLocation, callback, intervalMs);
        groupFutures.put(taskLocation, future);
        logger.info(
                String.format(
                        "Registered timer-flush task for %s, intervalMs=%d",
                        taskLocation, intervalMs));
        return future;
    }

    /**
     * Cancel and remove the timer-flush task for one source subtask.
     *
     * <p>{@code executionContexts} contains at most one active context for a task-group location,
     * so this lookup addresses the timer owned by the deployment that is active when this method is
     * called. The returned context, rather than the reusable location, is then used as the outer
     * key of {@code timerFlushFutures}.
     *
     * <p>No-op if the task group or task entry does not exist. The deployment-level bucket remains
     * registered even when empty and is removed only by the owning {@code TaskTracker}. Keeping one
     * owner for the bucket lifecycle prevents a concurrent registration from being detached by an
     * unrelated subtask closing the last previously registered timer.
     *
     * @param taskLocation source subtask location
     */
    public void closeTimerFlushTask(TaskLocation taskLocation) {
        TaskGroupLocation groupLocation = taskLocation.getTaskGroupLocation();
        // A location maps to one active deployment. Old deployments remain addressable through
        // their own contexts, but are deliberately not returned by this active-context index.
        TaskGroupContext context = executionContexts.get(groupLocation);
        if (context == null) {
            // The task group has already left the active index. Do not fall back to
            // finishedExecutionContexts: TaskLocation does not contain an executionId, so such a
            // fallback could select a different deployment that reused the same location. The
            // finishing TaskTracker owns the exact context and cancels any remaining timers during
            // deployment cleanup.
            return;
        }
        ConcurrentMap<TaskLocation, ScheduledFuture<?>> groupFutures =
                timerFlushFutures.get(context);
        if (groupFutures == null) {
            return;
        }
        ScheduledFuture<?> future = groupFutures.remove(taskLocation);
        if (future != null && !future.isDone()) {
            future.cancel(false);
        }
        logger.info(String.format("Closed timer-flush task for %s", taskLocation));
    }

    /** Cancels only timer-flush tasks created by the supplied deployment context. */
    private void cancelTimerFlushFutures(TaskGroupContext context) {
        ConcurrentMap<TaskLocation, ScheduledFuture<?>> groupFutures =
                timerFlushFutures.remove(context);
        if (groupFutures == null) {
            return;
        }
        groupFutures
                .values()
                .forEach(
                        f -> {
                            if (!f.isDone()) {
                                f.cancel(false);
                            }
                        });
        groupFutures.clear();
        logger.info(
                String.format(
                        "Cancelled all timer-flush tasks for task group %s",
                        context.getTaskGroup().getTaskGroupLocation()));
    }

    /** Detach this execution only. The default backend retains non-interrupting cancellation. */
    private void cancelAsyncFunctionFutures(TaskGroupContext context) {
        Set<Future<?>> pending = asyncTasks.remove(context);
        if (pending != null) {
            pending.forEach(task -> task.cancel(runner != null));
        }
    }

    public void reportEvent(Event e) {
        if (runner != null) {
            runner.reportEvent(e);
            return;
        }
        eventService.reportEvent(e);
    }

    /**
     * Gets the SeaTunnel configuration.
     *
     * @return the SeaTunnel configuration
     */
    public SeaTunnelConfig getSeaTunnelConfig() {
        return seaTunnelConfig;
    }

    /**
     * ThreadFactory for creating named threads used for SeaTunnel task execution. The shared
     * executor service created with this factory may run blocking workers, cooperative workers, and
     * asynchronous tasks. Threads are named with the pattern {@code
     * hz.{instance}.seaTunnel.task.thread-{n}}.
     */
    private final class BlockingTaskThreadFactory implements ThreadFactory {
        private final AtomicInteger seq = new AtomicInteger();

        @Override
        public Thread newThread(@NonNull Runnable r) {
            return new Thread(
                    r,
                    String.format(
                            "hz.%s.seaTunnel.task.thread-%d",
                            hzInstanceName, seq.getAndIncrement()));
        }
    }

    /**
     * Cooperative task worker that polls tasks from the queue and executes them cooperatively. Uses
     * a TaskCallTimer to detect stuck tasks. When a task times out, a new BusWork will be created
     * to take over the execution.
     *
     * <p>In cooperative mode, multiple tasks share a single worker thread. Each task yields control
     * by returning {@link ProgressState#isDone()} == false, allowing other tasks to run. This is
     * efficient for CPU-bound tasks that don't block.
     */
    public final class CooperativeTaskWorker implements Runnable {

        AtomicBoolean keep = new AtomicBoolean(true);
        public AtomicReference<TaskTracker> exclusiveTaskTracker = new AtomicReference<>();
        final TaskCallTimer timer;
        private Thread myThread;
        public LinkedBlockingDeque<TaskTracker> taskQueue;
        private Future<?> thisTaskFuture;
        private BlockingQueue<Future<?>> futureBlockingQueue;

        public CooperativeTaskWorker(
                LinkedBlockingDeque<TaskTracker> taskQueue,
                RunBusWorkSupplier runBusWorkSupplier,
                BlockingQueue<Future<?>> futureBlockingQueue) {
            logger.info(String.format("Created new BusWork : %s", this.hashCode()));
            this.taskQueue = taskQueue;
            this.timer = new TaskCallTimer(50, keep, runBusWorkSupplier, this);
            this.futureBlockingQueue = futureBlockingQueue;
        }

        /**
         * Main execution loop for the cooperative task worker. Continuously polls tasks from the
         * queue and executes them.
         *
         * <p>The execution flow:
         *
         * <ol>
         *   <li>Wait for a task from the queue or exclusive tracker
         *   <li>Check if execution completed exceptionally, handle accordingly
         *   <li>Start the task call timer for timeout detection
         *   <li>Execute the task via {@link Task#call()}
         *   <li>Stop the timer and check the result
         *   <li>If task is done, mark it complete; otherwise, re-queue for next iteration
         * </ol>
         */
        @SneakyThrows
        @Override
        public void run() {
            thisTaskFuture = futureBlockingQueue.take();
            futureBlockingQueue = null;
            myThread = currentThread();
            while (keep.get() && isRunning) {
                TaskTracker taskTracker =
                        null != exclusiveTaskTracker.get()
                                ? exclusiveTaskTracker.get()
                                : taskQueue.takeFirst();
                TaskGroupExecutionTracker taskGroupExecutionTracker =
                        taskTracker.taskGroupExecutionTracker;
                if (runner != null) {
                    boolean done = runChildCall(taskTracker);
                    if (done) {
                        taskGroupExecutionTracker.taskDone(taskTracker.task);
                        if (exclusiveTaskTracker.get() != null) {
                            break;
                        }
                    } else if (exclusiveTaskTracker.get() == null) {
                        taskQueue.offer(taskTracker);
                    }
                    // Cleanup itself may also have set the interrupt flag.
                    Thread.interrupted();
                    continue;
                }
                if (taskGroupExecutionTracker.executionCompletedExceptionally()) {
                    taskGroupExecutionTracker.taskDone(taskTracker.task);
                    if (null != exclusiveTaskTracker.get()) {
                        // If it's exclusive need to end the work
                        break;
                    } else {
                        // No action required and don't put back
                        continue;
                    }
                }
                taskGroupExecutionTracker.currRunningTaskFuture.put(
                        taskTracker.task.getTaskID(), thisTaskFuture);
                // start timer, if it's exclusive, don't need to start
                if (null == exclusiveTaskTracker.get()) {
                    timer.timerStart(taskTracker);
                }
                ProgressState call = null;
                try {
                    // run task
                    myThread.setContextClassLoader(
                            executionContexts
                                    .get(taskGroupExecutionTracker.taskGroup.getTaskGroupLocation())
                                    .getClassLoaders()
                                    .get(taskTracker.task.getTaskID()));
                    call = taskTracker.task.call();
                    synchronized (timer) {
                        timer.timerStop();
                    }
                } catch (InterruptedException e) {
                    taskGroupExecutionTracker.currRunningTaskFuture.remove(
                            taskTracker.task.getTaskID());
                    if (taskGroupExecutionTracker.executionException.get() == null
                            && !taskGroupExecutionTracker.isCancel.get()) {
                        taskGroupExecutionTracker.exception(e);
                    }
                    taskGroupExecutionTracker.taskDone(taskTracker.task);
                    logger.warning("Exception in " + taskTracker.task, e);
                    if (null != exclusiveTaskTracker.get()) {
                        break;
                    }
                } catch (Throwable e) {
                    // task Failure and complete
                    taskGroupExecutionTracker.currRunningTaskFuture.remove(
                            taskTracker.task.getTaskID());
                    taskGroupExecutionTracker.exception(e);
                    taskGroupExecutionTracker.taskDone(taskTracker.task);
                    // If it's exclusive need to end the work
                    logger.warning("Exception in " + taskTracker.task, e);
                    if (null != exclusiveTaskTracker.get()) {
                        break;
                    }
                } finally {
                    // stop timer
                    timer.timerStop();
                    taskGroupExecutionTracker.currRunningTaskFuture.remove(
                            taskTracker.task.getTaskID());
                    if (null == exclusiveTaskTracker.get() && keep.get() && isRunning) {
                        Thread.interrupted();
                    }
                }
                // task call finished
                if (null != call) {
                    if (call.isDone()) {
                        // If it's exclusive, you need to end the work
                        taskGroupExecutionTracker.taskDone(taskTracker.task);
                        if (null != exclusiveTaskTracker.get()) {
                            break;
                        }
                    } else {
                        // Task is not completed. Put task to the end of the queue
                        // If the current work has an exclusive tracker, it will not be put back
                        if (null == exclusiveTaskTracker.get()) {
                            taskQueue.offer(taskTracker);
                        }
                    }
                }
            }
        }

        /**
         * The worker Future spans many deployments. Bind cancellation only to this invocation,
         * including when the timer promotes the worker to exclusive execution.
         */
        private boolean runChildCall(TaskTracker tracker) {
            TaskGroupExecutionTracker group = tracker.taskGroupExecutionTracker;
            // Keep the timer active through fallback close. A slow writer must not pin the
            // shared worker and prevent another group from making progress.
            ClassLoader previous = myThread.getContextClassLoader();
            try {
                if (exclusiveTaskTracker.get() == null) {
                    synchronized (timer) {
                        timer.timerStart(tracker);
                    }
                }
                boolean done = false;
                try {
                    myThread.setContextClassLoader(
                            group.context.getClassLoader(tracker.task.getTaskID()));
                    done = invokeChildTask(tracker);
                } catch (Throwable failure) {
                    if (!(failure instanceof InterruptedException && group.isCancel.get())) {
                        group.exception(failure);
                        // Interrupt siblings before a potentially slow fallback close.
                        if (!group.isCancel.get()) {
                            group.cancelAllTask();
                        }
                        logger.warning("Exception in " + tracker.task, failure);
                    }
                }
                if (!done && group.isStopping()) {
                    runtime.closeUnfinishedTask(tracker.task);
                    Thread.interrupted();
                    return true;
                }
                return done;
            } finally {
                myThread.setContextClassLoader(previous);
                synchronized (timer) {
                    timer.timerStop();
                }
            }
        }

        private boolean invokeChildTask(TaskTracker tracker) throws Exception {
            TaskGroupExecutionTracker group = tracker.taskGroupExecutionTracker;
            Long id = tracker.task.getTaskID();
            synchronized (group.childCalls) {
                if (group.isStopping()) {
                    return false;
                }
                group.childCalls.put(id, myThread);
            }
            try {
                return tracker.task.call().isDone();
            } finally {
                synchronized (group.childCalls) {
                    group.childCalls.remove(id);
                }
                // Do not carry the call's interrupt into close(), IPC or another task.
                Thread.interrupted();
            }
        }
    }

    /**
     * Supplier that creates and runs new CooperativeTaskWorker instances (BusWork) when needed. New
     * workers are created either unconditionally or, when requested by the caller, only if the task
     * queue currently contains pending tasks.
     */
    public final class RunBusWorkSupplier {

        ExecutorService executorService;
        LinkedBlockingDeque<TaskTracker> taskQueue;

        public RunBusWorkSupplier(
                ExecutorService executorService, LinkedBlockingDeque<TaskTracker> taskqueue) {
            this.executorService = executorService;
            this.taskQueue = taskqueue;
        }

        /**
         * Creates and submits a new CooperativeTaskWorker if conditions are met.
         *
         * @param checkTaskQueue if true, only creates a new worker if the task queue is not empty
         * @return true if a new worker was created and submitted, false otherwise
         */
        public boolean runNewBusWork(boolean checkTaskQueue) {
            if (runner != null && !isRunning) {
                return false;
            }
            if (!checkTaskQueue || !taskQueue.isEmpty()) {
                BlockingQueue<Future<?>> futureBlockingQueue = new LinkedBlockingQueue<>();
                CooperativeTaskWorker cooperativeTaskWorker =
                        new CooperativeTaskWorker(taskQueue, this, futureBlockingQueue);
                Future<?> submit = executorService.submit(cooperativeTaskWorker);
                futureBlockingQueue.add(submit);
                return true;
            }
            return false;
        }
    }

    /**
     * Internal utility class to track the overall state of a TaskGroup execution. There's one
     * instance of this class per TaskGroup.
     */
    public final class TaskGroupExecutionTracker {

        private final TaskGroup taskGroup;
        final CompletableFuture<TaskExecutionState> future;
        volatile List<Future<?>> blockingFutures = emptyList();

        private final AtomicInteger completionLatch;
        private final AtomicReference<Throwable> executionException = new AtomicReference<>();

        private final AtomicBoolean isCancel = new AtomicBoolean(false);

        private final Map<Long, Future<?>> currRunningTaskFuture = new ConcurrentHashMap<>();

        // Child JVM only. The same monitor protects registration, interruption and removal.
        private final Map<Long, Thread> childCalls = runner == null ? null : new HashMap<>();

        /** The concrete deployment whose tasks and resources are tracked by this instance. */
        private final TaskGroupContext context;

        TaskGroupExecutionTracker(
                @NonNull CompletableFuture<Void> cancellationFuture,
                @NonNull TaskGroupContext context,
                @NonNull CompletableFuture<TaskExecutionState> future) {
            this.future = future;
            this.context = context;
            this.taskGroup = context.getTaskGroup();
            this.completionLatch = new AtomicInteger(taskGroup.getTasks().size());
            cancellationFuture.whenComplete(
                    withTryCatch(
                            logger,
                            (r, e) -> {
                                isCancel.set(true);
                                if (e == null) {
                                    e =
                                            new IllegalStateException(
                                                    "cancellationFuture should be completed exceptionally");
                                }
                                exception(e);
                                cancelAllTask();
                            }));
        }

        /**
         * Records an exception that occurred during task execution. Uses compareAndSet to ensure
         * only the first exception is recorded.
         *
         * @param t the exception that occurred
         */
        void exception(Throwable t) {
            if (!executionException.compareAndSet(null, t) || runner == null) {
                return;
            }
            runner.watchCleanup(future);
            if (!isCancel.get()) {
                TaskExecutionState failing =
                        new TaskExecutionState(
                                taskGroup.getTaskGroupLocation(),
                                ExecutionState.FAILING,
                                t,
                                context.getExecutionId());
                runner.reportTaskStatusAsync(failing)
                        .whenComplete(
                                (ignored, error) -> {
                                    if (error != null) {
                                        // Without the notification a stuck task could renew its
                                        // lease indefinitely.
                                        logger.warning(
                                                "Could not report failed task cleanup to the worker",
                                                error);
                                        runner.closeChannel();
                                    }
                                });
            }
        }

        /**
         * Cancels tasks and background work owned by this tracker, regardless of active generation.
         */
        void cancelAllTask() {
            if (runner != null) {
                runner.finishExecution(
                        taskGroup.getTaskGroupLocation(), context.getExecutionId(), false);
            }
            try {
                ExecutorService tracingExecutorService = MDCTracer.tracing(executorService);
                taskGroup
                        .getTasks()
                        .forEach(
                                task ->
                                        tracingExecutorService.submit(
                                                () -> {
                                                    try {
                                                        task.cancel();
                                                    } catch (Throwable t) {
                                                        logger.warning(
                                                                String.format(
                                                                        "Cancel task %s external resources failed: %s",
                                                                        task.getTaskID(),
                                                                        ExceptionUtils.getMessage(
                                                                                t)));
                                                    }
                                                }));
            } catch (RejectedExecutionException e) {
                // The executor may already be shut down; never let this block the interrupt-based
                // cancellation below.
                logger.warning(
                        "Submitting task external resource cancellation failed, the executor may "
                                + "have been shut down: "
                                + ExceptionUtils.getMessage(e));
            }
            try {
                blockingFutures.forEach(f -> f.cancel(true));
                if (runner == null) {
                    currRunningTaskFuture.values().forEach(f -> f.cancel(true));
                } else {
                    // Releasing the lock before interrupting would let the worker start another
                    // group.
                    synchronized (childCalls) {
                        childCalls.values().forEach(Thread::interrupt);
                    }
                }
            } catch (CancellationException ignore) {
                // ignore
            }
            cancelAsyncFunctionFutures(context);
            cancelTimerFlushFutures(context);
        }

        /**
         * Marks a task as done and handles completion logic for the task group.
         *
         * <p>When the last task completes (completionLatch reaches zero):
         *
         * <ol>
         *   <li>Recycle the class loader
         *   <li>Move execution context from active to finished
         *   <li>Cancel async functions and update metrics
         *   <li>Complete the future with final state (FINISHED, CANCELED, or FAILED)
         * </ol>
         *
         * <p>If an exception occurred and the task group is not cancelled, cancels all remaining
         * tasks in the group.
         *
         * @param task the task that completed
         */
        void taskDone(Task task) {
            // Startup may have stopped before a worker took ownership of the task.
            if (runner != null && task instanceof SeaTunnelTask) {
                ((SeaTunnelTask) task).cancelPendingRestore();
            }
            TaskGroupLocation taskGroupLocation = taskGroup.getTaskGroupLocation();
            logger.info(
                    String.format(
                            "taskDone, taskId = %d, taskGroup = %s",
                            task.getTaskID(), taskGroupLocation));
            int remaining = completionLatch.decrementAndGet();
            // Read after the decrement so the last finisher observes a sibling's failure.
            Throwable ex = executionException.get();
            if (remaining == 0) {
                if (runner != null) {
                    runner.finishExecution(
                            taskGroupLocation,
                            context.getExecutionId(),
                            ex == null && !isCancel.get());
                }
                finishExecution(taskGroupLocation);
                if (runner == null) {
                    try {
                        updateMetricsContextInImap();
                    } catch (Throwable t) {
                        logger.severe("update metrics context in imap failed", t);
                    }
                }
                long executionId = context.getExecutionId();
                // A child can observe cancellation before its exception has been recorded.
                if (ex == null && (runner == null || !isCancel.get())) {
                    logger.info(
                            String.format(
                                    "taskGroup %s complete with FINISHED", taskGroupLocation));
                    future.complete(
                            new TaskExecutionState(
                                    taskGroupLocation, ExecutionState.FINISHED, executionId));
                    return;
                } else if (isCancel.get()) {
                    logger.info(
                            String.format(
                                    "taskGroup %s complete with CANCELED", taskGroupLocation));
                    future.complete(
                            new TaskExecutionState(
                                    taskGroupLocation, ExecutionState.CANCELED, executionId));
                    return;
                } else {
                    logger.info(
                            String.format("taskGroup %s complete with FAILED", taskGroupLocation));
                    future.complete(
                            new TaskExecutionState(
                                    taskGroupLocation, ExecutionState.FAILED, ex, executionId));
                }
            }
            if (!isCancel.get() && ex != null) {
                logger.info(
                        String.format(
                                "task %s error with exception: [%s], cancel other task in taskGroup %s.",
                                task.getTaskID(), ex, taskGroupLocation));
                cancelAllTask();
            }
        }

        /**
         * Finishes this deployment without removing a newer deployment at the same location.
         *
         * <p>Only the active context mapping is conditional. All other resources are keyed by this
         * tracker's context and can therefore always be cleaned safely.
         */
        private void finishExecution(TaskGroupLocation taskGroupLocation) {
            // AtomicBoolean is only a mutable result holder for the compute lambda. The atomic
            // active-context transition itself is provided by ConcurrentMap.compute.
            AtomicBoolean activeGeneration = new AtomicBoolean();
            // ConcurrentMap.compute serializes updates for this location. Comparing contexts by
            // their immutable executionId and performing the active-to-finished transition in the
            // same computation prevents an older generation from removing a newer generation.
            executionContexts.compute(
                    taskGroupLocation,
                    (ignored, activeContext) -> {
                        if (!context.equals(activeContext)) {
                            return activeContext;
                        }
                        if (runner == null) {
                            pendingTerminals.put(taskGroupLocation, context.getExecutionId());
                        }
                        finishedExecutionContexts.put(taskGroupLocation, context);
                        activeGeneration.set(true);
                        return null;
                    });

            // These removals are intentionally unconditional. Even when this tracker is stale, the
            // context key identifies its exact execution, so cleaning it cannot affect the newer
            // context stored for the same TaskGroupLocation.
            cancellationFutures.remove(context);

            if (!activeGeneration.get()) {
                logger.warning(
                        String.format(
                                "Task group %s execution %s finished after it was superseded",
                                taskGroupLocation, context.getExecutionId()));
            }
            // Successful child callbacks still use this context until exact cleanup.
            if (runner == null || !activeGeneration.get() || isStopping()) {
                runtime.recycleClassLoader(context);
            }
            try {
                cancelAsyncFunctionFutures(context);
            } catch (Throwable t) {
                logger.severe("cancel async function failed", t);
            }
            try {
                cancelTimerFlushFutures(context);
            } catch (Throwable t) {
                logger.severe("cancel timer-flush tasks failed", t);
            }
        }

        TaskGroupContext context() {
            return context;
        }

        boolean canContinue() {
            return isRunning && !isStopping();
        }

        boolean isCancelled() {
            return isCancel.get();
        }

        boolean isStopping() {
            return isCancel.get() || executionCompletedExceptionally();
        }

        boolean executionCompletedExceptionally() {
            return executionException.get() != null;
        }
    }

    /**
     * Gets the server connector package client for managing connector jars.
     *
     * @return the server connector package client
     */
    public ServerConnectorPackageClient getServerConnectorPackageClient() {
        return serverConnectorPackageClient;
    }

    /** Restore the original thread name even if a task or timer callback throws. */
    public static class NamedTaskWrapper implements Runnable {
        private final Runnable task;
        private final String threadName;

        public NamedTaskWrapper(Runnable task, String threadName) {
            this.task = task;
            this.threadName = threadName;
        }

        @Override
        public void run() {
            Thread currentThread = Thread.currentThread();
            String originalName = currentThread.getName();
            try {
                currentThread.setName(threadName);
                task.run();
            } finally {
                currentThread.setName(originalName);
            }
        }
    }
}
