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

import org.apache.seatunnel.shade.com.google.common.collect.Lists;

import org.apache.seatunnel.api.common.metrics.MetricTags;
import org.apache.seatunnel.api.event.Event;
import org.apache.seatunnel.api.tracing.MDCExecutorService;
import org.apache.seatunnel.api.tracing.MDCScheduledExecutorService;
import org.apache.seatunnel.api.tracing.MDCTracer;
import org.apache.seatunnel.common.utils.ExceptionUtils;
import org.apache.seatunnel.common.utils.StringFormatUtils;
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.server.ThreadShareMode;
import org.apache.seatunnel.engine.common.utils.PassiveCompletableFuture;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.classloader.ClassLoaderService;
import org.apache.seatunnel.engine.core.job.ConnectorJarIdentifier;
import org.apache.seatunnel.engine.server.common.SeaTunnelEngineContext;
import org.apache.seatunnel.engine.server.exception.TaskGroupContextNotFoundException;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.ProgressState;
import org.apache.seatunnel.engine.server.execution.Task;
import org.apache.seatunnel.engine.server.execution.TaskCallTimer;
import org.apache.seatunnel.engine.server.execution.TaskDeployState;
import org.apache.seatunnel.engine.server.execution.TaskExecutionContext;
import org.apache.seatunnel.engine.server.execution.TaskExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroup;
import org.apache.seatunnel.engine.server.execution.TaskGroupContext;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskGroupUtils;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.execution.TaskTracker;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;
import org.apache.seatunnel.engine.server.metrics.archive.ExecutionReceiptRecord;
import org.apache.seatunnel.engine.server.metrics.archive.GroupStateEntryProcessor;
import org.apache.seatunnel.engine.server.metrics.archive.GroupStateRecord;
import org.apache.seatunnel.engine.server.metrics.archive.RunArchiveRecord;
import org.apache.seatunnel.engine.server.metrics.archive.TaskStatusAckResponse;
import org.apache.seatunnel.engine.server.metrics.archive.TerminalMetricsSnapshotBuilder;
import org.apache.seatunnel.engine.server.metrics.archive.TerminalMetricsSummary;
import org.apache.seatunnel.engine.server.metrics.archive.TerminalStatusReporter;
import org.apache.seatunnel.engine.server.metrics.archive.WorkerDeploymentClaimRegistry;
import org.apache.seatunnel.engine.server.service.jar.ServerConnectorPackageClient;
import org.apache.seatunnel.engine.server.task.SeaTunnelTask;
import org.apache.seatunnel.engine.server.task.TaskGroupImmutableInformation;
import org.apache.seatunnel.engine.server.task.operation.NotifyTaskStatusOperation;
import org.apache.seatunnel.engine.server.task.operation.ReportMetricsOperation;
import org.apache.seatunnel.engine.server.telemetry.metrics.entity.ReportMetricsOperationStats;

import org.apache.commons.collections4.CollectionUtils;

import com.hazelcast.cluster.Member;
import com.hazelcast.instance.impl.NodeState;
import com.hazelcast.internal.metrics.DynamicMetricsProvider;
import com.hazelcast.internal.metrics.MetricDescriptor;
import com.hazelcast.internal.metrics.MetricsCollectionContext;
import com.hazelcast.internal.metrics.MetricsRegistry;
import com.hazelcast.internal.serialization.Data;
import com.hazelcast.jet.impl.execution.init.CustomClassLoadedObject;
import com.hazelcast.logging.ILogger;
import com.hazelcast.map.IMap;
import com.hazelcast.spi.impl.NodeEngineImpl;
import com.hazelcast.spi.impl.operationservice.impl.InvocationFuture;
import lombok.NonNull;
import lombok.SneakyThrows;

import java.net.URL;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingDeque;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.stream.Stream;

import static com.hazelcast.jet.impl.util.ExceptionUtil.withTryCatch;
import static com.hazelcast.jet.impl.util.Util.uncheckRun;
import static java.lang.Thread.currentThread;
import static java.util.Collections.emptyList;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static java.util.stream.Collectors.partitioningBy;
import static java.util.stream.Collectors.toList;
import static org.apache.seatunnel.api.common.metrics.MetricTags.JOB_ID;
import static org.apache.seatunnel.api.common.metrics.MetricTags.PIPELINE_ID;
import static org.apache.seatunnel.api.common.metrics.MetricTags.TASK_GROUP_ID;
import static org.apache.seatunnel.api.common.metrics.MetricTags.TASK_GROUP_LOCATION;
import static org.apache.seatunnel.api.common.metrics.MetricTags.TASK_ID;

/**
 * This class is responsible for the execution of the Task.
 *
 * <p>TaskExecutionService manages the lifecycle of task execution in the SeaTunnel engine. It
 * handles:
 *
 * <ul>
 *   <li>Task deployment and deserialization.
 *   <li>Task execution using cooperative multitasking (CooperativeTaskWorker) and blocking workers
 *       (BlockingWorker).
 *   <li>Class loader management for connector jars.
 *   <li>Task cancellation and cleanup.
 *   <li>Metrics collection and reporting.
 * </ul>
 *
 * <p>The service supports two execution modes:
 *
 * <ul>
 *   <li>Thread-share mode: Tasks share a common thread pool and are executed cooperatively.
 *   <li>Blocking mode: Tasks run in dedicated threads for blocking operations.
 * </ul>
 *
 * <p>Tasks are organized into TaskGroups, each tracked by a TaskGroupExecutionTracker that monitors
 * execution state and handles completion/cancellation.
 */
public class TaskExecutionService implements DynamicMetricsProvider {

    /** The name of the Hazelcast instance this service runs on. */
    private final String hzInstanceName;

    /** The NodeEngine implementation for this Hazelcast node. */
    private final NodeEngineImpl nodeEngine;

    /** Shared engine context exposing state-store abstractions. */
    private final SeaTunnelEngineContext engineContext;

    /** Service for managing class loaders for connector jars. */
    private final ClassLoaderService classLoaderService;

    /** Logger for this service. */
    private final ILogger logger;

    /** Flag indicating whether the service is running. */
    private volatile boolean isRunning = true;

    /** Queue for tasks that can share threads (cooperative multitasking). */
    private final LinkedBlockingDeque<TaskTracker> threadShareTaskQueue =
            new LinkedBlockingDeque<>();

    /** Executor service for running task workers. */
    private final ExecutorService executorService =
            newCachedThreadPool(new BlockingTaskThreadFactory());

    /** Supplier for creating and running new BusWork threads. */
    private final RunBusWorkSupplier runBusWorkSupplier =
            new RunBusWorkSupplier(executorService, threadShareTaskQueue);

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

    /**
     * Async operations grouped by the context that created them.
     *
     * <p>Do not change the key back to {@link TaskGroupLocation}. A location identifies a logical
     * task group and is reused by every restore generation, whereas a {@link TaskGroupContext}
     * identifies one concrete deployment. A stale deployment must only cancel its own operations.
     */
    private final ConcurrentMap<TaskGroupContext, Map<String, CompletableFuture<?>>>
            taskAsyncFunctionFuture = new ConcurrentHashMap<>();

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

    /** Client for managing connector packages on the server. */
    private final ScheduledThreadPoolExecutor timerFlushWorker;

    private final ServerConnectorPackageClient serverConnectorPackageClient;

    /** Service for reporting events. */
    private final EventService eventService;

    private final Object metricsLifecycleLock = new Object();

    private final WorkerDeploymentClaimRegistry deploymentClaimRegistry;
    private final TerminalStatusReporter terminalStatusReporter;
    private final AtomicLong terminalPublishSeq = new AtomicLong(0L);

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
        seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        this.hzInstanceName = nodeEngine.getHazelcastInstance().getName();
        this.nodeEngine = nodeEngine;
        this.engineContext = engineContext;
        this.classLoaderService = classLoaderService;
        this.logger = nodeEngine.getLoggingService().getLogger(TaskExecutionService.class);
        this.deploymentClaimRegistry = new WorkerDeploymentClaimRegistry(this::currentMemberUuid);
        this.terminalStatusReporter =
                new TerminalStatusReporter(
                        hzInstanceName,
                        (location, state, stateDelivered, sampleDelivered) -> {
                            if (!stateDelivered && state.getJobRunId() != null) {
                                publishFinalSnapshot(location, state);
                            }
                            Object resp =
                                    nodeEngine
                                            .getOperationService()
                                            .createInvocationBuilder(
                                                    SeaTunnelServer.SERVICE_NAME,
                                                    new NotifyTaskStatusOperation(
                                                            location,
                                                            state,
                                                            stateDelivered,
                                                            sampleDelivered),
                                                    nodeEngine.getMasterAddress())
                                            .invoke()
                                            .get(10L, TimeUnit.SECONDS);
                            return resp instanceof TaskStatusAckResponse
                                    ? (TaskStatusAckResponse) resp
                                    : null;
                        });

        MetricsRegistry registry = nodeEngine.getMetricsRegistry();
        MetricDescriptor descriptor =
                registry.newMetricDescriptor()
                        .withTag(MetricTags.SERVICE, this.getClass().getSimpleName());
        registry.registerStaticMetrics(descriptor, this);

        scheduledExecutorService = Executors.newSingleThreadScheduledExecutor();
        scheduledExecutorService.scheduleAtFixedRate(
                this::updateMetricsContextInImap,
                0,
                seaTunnelConfig.getEngineConfig().getJobMetricsBackupInterval(),
                TimeUnit.SECONDS);

        serverConnectorPackageClient =
                new ServerConnectorPackageClient(nodeEngine, seaTunnelConfig);

        this.eventService = eventService;

        int timerPoolSize = seaTunnelConfig.getEngineConfig().getTimerFlushPoolSize();
        timerFlushWorker =
                new ScheduledThreadPoolExecutor(timerPoolSize, new TimerFlushThreadFactory());
        timerFlushWorker.setRemoveOnCancelPolicy(true);
        timerFlushWorker.setRejectedExecutionHandler(new ThreadPoolExecutor.CallerRunsPolicy());
    }

    /**
     * Gets the Hazelcast node engine backing this task execution service.
     *
     * @return the Hazelcast node engine
     */
    public NodeEngineImpl getNodeEngine() {
        return nodeEngine;
    }

    /** Starts the task execution service by creating initial cooperative task worker threads. */
    public void start() {
        runBusWorkSupplier.runNewBusWork(false);
    }

    /**
     * Shuts down the task execution service. This method stops accepting new tasks and interrupts
     * all running tasks.
     */
    public void shutdown() {
        isRunning = false;
        terminalStatusReporter.shutdown();
        executorService.shutdownNow();
        scheduledExecutorService.shutdown();
        timerFlushWorker.shutdown();
    }

    /**
     * Returns the worker-local deployment claim registry for diagnostics and testing.
     *
     * @return deployment claim registry
     */
    public WorkerDeploymentClaimRegistry getDeploymentClaimRegistry() {
        return deploymentClaimRegistry;
    }

    /**
     * Returns the worker-local bounded terminal status reporter for diagnostics and testing.
     *
     * @return terminal status reporter
     */
    public TerminalStatusReporter getTerminalStatusReporter() {
        return terminalStatusReporter;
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
     * Returns whether the task group at this location has ended on this node: its deployment has
     * finished and no newer deployment is active. A location that was never deployed here, or whose
     * finished context has already been cleaned, is not ended.
     *
     * <p>This reads the active and finished contexts at the time of the call. It is not a fence
     * against a later deployment: a pipeline restore can deploy the task group again at the same
     * location.
     *
     * @param taskGroupLocation the location of the task group
     * @return {@code true} if only a finished context exists for the location
     */
    public boolean isTaskGroupEnded(TaskGroupLocation taskGroupLocation) {
        return !executionContexts.containsKey(taskGroupLocation)
                && finishedExecutionContexts.containsKey(taskGroupLocation);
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
     * Submits tasks to the thread-share queue for cooperative execution. Each task is wrapped in a
     * TaskTracker and initialized before being added to the queue.
     *
     * @param taskGroupExecutionTracker the tracker for the task group execution
     * @param tasks the list of tasks to submit
     */
    private void submitThreadShareTask(
            TaskGroupExecutionTracker taskGroupExecutionTracker, List<Task> tasks) {
        Stream<TaskTracker> taskTrackerStream =
                tasks.stream()
                        .map(
                                t -> {
                                    if (!taskGroupExecutionTracker
                                            .executionCompletedExceptionally()) {
                                        try {
                                            TaskTracker taskTracker =
                                                    new TaskTracker(t, taskGroupExecutionTracker);
                                            taskTracker.task.init();
                                            return taskTracker;
                                        } catch (Exception e) {
                                            taskGroupExecutionTracker.exception(e);
                                            taskGroupExecutionTracker.completeTask(t, false);
                                        }
                                    }
                                    return null;
                                });
        if (!taskGroupExecutionTracker.executionCompletedExceptionally()) {
            taskTrackerStream.forEach(threadShareTaskQueue::add);
        }
    }

    /**
     * Submits tasks to the executor service for blocking execution. Each task runs in a dedicated
     * thread using BlockingWorker. A CountDownLatch is used to ensure all workers have started
     * before returning.
     *
     * @param taskGroupExecutionTracker the tracker for the task group execution
     * @param tasks the list of tasks to submit
     */
    private void submitBlockingTask(
            TaskGroupExecutionTracker taskGroupExecutionTracker, List<Task> tasks) {
        MDCExecutorService mdcExecutorService = MDCTracer.tracing(executorService);

        CountDownLatch startedLatch = new CountDownLatch(tasks.size());
        List<Future<?>> blockingFutures =
                tasks.stream()
                        .map(
                                t ->
                                        new BlockingWorker(
                                                new TaskTracker(t, taskGroupExecutionTracker),
                                                startedLatch))
                        .map(
                                r ->
                                        new NamedTaskWrapper(
                                                r,
                                                "BlockingWorker-"
                                                        + taskGroupExecutionTracker.taskGroup
                                                                .getTaskGroupLocation()))
                        .map(mdcExecutorService::submit)
                        .collect(toList());

        // Do not return from this method until all workers have started. Otherwise,
        // on cancellation there is a race where the executor might not have started
        // the worker yet. This would result in taskletDone() never being called for
        // a worker.
        try {
            uncheckRun(startedLatch::await);
        } finally {
            // Early failure cleanup must not cancel a worker before run() releases startedLatch.
            // Publish the futures after startup, then honor any failure or cancellation received
            // while waiting so already-running tasks are still interrupted.
            taskGroupExecutionTracker.blockingFutures = blockingFutures;
            if (taskGroupExecutionTracker.executionCompletedExceptionally()) {
                taskGroupExecutionTracker.cancelAllTask();
            }
        }
    }

    /**
     * Deploys a task from serialized data.
     *
     * @param taskImmutableInformation serialized task information
     * @return the deployment state indicating success or failure
     */
    public TaskDeployState deployTask(@NonNull Data taskImmutableInformation) {
        return deployTask(taskImmutableInformation, () -> {});
    }

    public TaskDeployState deployTask(
            @NonNull Data taskImmutableInformation, Runnable validateSlot) {
        TaskGroupImmutableInformation taskImmutableInfo =
                nodeEngine.getSerializationService().toObject(taskImmutableInformation);
        return deployTask(taskImmutableInfo, validateSlot);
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
        return deployTask(taskImmutableInfo, () -> {});
    }

    public TaskDeployState deployTask(
            TaskGroupImmutableInformation taskImmutableInfo, Runnable validateSlot) {
        logger.info(
                String.format(
                        "received deploying task executionId [%s], runId [%s], attemptSeq [%d]",
                        taskImmutableInfo.getExecutionId(),
                        taskImmutableInfo.getJobRunId(),
                        taskImmutableInfo.getAttemptSeq()));
        String jobRunId = taskImmutableInfo.getJobRunId();
        int attemptSeq = taskImmutableInfo.getAttemptSeq();
        long executionId = taskImmutableInfo.getExecutionId();
        TaskGroupLocation targetLocation = taskImmutableInfo.getTaskGroupLocation();
        WorkerDeploymentClaimRegistry.ClaimDecision claimDecision =
                deploymentClaimRegistry.tryClaim(
                        jobRunId,
                        targetLocation,
                        attemptSeq,
                        executionId,
                        taskImmutableInfo.getTargetMemberUuid());
        if (claimDecision.getAction()
                == WorkerDeploymentClaimRegistry.ClaimAction.MEMBER_MISMATCH) {
            return TaskDeployState.failed(
                    new IllegalStateException(
                            String.format(
                                    "Target member UUID mismatch for %s: expected=%s, local=%s",
                                    targetLocation,
                                    taskImmutableInfo.getTargetMemberUuid(),
                                    currentMemberUuid())));
        }
        if (claimDecision.getAction() == WorkerDeploymentClaimRegistry.ClaimAction.IN_PROGRESS) {
            return TaskDeployState.failed(
                    new IllegalStateException(
                            String.format(
                                    "Deployment already in progress for %s (runId=%s, attemptSeq=%d, executionId=%d)",
                                    targetLocation, jobRunId, attemptSeq, executionId)));
        }
        if (claimDecision.getAction() == WorkerDeploymentClaimRegistry.ClaimAction.CLOSED) {
            return TaskDeployState.failed(
                    new IllegalStateException(
                            String.format(
                                    "Deployment launch eligibility is closed for %s (runId=%s, attemptSeq=%d, executionId=%d)",
                                    targetLocation, jobRunId, attemptSeq, executionId)));
        }
        if (claimDecision.getAction()
                == WorkerDeploymentClaimRegistry.ClaimAction.ALREADY_HANDLED) {
            return claimDecision.getCachedResult() != null
                    ? claimDecision.getCachedResult()
                    : TaskDeployState.success();
        }

        TaskGroup taskGroup = null;
        String launchMemberUuid = currentMemberUuid();
        // References owned by this deployment attempt until TaskGroupContext is published.
        List<Collection<URL>> acquiredClassLoaderJars = new ArrayList<>();
        try {
            if (jobRunId != null && !hasLaunchEligibility(taskImmutableInfo, launchMemberUuid)) {
                throw new IllegalStateException(
                        "Deployment authorization is no longer active for " + targetLocation);
            }
            List<Set<ConnectorJarIdentifier>> connectorJarIdentifiersList =
                    taskImmutableInfo.getConnectorJarIdentifiers();
            List<Data> taskData = taskImmutableInfo.getTasksData();
            ConcurrentHashMap<Long, ClassLoader> classLoaders = new ConcurrentHashMap<>();
            List<Task> tasks = new ArrayList<>();
            ConcurrentHashMap<Long, Collection<URL>> taskJars = new ConcurrentHashMap<>();
            for (int i = 0; i < taskData.size(); i++) {
                Set<URL> jars = new HashSet<>();
                Set<ConnectorJarIdentifier> connectorJarIdentifiers =
                        connectorJarIdentifiersList.get(i);
                if (!CollectionUtils.isEmpty(connectorJarIdentifiers)) {
                    // Prioritize obtaining the jar package file required for the current task
                    // execution
                    // from the local, if it does not exist locally, it will be downloaded from the
                    // master node.
                    jars =
                            serverConnectorPackageClient.getConnectorJarFromLocal(
                                    connectorJarIdentifiers);
                } else if (!CollectionUtils.isEmpty(taskImmutableInfo.getJars().get(i))) {
                    jars = taskImmutableInfo.getJars().get(i);
                }
                List<URL> classLoaderJars = Lists.newArrayList(jars);
                ClassLoader classLoader =
                        classLoaderService.getClassLoader(
                                taskImmutableInfo.getJobId(), classLoaderJars);
                acquiredClassLoaderJars.add(classLoaderJars);
                Task task;
                if (jars.isEmpty()) {
                    task = nodeEngine.getSerializationService().toObject(taskData.get(i));
                } else {
                    task =
                            CustomClassLoadedObject.deserializeWithCustomClassLoader(
                                    nodeEngine.getSerializationService(),
                                    classLoader,
                                    taskData.get(i));
                }
                tasks.add(task);
                classLoaders.put(task.getTaskID(), classLoader);
                taskJars.put(task.getTaskID(), classLoaderJars);
            }
            taskGroup =
                    TaskGroupUtils.createTaskGroup(
                            taskImmutableInfo.getTaskGroupType(),
                            taskImmutableInfo.getTaskGroupLocation(),
                            taskImmutableInfo.getTaskGroupName(),
                            tasks);

            logger.info(
                    String.format(
                            "deploying task %s, executionId [%s]",
                            taskGroup.getTaskGroupLocation(), taskImmutableInfo.getExecutionId()));

            if (jobRunId != null && !hasLaunchEligibility(taskImmutableInfo, launchMemberUuid)) {
                throw new IllegalStateException(
                        "Deployment binding changed during preparation for " + targetLocation);
            }
            synchronized (this) {
                validateSlot.run();
                if (!Objects.equals(launchMemberUuid, currentMemberUuid())) {
                    throw new IllegalStateException(
                            "Worker changed during preparation for " + targetLocation);
                }
                if (executionContexts.containsKey(taskGroup.getTaskGroupLocation())) {
                    // Task is actively running (present in executionContexts, not
                    // finishedExecutionContexts). This happens during master failover: the new
                    // master restores state and tries to re-deploy tasks that never stopped on
                    // the worker. Return success so the master reconnects without interrupting
                    // the running task. The worker will notify the master of the terminal state
                    // via NotifyTaskStatusOperation when the task eventually completes.
                    logger.warning(
                            String.format(
                                    "TaskGroupLocation %s already exists and is active, "
                                            + "skipping redeploy for master failover recovery",
                                    taskGroup.getTaskGroupLocation()));
                    // Release classloaders acquired during deserialization
                    for (Map.Entry<Long, Collection<URL>> entry : taskJars.entrySet()) {
                        classLoaderService.releaseClassLoader(
                                taskImmutableInfo.getJobId(), entry.getValue());
                    }
                    acquiredClassLoaderJars.clear();
                    TaskDeployState success = TaskDeployState.success();
                    deploymentClaimRegistry.recordDeployResult(
                            jobRunId, targetLocation, attemptSeq, executionId, success);
                    return success;
                }
                AtomicBoolean classLoaderOwnershipTransferred = new AtomicBoolean();
                deployLocalTask(
                        executionId,
                        taskGroup,
                        classLoaders,
                        taskJars,
                        jobRunId,
                        attemptSeq,
                        launchMemberUuid,
                        true,
                        () -> classLoaderOwnershipTransferred.set(true),
                        failure -> {
                            releaseClassLoadersAfterFailedDeployment(
                                    taskImmutableInfo.getJobId(), acquiredClassLoaderJars, failure);
                            acquiredClassLoaderJars.clear();
                        });
                // Publication is a monotonic ownership transfer. The context may already have
                // completed and left executionContexts by the time deployment returns.
                if (classLoaderOwnershipTransferred.get()) {
                    // Clearing this local bookkeeping list does not release the classloaders. It
                    // records that their ownership moved to TaskGroupContext, whose tracker will
                    // release them when this exact execution finishes.
                    acquiredClassLoaderJars.clear();
                }
                TaskDeployState success = TaskDeployState.success();
                deploymentClaimRegistry.recordDeployResult(
                        jobRunId, targetLocation, attemptSeq, executionId, success);
                return success;
            }
        } catch (Throwable t) {
            releaseClassLoadersAfterFailedDeployment(
                    taskImmutableInfo.getJobId(), acquiredClassLoaderJars, t);
            logger.severe(
                    String.format(
                            "TaskGroupID : %s  deploy error with Exception: %s",
                            taskGroup != null && taskGroup.getTaskGroupLocation() != null
                                    ? taskGroup.getTaskGroupLocation().toString()
                                    : "taskGroupLocation is null",
                            ExceptionUtils.getMessage(t)));
            TaskDeployState failed = TaskDeployState.failed(t);
            deploymentClaimRegistry.recordDeployResult(
                    jobRunId, targetLocation, attemptSeq, executionId, failed);
            return failed;
        }
    }

    /**
     * Releases classloader references acquired by the current deployment attempt.
     *
     * <p>This cleanup only releases references that have not been transferred to a published {@link
     * TaskGroupContext}. Cleanup failures are added to the deployment failure so all references are
     * attempted without replacing the original error.
     */
    private void releaseClassLoadersAfterFailedDeployment(
            long jobId,
            List<Collection<URL>> acquiredClassLoaderJars,
            Throwable deploymentFailure) {
        // Release in reverse acquisition order, matching the ownership stack built above.
        for (int i = acquiredClassLoaderJars.size() - 1; i >= 0; i--) {
            Collection<URL> jars = acquiredClassLoaderJars.get(i);
            try {
                classLoaderService.releaseClassLoader(jobId, jars);
            } catch (Throwable cleanupFailure) {
                deploymentFailure.addSuppressed(cleanupFailure);
                logger.severe(
                        "Release classloader after failed task deployment failed", cleanupFailure);
            }
        }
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
        return deployLocalTask(
                executionId,
                taskGroup,
                classLoaders,
                jars,
                null,
                0,
                currentMemberUuid(),
                onContextPublished,
                onFailureBeforeContextPublished);
    }

    /**
     * Deploys a task group locally with explicit run and execution identity for terminal metrics
     * freezing and dual-channel reporting.
     *
     * @param executionId unique ID generated for this deployment attempt
     * @param taskGroup task group to initialize and execute
     * @param classLoaders classloaders acquired for the tasks in this deployment
     * @param jars connector jars associated with each task
     * @param jobRunId owning job run ID, or {@code null} for legacy callers
     * @param attemptSeq monotonic deployment attempt sequence
     * @param memberUuid local worker member UUID
     * @param onContextPublished optional callback invoked after the context becomes active
     * @param onFailureBeforeContextPublished optional callback invoked when deployment fails before
     *     context publication
     * @return future completed with this task group's terminal execution state
     * @throws RejectedExecutionException before initialization if terminal delivery has no capacity
     */
    public PassiveCompletableFuture<TaskExecutionState> deployLocalTask(
            long executionId,
            @NonNull TaskGroup taskGroup,
            @NonNull ConcurrentHashMap<Long, ClassLoader> classLoaders,
            ConcurrentHashMap<Long, Collection<URL>> jars,
            String jobRunId,
            int attemptSeq,
            String memberUuid,
            Runnable onContextPublished,
            Consumer<Throwable> onFailureBeforeContextPublished) {
        return deployLocalTask(
                executionId,
                taskGroup,
                classLoaders,
                jars,
                jobRunId,
                attemptSeq,
                memberUuid,
                false,
                onContextPublished,
                onFailureBeforeContextPublished);
    }

    private PassiveCompletableFuture<TaskExecutionState> deployLocalTask(
            long executionId,
            @NonNull TaskGroup taskGroup,
            @NonNull ConcurrentHashMap<Long, ClassLoader> classLoaders,
            ConcurrentHashMap<Long, Collection<URL>> jars,
            String jobRunId,
            int attemptSeq,
            String memberUuid,
            boolean claimedDeployment,
            Runnable onContextPublished,
            Consumer<Throwable> onFailureBeforeContextPublished) {
        // A deployment without a claim has nowhere to defer its state once it exits. Reject it
        // before initialization or context publication if we cannot guarantee a delivery slot.
        Consumer<TaskExecutionState> delivery;
        try {
            delivery =
                    claimedDeployment && jobRunId != null && attemptSeq > 0
                            ? state ->
                                    terminalStatusReporter.submitClaimed(
                                            state, deploymentClaimRegistry)
                            : terminalStatusReporter.reserveUnclaimedExecution(
                                    taskGroup.getTaskGroupLocation());
        } catch (RejectedExecutionException rejected) {
            if (onFailureBeforeContextPublished != null) {
                onFailureBeforeContextPublished.accept(rejected);
            }
            throw rejected;
        }
        CompletableFuture<TaskExecutionState> resultFuture = new CompletableFuture<>();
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
                                TerminalMetricsSummary fallbackSummary =
                                        freezeTerminalMetrics(
                                                taskGroup,
                                                jobRunId,
                                                attemptSeq,
                                                executionId,
                                                true,
                                                "deploy_or_init_error");
                                r =
                                        new TaskExecutionState(
                                                taskGroup.getTaskGroupLocation(),
                                                ExecutionState.FAILED,
                                                s,
                                                jobRunId,
                                                attemptSeq,
                                                executionId,
                                                memberUuid,
                                                fallbackSummary);
                            }
                            logger.info(
                                    String.format(
                                            "Task %s complete with state %s",
                                            r.getTaskGroupLocation(), r.getExecutionState()));
                            deploymentClaimRegistry.markExited(
                                    jobRunId,
                                    taskGroup.getTaskGroupLocation(),
                                    attemptSeq,
                                    executionId);
                            notifyTaskStatusToMaster(delivery, r);
                        }),
                MDCTracer.tracing(executorService));
        boolean contextPublished = false;
        try {
            taskGroup.init();
            logger.info(
                    String.format(
                            "deploying TaskGroup %s init success",
                            taskGroup.getTaskGroupLocation()));
            Collection<Task> tasks = taskGroup.getTasks();
            CompletableFuture<Void> cancellationFuture = new CompletableFuture<>();
            ConcurrentMap<Long, TaskExecutionContext> taskExecutionContextMap =
                    new ConcurrentHashMap<>();
            final Map<Boolean, List<Task>> byCooperation =
                    tasks.stream()
                            .peek(
                                    task -> {
                                        TaskExecutionContext taskExecutionContext =
                                                new TaskExecutionContext(
                                                        task, nodeEngine, engineContext, this);
                                        task.setTaskExecutionContext(taskExecutionContext);
                                        taskExecutionContextMap.put(
                                                task.getTaskID(), taskExecutionContext);
                                    })
                            .collect(
                                    partitioningBy(
                                            t -> {
                                                ThreadShareMode mode =
                                                        seaTunnelConfig
                                                                .getEngineConfig()
                                                                .getTaskExecutionThreadShareMode();
                                                if (mode.equals(ThreadShareMode.ALL)) {
                                                    return true;
                                                }
                                                if (mode.equals(ThreadShareMode.OFF)) {
                                                    return false;
                                                }
                                                if (mode.equals(ThreadShareMode.PART)) {
                                                    return t.isThreadsShare();
                                                }
                                                return true;
                                            }));
            TaskGroupLocation taskGroupLocation = taskGroup.getTaskGroupLocation();
            TaskGroupContext context =
                    new TaskGroupContext(
                            executionId,
                            taskGroup,
                            classLoaders,
                            jars,
                            jobRunId,
                            attemptSeq,
                            memberUuid);
            TaskGroupExecutionTracker executionTracker =
                    new TaskGroupExecutionTracker(cancellationFuture, context, resultFuture);

            // Publish a deployment in two phases:
            //
            // 1. Register every execution-scoped resource under the new context. These entries are
            //    invisible to location-based callers because the context is not active yet.
            // 2. Publish location -> context in executionContexts. All callers first resolve the
            //    active context from executionContexts and then use that context to find its
            //    cancellation future, async functions, or timer-flush tasks.
            //
            // The executionContexts write must remain last. Once another thread observes this
            // context through ConcurrentHashMap#get, the preceding resource registrations are also
            // visible to that thread. Reversing the order would allow cancelTaskGroup() to observe
            // an active context before its cancellation future exists and lose the cancel request.
            // No service-wide lock is required: publication is one-way, and cleanup uses the
            // context's execution ID rather than TaskGroupLocation to address the exact deployment.
            cancellationFutures.put(context, cancellationFuture);
            taskAsyncFunctionFuture.put(context, new ConcurrentHashMap<>());
            timerFlushFutures.put(context, new ConcurrentHashMap<>());
            executionContexts.put(taskGroupLocation, context);
            contextPublished = true;
            if (onContextPublished != null) {
                onContextPublished.run();
            }
            submitThreadShareTask(executionTracker, byCooperation.get(true));
            submitBlockingTask(executionTracker, byCooperation.get(false));
            taskGroup.setTasksContext(taskExecutionContextMap);
            logger.info(
                    String.format(
                            "deploying TaskGroup %s success", taskGroup.getTaskGroupLocation()));
        } catch (Throwable t) {
            logger.severe(ExceptionUtils.getMessage(t));
            if (!contextPublished && onFailureBeforeContextPublished != null) {
                onFailureBeforeContextPublished.accept(t);
            }
            resultFuture.completeExceptionally(t);
        }
        return new PassiveCompletableFuture<>(resultFuture);
    }

    /**
     * Enqueues a terminal task execution state notification for interrupt-isolated dual-ACK
     * delivery to the active master.
     *
     * @param delivery the claim or reservation selected before deployment
     * @param taskExecutionState the execution state to report
     */
    void notifyTaskStatusToMaster(
            Consumer<TaskExecutionState> delivery, TaskExecutionState taskExecutionState) {
        if (isRunning) {
            delivery.accept(taskExecutionState);
        }
    }

    /** Null means this worker has no observation that can be attributed to the requested run. */
    public TerminalMetricsSummary observeRunMetrics(TaskGroupLocation location, String runId) {
        TaskGroupContext context = executionContexts.get(location);
        if (context == null) {
            context = finishedExecutionContexts.get(location);
        }
        if (context == null || !runId.equals(context.getJobRunId())) {
            return null;
        }
        return TerminalMetricsSnapshotBuilder.buildBackup(
                runId,
                context.getAttemptSeq(),
                context.getExecutionId(),
                context.getTaskGroup(),
                nodeEngine.getLocalMember(),
                terminalPublishSeq.incrementAndGet(),
                System.currentTimeMillis(),
                TerminalMetricsSummary.DEFAULT_MAX_SUMMARY_BYTES);
    }

    private String currentMemberUuid() {
        Member member = nodeEngine.getLocalMember();
        return member == null || member.getUuid() == null ? null : member.getUuid().toString();
    }

    /** Checks the durable execution binding even after the worker has reclaimed its local claim. */
    private boolean hasLaunchEligibility(TaskGroupImmutableInformation info, String memberUuid) {
        IMap<Object, Object> groupMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_METRICS_GROUP_STATE);
        Object value =
                groupMap.get(
                        new GroupStateRecord.Key(info.getJobRunId(), info.getTaskGroupLocation()));
        if (!(value instanceof GroupStateRecord)) {
            return false;
        }
        GroupStateRecord group = (GroupStateRecord) value;
        if (group.getPhase() != GroupStateRecord.Phase.ACTIVE
                || group.getCurrentAttemptSeq() != info.getAttemptSeq()
                || group.getCurrentExecutionId() != info.getExecutionId()
                || !Objects.equals(group.getTargetMemberUuid(), memberUuid)) {
            return false;
        }
        Object receipt =
                groupMap.get(
                        new ExecutionReceiptRecord.Key(
                                info.getJobRunId(),
                                info.getTaskGroupLocation(),
                                info.getAttemptSeq()));
        IMap<String, RunArchiveRecord> runs =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_METRICS_RUN_ARCHIVE);
        RunArchiveRecord run = runs.get(info.getJobRunId());
        return receipt instanceof ExecutionReceiptRecord
                && ((ExecutionReceiptRecord) receipt).getPhase()
                        == ExecutionReceiptRecord.Phase.OPEN
                && ((ExecutionReceiptRecord) receipt).getExecutionId() == info.getExecutionId()
                && run != null
                && !run.isDispatchClosed();
    }

    private TerminalMetricsSummary freezeTerminalMetrics(
            TaskGroup taskGroup,
            String jobRunId,
            int attemptSeq,
            Long executionId,
            boolean closeFailed,
            String closeFailure) {
        try {
            return TerminalMetricsSnapshotBuilder.build(
                    jobRunId,
                    attemptSeq,
                    executionId == null ? 0L : executionId,
                    taskGroup,
                    nodeEngine.getLocalMember(),
                    terminalPublishSeq.incrementAndGet(),
                    System.currentTimeMillis(),
                    closeFailed,
                    closeFailure,
                    TerminalMetricsSummary.DEFAULT_MAX_SUMMARY_BYTES);
        } catch (RuntimeException failure) {
            // The status channel must complete even if the snapshot cannot be encoded.
            logger.warning(
                    "Failed to freeze terminal metrics for " + taskGroup.getTaskGroupLocation(),
                    failure);
            return null;
        }
    }

    /**
     * JobMaster call this method to cancel a task, and then {@link TaskExecutionService} cancel
     * this task and send the {@link TaskExecutionState} to JobMaster.
     *
     * @param taskGroupLocation TaskGroup.getTaskGroupLocation()
     */
    public void cancelTaskGroup(TaskGroupLocation taskGroupLocation) {
        logger.info(String.format("Task (%s) need cancel.", taskGroupLocation));
        TaskGroupContext context = executionContexts.get(taskGroupLocation);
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
        // The ID distinguishes multiple async functions owned by the same deployment and lets each
        // completion callback remove only its own future.
        String id = UUID.randomUUID().toString();
        logger.fine("accept async execute function from " + taskGroupLocation + " with id " + id);

        // Capture the active deployment once. Never resolve taskGroupLocation again for this
        // function: a restore may publish another context at the same location while it is running.
        TaskGroupContext context = getActiveExecutionContext(taskGroupLocation);
        Map<String, CompletableFuture<?>> taskGroupFutures = taskAsyncFunctionFuture.get(context);
        if (taskGroupFutures == null) {
            // Deployment publishes this bucket before publishing the active context. A missing
            // bucket therefore means cleanup has already claimed this execution; recreating it
            // here would leave the function outside the tracker's cancellation lifecycle.
            throw new TaskGroupContextNotFoundException(
                    String.format(
                            "Async-function resources for task group %s execution %s not found.",
                            taskGroupLocation, context.getExecutionId()));
        }
        CompletableFuture<?> future =
                CompletableFuture.runAsync(task, MDCTracer.tracing(executorService));
        taskGroupFutures.put(id, future);

        // Capture taskGroupFutures in the callback. Looking up the bucket by location here could
        // remove a future from a newer deployment after restore.
        future.whenComplete(
                (r, e) -> {
                    taskGroupFutures.remove(id);
                    logger.fine(
                            "remove async execute function from "
                                    + taskGroupLocation
                                    + " with id "
                                    + id);
                });
    }

    /**
     * Notifies the service to clean up the execution context for a finished task group. This is
     * called when the task group context is no longer needed.
     *
     * @param taskGroupLocation the task group location to clean up
     */
    public void notifyCleanTaskGroupContext(TaskGroupLocation taskGroupLocation) {
        finishedExecutionContexts.computeIfPresent(
                taskGroupLocation,
                (location, finished) -> finished.getJobRunId() == null ? null : finished);
    }

    /**
     * Retires a specific finished execution context and closes/frees its worker deployment claim.
     *
     * @param taskGroupLocation task group location
     * @param jobRunId owning job run ID
     * @param attemptSeq monotonic deployment attempt sequence
     * @param executionId unique execution ID
     * @param canFreeClaim whether {@code D + clockSkewMargin} has elapsed so claim memory can be
     *     removed completely
     * @return {@code true} when this execution is no longer active and cleanup settled; {@code
     *     false} if the same execution is still running locally
     */
    public boolean notifyCleanTaskGroupExecution(
            TaskGroupLocation taskGroupLocation,
            String jobRunId,
            int attemptSeq,
            long executionId,
            boolean canFreeClaim) {
        TaskGroupContext active = executionContexts.get(taskGroupLocation);
        if (active != null
                && Objects.equals(active.getJobRunId(), jobRunId)
                && active.getAttemptSeq() == attemptSeq
                && active.getExecutionId() == executionId) {
            return false;
        }
        TaskGroupContext finished = finishedExecutionContexts.get(taskGroupLocation);
        if (finished != null
                && Objects.equals(finished.getJobRunId(), jobRunId)
                && finished.getAttemptSeq() == attemptSeq
                && finished.getExecutionId() == executionId) {
            finishedExecutionContexts.remove(taskGroupLocation, finished);
        }
        deploymentClaimRegistry.closeClaim(
                jobRunId, taskGroupLocation, attemptSeq, executionId, canFreeClaim);
        return true;
    }

    @Override
    public void provideDynamicMetrics(
            MetricDescriptor descriptor, MetricsCollectionContext context) {
        try {
            MetricDescriptor copy1 =
                    descriptor.copy().withTag(MetricTags.SERVICE, this.getClass().getSimpleName());
            Map<TaskGroupLocation, TaskGroupContext> contextMap = new HashMap<>();
            contextMap.putAll(finishedExecutionContexts);
            contextMap.putAll(executionContexts);
            contextMap.forEach(
                    (taskGroupLocation, taskGroupContext) -> {
                        MetricDescriptor copy2 =
                                copy1.copy()
                                        .withTag(TASK_GROUP_LOCATION, taskGroupLocation.toString())
                                        .withTag(
                                                JOB_ID,
                                                String.valueOf(taskGroupLocation.getJobId()))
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
                                                            .withTag(
                                                                    TASK_ID,
                                                                    String.valueOf(taskID));
                                            task.provideDynamicMetrics(copy3, context);
                                        });
                    });
        } catch (Throwable t) {
            logger.warning("Dynamic metric collection failed", t);
            throw t;
        }
    }

    private void updateMetricsContextInImap() {
        if (!nodeEngine.getNode().getState().equals(NodeState.ACTIVE)) {
            logger.warning(
                    String.format(
                            "The Node is not ready yet, Node state %s,looking forward to the next "
                                    + "scheduling",
                            nodeEngine.getNode().getState()));
            return;
        }

        long invocationStartNanos = System.nanoTime();
        HashMap<TaskLocation, SeaTunnelMetricsContext> localMetricsMap = collectLocalMetricsMap();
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
        publishPeriodicArchiveBackups();
        this.printTaskExecutionRuntimeInfo();
    }

    private void publishPeriodicArchiveBackups() {
        if (nodeEngine == null || nodeEngine.getHazelcastInstance() == null) {
            return;
        }
        IMap<Object, Object> groupStateMap;
        try {
            groupStateMap =
                    nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_METRICS_GROUP_STATE);
        } catch (Exception e) {
            return;
        }
        if (groupStateMap == null) {
            return;
        }
        long nowMs = System.currentTimeMillis();
        for (Map.Entry<TaskGroupLocation, TaskGroupContext> entry : executionContexts.entrySet()) {
            TaskGroupContext ctx = entry.getValue();
            if (ctx == null
                    || ctx.getJobRunId() == null
                    || ctx.getAttemptSeq() <= 0
                    || ctx.getMetricsFrozen().get()) {
                continue;
            }
            try {
                long seq = terminalPublishSeq.incrementAndGet();
                TerminalMetricsSummary backupSummary;
                synchronized (metricsLifecycleLock) {
                    if (ctx.getMetricsFrozen().get()) {
                        continue;
                    }
                    backupSummary =
                            TerminalMetricsSnapshotBuilder.buildBackup(
                                    ctx.getJobRunId(),
                                    ctx.getAttemptSeq(),
                                    ctx.getExecutionId(),
                                    ctx.getTaskGroup(),
                                    nodeEngine.getLocalMember(),
                                    seq,
                                    nowMs,
                                    TerminalMetricsSummary.DEFAULT_MAX_SUMMARY_BYTES);
                }
                if (backupSummary != null) {
                    groupStateMap.executeOnKey(
                            new GroupStateRecord.Key(ctx.getJobRunId(), entry.getKey()),
                            GroupStateEntryProcessor.updateBackup(
                                    ctx.getAttemptSeq(), ctx.getExecutionId(), seq, backupSummary));
                }
            } catch (Exception e) {
                logger.fine(
                        String.format(
                                "Skip periodic archive backup for %s: %s",
                                entry.getKey(), ExceptionUtils.getMessage(e)));
            }
        }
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

    /**
     * Short jobs may finish before the periodic backup. Publish the final live counters used by
     * savepoint restore on the reporter thread before status delivery can trigger cleanup. The
     * archive summary is separate and cannot be read by TaskExecutionContext on restart.
     */
    private void publishFinalSnapshot(TaskGroupLocation location, TaskExecutionState state) {
        TaskGroupContext finished = finishedExecutionContexts.get(location);
        if (executionContexts.containsKey(location) || !claimFinalSnapshot(finished, state)) {
            return;
        }
        try {
            Map<TaskLocation, SeaTunnelMetricsContext> snapshot = new HashMap<>();
            for (Task task : finished.getTaskGroup().getTasks()) {
                if (task instanceof SeaTunnelTask) {
                    SeaTunnelTask runtimeTask = (SeaTunnelTask) task;
                    if (runtimeTask.getMetricsContext() != null) {
                        runtimeTask.getMetricsContext().setOwnerRunId(finished.getJobRunId());
                        snapshot.put(
                                runtimeTask.getTaskLocation(), runtimeTask.getMetricsContext());
                    }
                }
            }
            if (!snapshot.isEmpty()
                    && finishedExecutionContexts.get(location) == finished
                    && !executionContexts.containsKey(location)) {
                engineContext.getStateStores().metricsSnapshotStore().merge(snapshot);
            }
        } catch (Exception failure) {
            logger.warning("Final live metrics backup failed for " + location, failure);
        }
    }

    static boolean claimFinalSnapshot(TaskGroupContext context, TaskExecutionState state) {
        return context != null
                && context.getMetricsFrozen().get()
                && state.getJobRunId() != null
                && Objects.equals(context.getJobRunId(), state.getJobRunId())
                && context.getAttemptSeq() == state.getAttemptSeq()
                && Objects.equals(context.getExecutionId(), state.getExecutionId())
                && Objects.equals(context.getMemberUuid(), state.getMemberUuid())
                && context.getFinalSnapshotClaimed().compareAndSet(false, true);
    }

    HashMap<TaskLocation, SeaTunnelMetricsContext> collectLocalMetricsMap() {
        Map<TaskGroupLocation, TaskGroupContext> contextMap = new HashMap<>();
        finishedExecutionContexts.forEach(
                (location, context) -> {
                    if (context.getJobRunId() == null) {
                        contextMap.put(location, context);
                    }
                });
        contextMap.putAll(executionContexts);
        HashMap<TaskLocation, SeaTunnelMetricsContext> localMap = new HashMap<>();
        contextMap.forEach(
                (taskGroupLocation, taskGroupContext) -> {
                    taskGroupContext
                            .getTaskGroup()
                            .getTasks()
                            .forEach(
                                    task -> {
                                        // MetricsContext only exists in SeaTunnelTask
                                        if (task instanceof SeaTunnelTask) {
                                            SeaTunnelTask seaTunnelTask = (SeaTunnelTask) task;
                                            if (null != seaTunnelTask.getMetricsContext()) {
                                                seaTunnelTask
                                                        .getMetricsContext()
                                                        .setOwnerRunId(
                                                                taskGroupContext.getJobRunId());
                                                localMap.put(
                                                        seaTunnelTask.getTaskLocation(),
                                                        seaTunnelTask.getMetricsContext());
                                            }
                                        }
                                    });
                });
        return localMap;
    }

    /**
     * Prints task execution runtime information to the log. This includes thread pool status like
     * active count, queue size, and task counts. Only logs when fine level logging is enabled.
     */
    public void printTaskExecutionRuntimeInfo() {
        if (logger.isFineEnabled()) {
            ThreadPoolExecutor threadPoolExecutor = (ThreadPoolExecutor) executorService;
            int activeCount = threadPoolExecutor.getActiveCount();
            int taskQueueSize = threadShareTaskQueue.size();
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

        MDCScheduledExecutorService mdcTimerFlushWorker = MDCTracer.tracing(timerFlushWorker);
        Runnable namedCallback = new NamedTaskWrapper(callback, "TimerFlush-" + taskLocation);
        ScheduledFuture<?> future =
                mdcTimerFlushWorker.scheduleWithFixedDelay(
                        namedCallback, intervalMs, intervalMs, TimeUnit.MILLISECONDS);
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

    /**
     * Detaches and cancels asynchronous-function futures owned by one concrete deployment.
     *
     * <p>The outer map is keyed by {@link TaskGroupContext}, whose identity is the immutable
     * execution ID, rather than by the reusable {@link TaskGroupLocation}. It is therefore safe for
     * a stale tracker to call this method after a newer deployment has become active: removing the
     * stale context's bucket cannot remove the newer context's futures.
     *
     * <p>The bucket is removed from the outer map before its futures are cancelled. This first
     * makes the execution undiscoverable to new registrations; {@link #asyncExecuteFunction}
     * rejects a missing bucket instead of recreating one after cleanup. Completion callbacks may
     * still remove their own entries from the detached bucket, which is safe because the bucket is
     * a {@link ConcurrentHashMap} created during deployment.
     *
     * <p>Calling this method more than once is safe. After the first call claims the bucket, later
     * calls find no entry and return. Cancellation is requested only for futures that are not
     * already complete or cancelled, and clearing the detached bucket releases its remaining
     * references. Code running inside an async function must not rely on cancellation causing an
     * immediate thread interruption; it must still cooperate with its own shutdown mechanism.
     *
     * @param context deployment whose asynchronous futures should be cleaned
     */
    private void cancelAsyncFunctionFutures(TaskGroupContext context) {
        // Removing first transfers this deployment's bucket from the service to this cleanup path.
        Map<String, CompletableFuture<?>> asyncFunctionFutures =
                taskAsyncFunctionFuture.remove(context);
        if (asyncFunctionFutures == null) {
            // The bucket was never published or has already been claimed by another cleanup path.
            return;
        }
        try {
            asyncFunctionFutures.values().stream()
                    .filter(f -> !f.isDone())
                    .filter(f -> !f.isCancelled())
                    .forEach(f -> f.cancel(true));
            // Completion callbacks remove individual entries, while deployment cleanup releases
            // any references that remain in the detached bucket.
            asyncFunctionFutures.clear();
        } catch (CancellationException e) {
            logger.warning(ExceptionUtils.getMessage(e));
        }
        logger.fine(
                String.format(
                        "Cancelled all async functions for task group %s",
                        context.getTaskGroup().getTaskGroupLocation()));
    }

    public void reportEvent(Event e) {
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
     * Worker that executes blocking tasks in a dedicated thread. Each BlockingWorker runs a single
     * task to completion, suitable for I/O-bound operations that may block.
     */
    private final class BlockingWorker implements Runnable {

        private final TaskTracker tracker;
        private final CountDownLatch startedLatch;

        private BlockingWorker(TaskTracker tracker, CountDownLatch startedLatch) {
            this.tracker = tracker;
            this.startedLatch = startedLatch;
        }

        /**
         * Executes the blocking task in a dedicated thread. The task runs to completion (or
         * failure/cancellation) without preemption.
         *
         * <p>Execution flow:
         *
         * <ol>
         *   <li>Set up the class loader for the task
         *   <li>Signal that the worker has started via CountDownLatch
         *   <li>Initialize the task via {@link Task#init()}
         *   <li>Execute the task repeatedly via {@link Task#call()} until done
         *   <li>Handle interrupts and exceptions, notifying the execution tracker
         *   <li>Clean up by calling {@link Task#close()} if not completed
         * </ol>
         */
        @Override
        public void run() {
            TaskExecutionService.TaskGroupExecutionTracker taskGroupExecutionTracker =
                    tracker.taskGroupExecutionTracker;
            ClassLoader classLoader =
                    taskGroupExecutionTracker.getTaskClassLoader(tracker.task.getTaskID());
            ClassLoader oldClassLoader = Thread.currentThread().getContextClassLoader();
            Thread.currentThread().setContextClassLoader(classLoader);
            final Task t = tracker.task;
            ProgressState result = null;
            try {
                startedLatch.countDown();
                t.init();
                do {
                    result = t.call();
                } while (!result.isDone()
                        && isRunning
                        && !taskGroupExecutionTracker.executionCompletedExceptionally());
            } catch (InterruptedException e) {
                logger.warning(String.format("Interrupted task %d - %s", t.getTaskID(), t));
                if (taskGroupExecutionTracker.executionException.get() == null
                        && !taskGroupExecutionTracker.isCancel.get()) {
                    taskGroupExecutionTracker.exception(e);
                }
            } catch (Throwable e) {
                if (taskGroupExecutionTracker.isCancel.get()) {
                    logger.warning(String.format("Interrupted task %d - %s", t.getTaskID(), t));
                } else {
                    logger.warning("Exception in " + t, e);
                }
                taskGroupExecutionTracker.exception(e);
            } finally {
                taskGroupExecutionTracker.completeTask(t, result != null && result.isDone());
            }
            Thread.currentThread().setContextClassLoader(oldClassLoader);
        }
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
                if (taskGroupExecutionTracker.executionCompletedExceptionally()) {
                    taskGroupExecutionTracker.completeTask(taskTracker.task, false);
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
                            taskGroupExecutionTracker.getTaskClassLoader(
                                    taskTracker.task.getTaskID()));
                    call = taskTracker.task.call();
                    synchronized (timer) {
                        timer.timerStop();
                    }
                } catch (InterruptedException e) {
                    if (taskGroupExecutionTracker.executionException.get() == null
                            && !taskGroupExecutionTracker.isCancel.get()) {
                        taskGroupExecutionTracker.exception(e);
                    }
                    taskGroupExecutionTracker.completeTask(taskTracker.task, false);
                    logger.warning("Exception in " + taskTracker.task, e);
                    if (null != exclusiveTaskTracker.get()) {
                        break;
                    }
                } catch (Throwable e) {
                    // task Failure and complete
                    taskGroupExecutionTracker.exception(e);
                    taskGroupExecutionTracker.completeTask(taskTracker.task, false);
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
                }
                // task call finished
                if (null != call) {
                    if (call.isDone()) {
                        // If it's exclusive, you need to end the work
                        taskGroupExecutionTracker.completeTask(taskTracker.task, true);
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

        private final Set<Long> closedTaskIds = ConcurrentHashMap.newKeySet();

        private final Set<Long> completedTaskIds = ConcurrentHashMap.newKeySet();

        // Cancellation may release the group while a connector is still inside close().
        private volatile boolean cancellationGraceExpired;

        // Never read a live connector's counters after releasing a timed-out task.
        private volatile boolean closeTimedOut;

        private final AtomicBoolean closeFailed = new AtomicBoolean(false);

        private final AtomicReference<String> closeFailureDetail = new AtomicReference<>();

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
                                boundCancelledClose();
                            }));
        }

        /**
         * Give cancelled writers time to flush their last counters, but never make the job's
         * terminal state depend on a connector returning from close. A task still executing user
         * work is not eligible for early completion.
         */
        private void boundCancelledClose() {
            if (future.isDone()) {
                return;
            }
            scheduleCloseCheck(
                    () -> {
                        cancellationGraceExpired = true;
                        for (Task task : taskGroup.getTasks()) {
                            if (closedTaskIds.contains(task.getTaskID())
                                    || task.hasEnteredClose()) {
                                finishStalledClose(task);
                            }
                        }
                    });
        }

        /** Cancel the pending check as soon as this execution reports its terminal state. */
        private void scheduleCloseCheck(Runnable check) {
            try {
                ScheduledFuture<?> timeout =
                        scheduledExecutorService.schedule(check, 5, TimeUnit.SECONDS);
                future.whenComplete((state, error) -> timeout.cancel(false));
            } catch (RejectedExecutionException shutdown) {
                logger.warning("Worker shutting down before the cancelled close check", shutdown);
            }
        }

        /** Only the winner may decrement the latch. Late close results cannot republish metrics. */
        private void finishStalledClose(Task task) {
            if (completedTaskIds.add(task.getTaskID())) {
                closeTimedOut = true;
                logger.warning(
                        "Cancelled task still closing, omitting terminal metrics for "
                                + taskGroup.getTaskGroupLocation()
                                + ", task "
                                + task.getTaskID());
                taskDone(task);
            }
        }

        /**
         * Records an exception that occurred during task execution. Uses compareAndSet to ensure
         * only the first exception is recorded.
         *
         * @param t the exception that occurred
         */
        void exception(Throwable t) {
            executionException.compareAndSet(null, t);
        }

        /**
         * Cancels tasks and background work owned by this tracker, regardless of active generation.
         */
        private void cancelAllTask() {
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
                currRunningTaskFuture.values().forEach(f -> f.cancel(true));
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
        ClassLoader getTaskClassLoader(long taskId) {
            ClassLoader classLoader = context != null ? context.getClassLoader(taskId) : null;
            if (classLoader != null) {
                return classLoader;
            }
            TaskGroupContext active = executionContexts.get(taskGroup.getTaskGroupLocation());
            return active != null ? active.getClassLoader(taskId) : null;
        }

        /**
         * Closes the task at most once before marking it completed so that all final metric updates
         * happen before the group snapshot is frozen.
         *
         * @param task exiting task
         * @param alreadyClosedInCall {@code true} when {@code task.call()} returned {@code
         *     ProgressState.DONE} and already invoked {@code close()} internally
         */
        void completeTask(Task task, boolean alreadyClosedInCall) {
            long taskId = task.getTaskID();
            boolean enteredInsideCall = alreadyClosedInCall || task.hasEnteredClose();
            if (enteredInsideCall) {
                closedTaskIds.add(taskId);
            } else if (closedTaskIds.add(taskId)) {
                // The task may have exited its call after the group cancellation deadline.
                if (cancellationGraceExpired) {
                    scheduleCloseCheck(() -> finishStalledClose(task));
                }
                try {
                    task.close();
                } catch (Throwable closeErr) {
                    closeFailed.set(true);
                    closeFailureDetail.compareAndSet(
                            null,
                            "task_close_failed:"
                                    + taskId
                                    + ":"
                                    + closeErr.getClass().getSimpleName());
                    logger.severe("Close task error for task " + taskId, closeErr);
                }
            } else {
                return;
            }
            String internalCloseFailure = task.getCloseFailureDetail();
            if (internalCloseFailure != null) {
                closeFailed.set(true);
                closeFailureDetail.compareAndSet(
                        null, "task_close_failed:" + taskId + ":" + internalCloseFailure);
            }
            if (!completedTaskIds.add(taskId)) {
                return;
            }
            taskDone(task);
        }

        void taskDone(Task task) {
            TaskGroupLocation taskGroupLocation = taskGroup.getTaskGroupLocation();
            logger.info(
                    String.format(
                            "taskDone, taskId = %d, taskGroup = %s",
                            task.getTaskID(), taskGroupLocation));
            Throwable ex = executionException.get();
            if (completionLatch.decrementAndGet() == 0) {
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
                String jobRunId = context.getJobRunId();
                int attemptSeq = context.getAttemptSeq();
                long executionId = context.getExecutionId();
                String memberUuid = context.getMemberUuid();
                TerminalMetricsSummary frozenSummary;
                synchronized (metricsLifecycleLock) {
                    context.getMetricsFrozen().set(true);
                    // Never invoke dynamic metric providers concurrently with a stuck close.
                    // The status reporter supports a missing sample independently of the status.
                    frozenSummary =
                            closeTimedOut
                                    ? null
                                    : freezeTerminalMetrics(
                                            taskGroup,
                                            jobRunId,
                                            attemptSeq,
                                            executionId,
                                            closeFailed.get(),
                                            closeFailureDetail.get());
                    finishExecution(taskGroupLocation);
                }
                deploymentClaimRegistry.markExited(
                        jobRunId, taskGroupLocation, attemptSeq, executionId);
                if (jobRunId == null) {
                    try {
                        updateMetricsContextInImap();
                    } catch (Throwable t) {
                        logger.severe("update metrics context in imap failed", t);
                    }
                }
                if (ex == null) {
                    logger.info(
                            String.format(
                                    "taskGroup %s complete with FINISHED", taskGroupLocation));
                    future.complete(
                            new TaskExecutionState(
                                    taskGroupLocation,
                                    ExecutionState.FINISHED,
                                    (String) null,
                                    jobRunId,
                                    attemptSeq,
                                    executionId,
                                    memberUuid,
                                    frozenSummary));
                    return;
                } else if (isCancel.get()) {
                    logger.info(
                            String.format(
                                    "taskGroup %s complete with CANCELED", taskGroupLocation));
                    future.complete(
                            new TaskExecutionState(
                                    taskGroupLocation,
                                    ExecutionState.CANCELED,
                                    (String) null,
                                    jobRunId,
                                    attemptSeq,
                                    executionId,
                                    memberUuid,
                                    frozenSummary));
                    return;
                } else {
                    logger.info(
                            String.format("taskGroup %s complete with FAILED", taskGroupLocation));
                    future.complete(
                            new TaskExecutionState(
                                    taskGroupLocation,
                                    ExecutionState.FAILED,
                                    ex,
                                    jobRunId,
                                    attemptSeq,
                                    executionId,
                                    memberUuid,
                                    frozenSummary));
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

        private void recycleClassLoader(
                TaskGroupLocation taskGroupLocation, TaskGroupContext context) {
            if (context == null) {
                return;
            }
            context.setClassLoaders(null);
            if (context.getJars() != null) {
                for (Collection<URL> jars : context.getJars().values()) {
                    classLoaderService.releaseClassLoader(taskGroupLocation.getJobId(), jars);
                }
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
            try {
                recycleClassLoader(taskGroupLocation, context);
            } catch (Throwable t) {
                logger.severe("recycle classloader failed", t);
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

    /**
     * A Runnable wrapper that sets a custom thread name before executing the task and restores the
     * original name afterward.
     */
    private final class TimerFlushThreadFactory implements ThreadFactory {
        private final AtomicInteger seq = new AtomicInteger();

        @Override
        public Thread newThread(@NonNull Runnable r) {
            return new Thread(
                    r,
                    String.format(
                            "hz.%s.seaTunnel.timer-flush-%d",
                            hzInstanceName, seq.getAndIncrement()));
        }
    }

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
