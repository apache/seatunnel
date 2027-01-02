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
import org.apache.seatunnel.api.tracing.MDCExecutorService;
import org.apache.seatunnel.api.tracing.MDCTracer;
import org.apache.seatunnel.common.utils.ExceptionUtils;
import org.apache.seatunnel.common.utils.StringFormatUtils;
import org.apache.seatunnel.common.utils.TemporaryClassLoaderContext;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.server.ThreadShareMode;
import org.apache.seatunnel.engine.common.exception.JobNotFoundException;
import org.apache.seatunnel.engine.common.exception.JobRestoreInProgressException;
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
import org.apache.seatunnel.engine.server.execution.WorkerJobTable;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;
import org.apache.seatunnel.engine.server.service.jar.ServerConnectorPackageClient;
import org.apache.seatunnel.engine.server.service.slot.SlotContext;
import org.apache.seatunnel.engine.server.service.slot.WrongTargetSlotException;
import org.apache.seatunnel.engine.server.task.AbstractTask;
import org.apache.seatunnel.engine.server.task.SeaTunnelTask;
import org.apache.seatunnel.engine.server.task.TaskGroupImmutableInformation;
import org.apache.seatunnel.engine.server.task.operation.NotifyTaskStatusOperation;
import org.apache.seatunnel.engine.server.task.operation.ReportMetricsOperation;
import org.apache.seatunnel.engine.server.telemetry.metrics.entity.ReportMetricsOperationStats;

import org.apache.commons.collections4.CollectionUtils;

import com.hazelcast.instance.impl.NodeState;
import com.hazelcast.internal.metrics.DynamicMetricsProvider;
import com.hazelcast.internal.metrics.MetricDescriptor;
import com.hazelcast.internal.metrics.MetricsCollectionContext;
import com.hazelcast.internal.metrics.MetricsRegistry;
import com.hazelcast.internal.serialization.Data;
import com.hazelcast.jet.impl.execution.init.CustomClassLoadedObject;
import com.hazelcast.logging.ILogger;
import com.hazelcast.spi.impl.NodeEngineImpl;
import com.hazelcast.spi.impl.operationservice.impl.InvocationFuture;
import lombok.NonNull;
import lombok.SneakyThrows;

import java.net.URL;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.LinkedBlockingDeque;
import java.util.concurrent.LinkedBlockingQueue;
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

import static com.hazelcast.jet.impl.util.ExceptionUtil.withTryCatch;
import static java.lang.Thread.currentThread;
import static java.util.Collections.emptyList;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static java.util.stream.Collectors.partitioningBy;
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

    private static final long COOPERATIVE_CALL_TIMEOUT_MS = 50L;
    private static final long TASK_STATUS_RETRY_DELAY_MS = TimeUnit.SECONDS.toMillis(1);

    /** The name of the Hazelcast instance this service runs on. */
    private final String hzInstanceName;

    /** The NodeEngine implementation for this Hazelcast node. */
    private final NodeEngineImpl nodeEngine;

    /** Shared engine context exposing state-store abstractions. */
    private final SeaTunnelEngineContext engineContext;

    /** Service for managing class loaders for connector jars. */
    private final ClassLoaderService classLoaderService;

    /** Shared by this worker's slot service and execution service. */
    private final WorkerJobTable jobTable;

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
     * Publish one fully initialized tracker per location. Workers and callbacks retain that tracker
     * even when a restore reuses the location. Finished contexts remain available to final
     * checkpoint and metrics queries without keeping the tracker or its timers reachable.
     */
    private final ConcurrentMap<TaskGroupLocation, TaskGroupExecutionTracker> activeExecutions =
            new ConcurrentHashMap<>();

    private final ConcurrentMap<TaskGroupLocation, TaskGroupContext> finishedExecutionContexts =
            new ConcurrentHashMap<>();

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
        this(
                classLoaderService,
                nodeEngine,
                engineContext,
                eventService,
                new WorkerJobTable(classLoaderService));
    }

    /** Use the worker's table for both direct and slot-bound deployments. */
    TaskExecutionService(
            ClassLoaderService classLoaderService,
            NodeEngineImpl nodeEngine,
            SeaTunnelEngineContext engineContext,
            EventService eventService,
            WorkerJobTable jobTable) {
        this.jobTable = jobTable;
        seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        this.hzInstanceName = nodeEngine.getHazelcastInstance().getName();
        this.nodeEngine = nodeEngine;
        this.engineContext = engineContext;
        this.classLoaderService = classLoaderService;
        this.logger = nodeEngine.getLoggingService().getLogger(TaskExecutionService.class);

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
        List<TaskGroupExecutionTracker> running;
        List<TaskGroupContext> finished;
        synchronized (this) {
            if (!isRunning) {
                return;
            }
            isRunning = false;
            jobTable.close();
            running = new ArrayList<>(activeExecutions.values());
            finished = new ArrayList<>(finishedExecutionContexts.values());
            finishedExecutionContexts.clear();
        }
        finished.forEach(TaskGroupContext::closeCheckpointAccess);
        running.forEach(tracker -> tracker.requestStop(ExecutionState.CANCELING, null));
        drainSharedTasks();
        executorService.shutdownNow();
        scheduledExecutorService.shutdown();
        timerFlushWorker.shutdown();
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
        TaskGroupExecutionTracker tracker = activeExecutions.get(taskGroupLocation);
        if (tracker != null) {
            return tracker.context;
        }
        TaskGroupContext taskGroupContext = finishedExecutionContexts.get(taskGroupLocation);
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
        return !activeExecutions.containsKey(taskGroupLocation)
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
        return activeExecution(taskGroupLocation).context;
    }

    private TaskGroupExecutionTracker activeExecution(TaskGroupLocation location) {
        TaskGroupExecutionTracker tracker = activeExecutions.get(location);
        if (tracker == null) {
            throw new TaskGroupContextNotFoundException(
                    String.format("task group %s not found.", location));
        }
        return tracker;
    }

    public ClassLoaderService getClassLoaderService() {
        return classLoaderService;
    }

    /**
     * Starts an already published execution. Each task is either handed to a worker or accounted
     * for here. A failure is reported through the original tracker, including after a partial
     * submission, so a running sibling keeps its resources until it exits.
     */
    private void startExecution(
            TaskGroupExecutionTracker tracker, List<Task> cooperative, List<Task> blocking) {
        submitThreadShareTask(tracker, cooperative);
        submitBlockingTask(tracker, blocking);
        if (tracker.executionCompletedExceptionally() && !cooperative.isEmpty()) {
            for (TaskTracker queued : threadShareTaskQueue) {
                if (queued.taskGroupExecutionTracker == tracker
                        && threadShareTaskQueue.remove(queued)) {
                    finishUnfinishedTask(queued, null);
                }
            }
        }
    }

    /** Initialize on the deploying thread. Only successfully initialized tasks reach the queue. */
    private void submitThreadShareTask(TaskGroupExecutionTracker tracker, List<Task> tasks) {
        for (Task task : tasks) {
            if (!isRunning || tracker.executionCompletedExceptionally()) {
                tracker.taskDone(task);
                continue;
            }
            TaskTracker work = new TaskTracker(task, tracker);
            try (TemporaryClassLoaderContext ignored =
                    TemporaryClassLoaderContext.of(
                            tracker.context.getClassLoader(task.getTaskID()))) {
                task.init();
            } catch (Throwable failure) {
                tracker.exception(failure);
                finishUnfinishedTask(work, failure);
                continue;
            }
            enqueueSharedTask(threadShareTaskQueue, work);
        }
    }

    /**
     * Shutdown can drain the queue between initialization (or a call) and enqueue. Removing the
     * exact item transfers responsibility back to the producer only if no consumer took it.
     */
    private void enqueueSharedTask(LinkedBlockingDeque<TaskTracker> queue, TaskTracker task) {
        try {
            queue.addLast(task);
        } catch (Throwable failure) {
            task.taskGroupExecutionTracker.exception(failure);
            finishUnfinishedTask(task, failure);
            return;
        }
        if ((!isRunning || task.taskGroupExecutionTracker.executionCompletedExceptionally())
                && queue.remove(task)) {
            finishUnfinishedTask(task, null);
        }
    }

    /** Called after admission stops. A worker already holding an item owns its completion. */
    private void drainSharedTasks() {
        TaskTracker task;
        while ((task = threadShareTaskQueue.pollFirst()) != null) {
            finishUnfinishedTask(task, null);
        }
    }

    /**
     * A rejected submission and a worker canceled before entry both owe a startup signal and a task
     * completion. Publish the accepted futures before waiting so shutdown can cancel pending
     * workers even if the executor never starts them.
     */
    private void submitBlockingTask(TaskGroupExecutionTracker tracker, List<Task> tasks) {
        if (tasks.isEmpty()) {
            return;
        }
        MDCExecutorService executor = MDCTracer.tracing(executorService);
        CountDownLatch started = new CountDownLatch(tasks.size());
        List<Future<?>> accepted = new ArrayList<>(tasks.size());
        String name = "BlockingWorker-" + tracker.taskGroup.getTaskGroupLocation();
        for (Task task : tasks) {
            if (!isRunning || tracker.executionCompletedExceptionally()) {
                started.countDown();
                tracker.taskDone(task);
                continue;
            }
            BlockingWorker worker = new BlockingWorker(new TaskTracker(task, tracker), started);
            FutureTask<Void> future = worker.asFuture(name);
            try {
                executor.execute(future);
                accepted.add(future);
            } catch (Throwable failure) {
                tracker.exception(failure);
                future.cancel(false);
            }
        }
        tracker.blockingFutures = accepted;
        if (!isRunning || tracker.executionCompletedExceptionally()) {
            tracker.interruptWorkers();
        }
        try {
            started.await();
        } catch (InterruptedException interrupted) {
            tracker.exception(interrupted);
            tracker.interruptWorkers();
            Thread.currentThread().interrupt();
        }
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

    /** Shared worker-local registry. Direct deployments also participate in its lifetime. */
    public WorkerJobTable getJobTable() {
        return jobTable;
    }

    /** Direct deployment when the caller has no slot. */
    public TaskDeployState deployTask(@NonNull TaskGroupImmutableInformation info) {
        return deployTask(info, null);
    }

    /** Keep the allocation selected by the remote operation through final publication. */
    public TaskDeployState deployTask(@NonNull Data data, SlotContext slot) {
        TaskGroupImmutableInformation info = nodeEngine.getSerializationService().toObject(data);
        return deployTask(info, slot);
    }

    /**
     * Retain the job before resolving any connector. A restored master can present a new execution
     * ID for an active group on the same allocation. Keep the original tracker.
     */
    public TaskDeployState deployTask(
            @NonNull TaskGroupImmutableInformation info, SlotContext slot) {
        TaskGroupLocation location = info.getTaskGroupLocation();
        try {
            if (info.getJobId() != location.getJobId()) {
                throw new IllegalArgumentException("Deployment job does not match " + location);
            }
            if (currentExecution(location, slot) != null) {
                return TaskDeployState.success();
            }
            WorkerJobTable.Deployment deployment;
            if (slot == null) {
                deployment = jobTable.beginDeployment(info.getJobId());
            } else {
                deployment = jobTable.beginDeployment(slot.getJobSlot());
            }
            TaskGroupContext context;
            try {
                context = deserializeTasks(info, deployment);
            } catch (Throwable failure) {
                try {
                    deployment.close();
                } catch (Throwable cleanup) {
                    if (cleanup != failure) {
                        failure.addSuppressed(cleanup);
                    }
                }
                throw failure;
            }
            deployLocalTask(context, slot);
            return TaskDeployState.success();
        } catch (Throwable failure) {
            logger.severe("Failed to deploy " + location, failure);
            return TaskDeployState.failed(failure);
        }
    }

    /** A retry may reuse only a tracker from the allocation that admitted this request. */
    private TaskGroupExecutionTracker currentExecution(
            TaskGroupLocation location, SlotContext slot) {
        if (slot != null) {
            slot.ensureValid(location.getJobId());
        }
        TaskGroupExecutionTracker active = activeExecutions.get(location);
        if (active != null) {
            active.checkAllocation(slot);
        }
        return active;
    }

    /** Resolve jars in task order. Each acquisition is recorded before deserialization can fail. */
    private TaskGroupContext deserializeTasks(
            TaskGroupImmutableInformation info, WorkerJobTable.Deployment deployment)
            throws Exception {
        ConcurrentHashMap<Long, ClassLoader> loaders = new ConcurrentHashMap<>();
        ConcurrentHashMap<Long, Collection<URL>> taskJars = new ConcurrentHashMap<>();
        List<Task> tasks = new ArrayList<>();
        List<Data> data = info.getTasksData();
        for (int i = 0; i < data.size(); i++) {
            Set<ConnectorJarIdentifier> identifiers = info.getConnectorJarIdentifiers().get(i);
            Collection<URL> jars;
            if (CollectionUtils.isNotEmpty(identifiers)) {
                jars = serverConnectorPackageClient.getConnectorJarFromLocal(identifiers);
            } else {
                jars = info.getJars().get(i);
            }
            if (jars == null) {
                jars = emptyList();
            }
            List<URL> classpath = new ArrayList<>(jars);
            ClassLoader loader = deployment.getOrResolveClassLoader(classpath);
            Task task;
            if (classpath.isEmpty()) {
                task = nodeEngine.getSerializationService().toObject(data.get(i));
            } else {
                task =
                        CustomClassLoadedObject.deserializeWithCustomClassLoader(
                                nodeEngine.getSerializationService(), loader, data.get(i));
            }
            tasks.add(task);
            loaders.put(task.getTaskID(), loader);
            taskJars.put(task.getTaskID(), classpath);
        }
        TaskGroup group =
                TaskGroupUtils.createTaskGroup(
                        info.getTaskGroupType(),
                        info.getTaskGroupLocation(),
                        info.getTaskGroupName(),
                        tasks);
        return new TaskGroupContext(info.getExecutionId(), group, loaders, taskJars, deployment);
    }

    /**
     * Preparation owns the context until publication. Preserve the asynchronous failure report for
     * initialization errors, but never report a stale slot as a failed replacement.
     */
    PassiveCompletableFuture<TaskExecutionState> deployLocalTask(
            TaskGroupContext context, SlotContext slot) {
        TaskGroup group = context.getTaskGroup();
        TaskGroupLocation location = group.getTaskGroupLocation();
        CompletableFuture<TaskExecutionState> result = new CompletableFuture<>();
        TaskGroupExecutionTracker tracker;
        Map<Boolean, List<Task>> tasks;
        try {
            tasks = prepareExecution(group);
            tracker = new TaskGroupExecutionTracker(context, result, slot);
            TaskGroupExecutionTracker existing = publishExecution(location, tracker, slot);
            if (existing != null) {
                context.releaseResources();
                return new PassiveCompletableFuture<>(existing.future);
            }
        } catch (WrongTargetSlotException stale) {
            context.releaseResources();
            throw stale;
        } catch (Throwable failure) {
            context.releaseResources();
            // Preparation runs outside the slot lock. A retry may already have taken over.
            TaskGroupExecutionTracker existing = currentExecution(location, slot);
            if (existing != null) {
                return new PassiveCompletableFuture<>(existing.future);
            }
            reportCompletion(location, result);
            result.completeExceptionally(failure);
            return new PassiveCompletableFuture<>(result);
        }
        // Until startup this tracker cannot finish. Retire only the previous execution and let
        // its already admitted checkpoint callbacks return their own references.
        notifyCleanTaskGroupContext(location);
        reportCompletion(location, result);
        startExecution(tracker, tasks.get(true), tasks.get(false));
        return new PassiveCompletableFuture<>(result);
    }

    /** No connector code runs under a slot or registry lock. */
    private Map<Boolean, List<Task>> prepareExecution(TaskGroup group) {
        group.init();
        Map<Long, TaskExecutionContext> contexts = new ConcurrentHashMap<>();
        ThreadShareMode mode = seaTunnelConfig.getEngineConfig().getTaskExecutionThreadShareMode();
        for (Task task : group.getTasks()) {
            TaskExecutionContext execution =
                    new TaskExecutionContext(task, nodeEngine, engineContext, this);
            task.setTaskExecutionContext(execution);
            contexts.put(task.getTaskID(), execution);
        }
        group.setTasksContext(contexts);
        return group.getTasks().stream()
                .collect(
                        partitioningBy(
                                task ->
                                        mode == ThreadShareMode.ALL
                                                || (mode == ThreadShareMode.PART
                                                        && task.isThreadsShare())));
    }

    /** Serialize the final check with slot release/reset and with service shutdown. */
    private TaskGroupExecutionTracker publishExecution(
            TaskGroupLocation location, TaskGroupExecutionTracker tracker, SlotContext slot) {
        if (slot == null) {
            return publishIfRunning(location, tracker, null);
        }
        synchronized (slot) {
            slot.ensureValid(location.getJobId());
            return publishIfRunning(location, tracker, slot);
        }
    }

    private synchronized TaskGroupExecutionTracker publishIfRunning(
            TaskGroupLocation location, TaskGroupExecutionTracker tracker, SlotContext slot) {
        if (!isRunning) {
            throw new WrongTargetSlotException("Worker is shutting down");
        }
        TaskGroupExecutionTracker existing = activeExecutions.putIfAbsent(location, tracker);
        if (existing != null) {
            existing.checkAllocation(slot);
        }
        return existing;
    }

    /** Route both initialization failures and worker completion through the same notification. */
    private void reportCompletion(
            TaskGroupLocation location, CompletableFuture<TaskExecutionState> result) {
        result.whenCompleteAsync(
                withTryCatch(
                        logger,
                        (state, failure) -> {
                            if (failure != null) {
                                logger.severe(
                                        "Task "
                                                + location
                                                + " complete with error "
                                                + ExceptionUtils.getMessage(failure));
                            }
                            if (state == null) {
                                state =
                                        new TaskExecutionState(
                                                location, ExecutionState.FAILED, failure);
                            }
                            logger.info(
                                    "Task "
                                            + location
                                            + " complete with state "
                                            + state.getExecutionState());
                            notifyTaskStatusToMaster(location, state);
                        }),
                MDCTracer.tracing(executorService));
    }

    /**
     * Notifies the master node of the task execution state. This method retries indefinitely until
     * successful or the service is shutdown.
     *
     * @param taskGroupLocation the location of the task group
     * @param taskExecutionState the execution state to report
     */
    void notifyTaskStatusToMaster(
            TaskGroupLocation taskGroupLocation, TaskExecutionState taskExecutionState) {
        while (isRunning) {
            InvocationFuture<Object> invoke =
                    nodeEngine
                            .getOperationService()
                            .createInvocationBuilder(
                                    SeaTunnelServer.SERVICE_NAME,
                                    new NotifyTaskStatusOperation(
                                            taskGroupLocation, taskExecutionState),
                                    nodeEngine.getMasterAddress())
                            .invoke();
            try {
                invoke.get();
                return;
            } catch (InterruptedException e) {
                logger.severe("send notify task status failed", e);
            } catch (JobNotFoundException e) {
                logger.warning("send notify task status failed because can't find job", e);
                return;
            } catch (JobRestoreInProgressException e) {
                logger.info(ExceptionUtils.getMessage(e));
                logger.info(taskStatusRetryMessage(taskGroupLocation));
                waitBeforeTaskStatusRetry();
            } catch (ExecutionException e) {
                if (e.getCause() instanceof JobNotFoundException) {
                    logger.warning("send notify task status failed because can't find job", e);
                    return;
                }
                logger.warning(ExceptionUtils.getMessage(e));
                logger.warning(taskStatusRetryMessage(taskGroupLocation));
                waitBeforeTaskStatusRetry();
            }
        }
    }

    private String taskStatusRetryMessage(TaskGroupLocation location) {
        return String.format(
                "notify the job of the task(%s) status failed, retry in %s millis",
                location, TASK_STATUS_RETRY_DELAY_MS);
    }

    private void waitBeforeTaskStatusRetry() {
        try {
            Thread.sleep(TASK_STATUS_RETRY_DELAY_MS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            logger.severe(e);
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
        TaskGroupExecutionTracker tracker = activeExecutions.get(taskGroupLocation);
        if (tracker != null) {
            tracker.requestStop(ExecutionState.CANCELING, null);
        } else {
            logger.warning(String.format("Task group %s is no longer active", taskGroupLocation));
        }
    }

    /** Resolve the active deployment once for callers that only have a location. */
    public void asyncExecuteFunction(TaskGroupLocation taskGroupLocation, Runnable task) {
        activeExecution(taskGroupLocation).submitCallback(task);
    }

    /**
     * Submit work only to the deployment from which the caller obtained the task. A restore can
     * reuse the location between lookup and submission.
     *
     * @throws TaskGroupContextNotFoundException if that deployment has stopped accepting work
     */
    public void asyncExecuteFunction(TaskGroupContext context, Runnable task) {
        TaskGroupLocation location = context.getTaskGroup().getTaskGroupLocation();
        TaskGroupExecutionTracker tracker = activeExecution(location);
        if (tracker.context != context) {
            throw new TaskGroupContextNotFoundException(
                    String.format(
                            "Task group %s execution %s is no longer active.",
                            location, context.getExecutionId()));
        }
        tracker.submitCallback(task);
    }

    /**
     * Notifies the service to clean up the execution context for a finished task group. This is
     * called when the task group context is no longer needed.
     *
     * @param taskGroupLocation the task group location to clean up
     */
    public void notifyCleanTaskGroupContext(TaskGroupLocation taskGroupLocation) {
        TaskGroupContext context = finishedExecutionContexts.remove(taskGroupLocation);
        if (context != null) {
            context.closeCheckpointAccess();
        }
    }

    private Map<TaskGroupLocation, TaskGroupContext> metricsContexts() {
        Map<TaskGroupLocation, TaskGroupContext> contexts =
                new HashMap<>(finishedExecutionContexts);
        activeExecutions.forEach((location, tracker) -> contexts.put(location, tracker.context));
        return contexts;
    }

    @Override
    public void provideDynamicMetrics(
            MetricDescriptor descriptor, MetricsCollectionContext context) {
        try {
            MetricDescriptor service =
                    descriptor.copy().withTag(MetricTags.SERVICE, getClass().getSimpleName());
            metricsContexts()
                    .forEach(
                            (location, group) ->
                                    provideGroupMetrics(service, context, location, group));
        } catch (Throwable t) {
            logger.warning("Dynamic metric collection failed", t);
            throw t;
        }
    }

    private void provideGroupMetrics(
            MetricDescriptor service,
            MetricsCollectionContext metrics,
            TaskGroupLocation location,
            TaskGroupContext group) {
        MetricDescriptor groupDescriptor =
                service.copy()
                        .withTag(TASK_GROUP_LOCATION, location.toString())
                        .withTag(JOB_ID, String.valueOf(location.getJobId()))
                        .withTag(PIPELINE_ID, String.valueOf(location.getPipelineId()))
                        .withTag(TASK_GROUP_ID, String.valueOf(location.getTaskGroupId()));
        for (Task task : group.getTaskGroup().getTasks()) {
            MetricDescriptor descriptor =
                    groupDescriptor.copy().withTag(TASK_ID, String.valueOf(task.getTaskID()));
            task.provideDynamicMetrics(descriptor, metrics);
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

    private HashMap<TaskLocation, SeaTunnelMetricsContext> collectLocalMetricsMap() {
        HashMap<TaskLocation, SeaTunnelMetricsContext> localMap = new HashMap<>();
        for (TaskGroupContext group : metricsContexts().values()) {
            collectGroupMetrics(group, localMap);
        }
        return localMap;
    }

    private void collectGroupMetrics(
            TaskGroupContext group, Map<TaskLocation, SeaTunnelMetricsContext> localMap) {
        for (Task task : group.getTaskGroup().getTasks()) {
            if (!(task instanceof SeaTunnelTask)) {
                continue;
            }
            SeaTunnelTask seaTunnelTask = (SeaTunnelTask) task;
            SeaTunnelMetricsContext metrics = seaTunnelTask.getMetricsContext();
            if (metrics != null) {
                localMap.put(seaTunnelTask.getTaskLocation(), metrics);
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
     * @param intervalMs flush interval in milliseconds, must be {@code > 0}
     * @return scheduled future for later cancellation
     * @throws IllegalArgumentException if {@code intervalMs <= 0}
     */
    public ScheduledFuture<?> registerTimerFlushTask(
            TaskLocation taskLocation, Runnable callback, long intervalMs) {
        return registerTimerFlushTask(taskLocation, null, callback, intervalMs);
    }

    /** Reject late registration by a source from a previous deployment at the same location. */
    public ScheduledFuture<?> registerTimerFlushTask(
            TaskLocation taskLocation, Task owner, Runnable callback, long intervalMs) {
        if (intervalMs <= 0) {
            throw new IllegalArgumentException("intervalMs must be positive, got: " + intervalMs);
        }
        TaskGroupExecutionTracker tracker = activeExecution(taskLocation.getTaskGroupLocation());
        if (owner != null && tracker.taskGroup.getTask(taskLocation.getTaskID()) != owner) {
            throw new TaskGroupContextNotFoundException(
                    String.format("Source task %s is no longer active.", taskLocation));
        }
        return tracker.registerTimer(taskLocation, callback, intervalMs);
    }

    /** Close the current timer for callers that only have a location. */
    public void closeTimerFlushTask(TaskLocation taskLocation) {
        closeTimerFlushTask(taskLocation, null);
    }

    /**
     * Only remove the timer the source actually registered, even after a replacement or restore.
     */
    public void closeTimerFlushTask(TaskLocation taskLocation, ScheduledFuture<?> expected) {
        TaskGroupExecutionTracker tracker =
                activeExecutions.get(taskLocation.getTaskGroupLocation());
        if (tracker != null) {
            tracker.closeTimer(taskLocation, expected);
        }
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

    /** Report completion before a potentially blocking connector close, keeping its loader. */
    private void finishUnfinishedTask(TaskTracker work, Throwable failure) {
        TaskGroupExecutionTracker group = work.taskGroupExecutionTracker;
        group.context.retainResources(1);
        try {
            group.taskDone(work.task);
            try (TemporaryClassLoaderContext ignored =
                    TemporaryClassLoaderContext.of(
                            group.context.getClassLoader(work.task.getTaskID()))) {
                work.task.close();
            } catch (Throwable closeFailure) {
                if (failure != null && closeFailure != failure) {
                    failure.addSuppressed(closeFailure);
                }
                logger.warning(
                        "Closing unfinished task " + work.task.getTaskID() + " failed",
                        closeFailure);
            }
        } finally {
            group.context.releaseResources();
        }
    }

    /**
     * Worker that executes blocking tasks in a dedicated thread. Each BlockingWorker runs a single
     * task to completion, suitable for I/O-bound operations that may block.
     */
    private final class BlockingWorker implements Runnable {

        private final TaskTracker tracker;
        private final CountDownLatch startedLatch;
        private final AtomicBoolean claimed = new AtomicBoolean();

        private BlockingWorker(TaskTracker tracker, CountDownLatch startedLatch) {
            this.tracker = tracker;
            this.startedLatch = startedLatch;
        }

        /**
         * A canceled future can finish while its runnable is still executing. Only cancellation
         * that wins before worker entry may retire the task on the caller's thread.
         */
        private FutureTask<Void> asFuture(String name) {
            return new FutureTask<Void>(new NamedTaskWrapper(this, name), null) {
                @Override
                protected void done() {
                    if (claimed.compareAndSet(false, true)) {
                        startedLatch.countDown();
                        tracker.taskGroupExecutionTracker.taskDone(tracker.task);
                    }
                }
            };
        }

        /**
         * Executes the blocking task in a dedicated thread. The task runs to completion (or
         * failure/cancellation) without preemption.
         *
         * <p>Execution flow:
         *
         * <ol>
         *   <li>Claim the worker's startup signal and completion
         *   <li>Set up the class loader for the task
         *   <li>Initialize the task via {@link Task#init()}
         *   <li>Execute the task repeatedly via {@link Task#call()} until done
         *   <li>Handle interrupts and exceptions, notifying the execution tracker
         *   <li>Clean up by calling {@link Task#close()} if not completed
         * </ol>
         */
        @Override
        public void run() {
            if (!claimed.compareAndSet(false, true)) {
                return;
            }
            startedLatch.countDown();
            TaskExecutionService.TaskGroupExecutionTracker taskGroupExecutionTracker =
                    tracker.taskGroupExecutionTracker;
            final Task t = tracker.task;
            ProgressState result = null;
            try (TemporaryClassLoaderContext ignored =
                    TemporaryClassLoaderContext.of(
                            taskGroupExecutionTracker.context.getClassLoader(t.getTaskID()))) {
                // A stop can arrive after the worker claims the task and before init.
                if (!isRunning || taskGroupExecutionTracker.executionCompletedExceptionally()) {
                    result = ProgressState.WAS_ALREADY_DONE;
                    return;
                }
                t.init();
                while (isRunning && !taskGroupExecutionTracker.executionCompletedExceptionally()) {
                    result = t.call();
                    if (result.isDone()) {
                        break;
                    }
                }
            } catch (InterruptedException e) {
                logger.warning(String.format("Interrupted task %d - %s", t.getTaskID(), t));
                if (!taskGroupExecutionTracker.executionCompletedExceptionally()) {
                    taskGroupExecutionTracker.exception(e);
                }
            } catch (Throwable e) {
                if (taskGroupExecutionTracker.state == ExecutionState.CANCELING) {
                    logger.warning(String.format("Interrupted task %d - %s", t.getTaskID(), t));
                } else {
                    logger.warning("Exception in " + t, e);
                }
                taskGroupExecutionTracker.exception(e);
            } finally {
                if (result != null && result.isDone()) {
                    taskGroupExecutionTracker.taskDone(t);
                } else {
                    finishUnfinishedTask(tracker, null);
                }
            }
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
            this.timer =
                    new TaskCallTimer(COOPERATIVE_CALL_TIMEOUT_MS, keep, runBusWorkSupplier, this);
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
            // A promoted worker still owns its exclusive task when shutdown stops the queue.
            while (keep.get()) {
                TaskTracker next = exclusiveTaskTracker.get();
                if (next == null) {
                    next = takeSharedTask();
                }
                if (next == null) {
                    return;
                }
                boolean done = runTask(next);
                // Deregistration has completed, so the previous group cannot interrupt us
                // again. An already populated deque may return its next task without waiting
                // or clearing the flag. Keep worker cancellation and shutdown interrupts intact.
                if (myThread.isInterrupted() && isRunning && !thisTaskFuture.isCancelled()) {
                    Thread.interrupted();
                }
                if (done) {
                    next.taskGroupExecutionTracker.taskDone(next.task);
                } else if (!isRunning
                        || next.taskGroupExecutionTracker.executionCompletedExceptionally()) {
                    // A connector close can block just like a call. Let the watchdog replace
                    // this worker before the remaining queue stalls behind it.
                    if (isRunning && exclusiveTaskTracker.get() == null) {
                        timer.timerStart(next);
                    }
                    try {
                        finishUnfinishedTask(next, null);
                    } finally {
                        timer.timerStop();
                    }
                } else {
                    if (exclusiveTaskTracker.get() == null) {
                        enqueueSharedTask(taskQueue, next);
                    }
                    continue;
                }
                if (exclusiveTaskTracker.get() != null) {
                    return;
                }
            }
        }

        private TaskTracker takeSharedTask() {
            while (isRunning && keep.get()) {
                try {
                    return taskQueue.takeFirst();
                } catch (InterruptedException e) {
                    // A canceled task may restore the interrupt flag. Only cancellation of the
                    // worker itself or service shutdown should retire this shared worker.
                    if (thisTaskFuture.isCancelled()) {
                        break;
                    }
                }
            }
            return null;
        }

        /** Run a single cooperative call. Deregister before reporting completion or requeuing. */
        private boolean runTask(TaskTracker tracker) {
            TaskGroupExecutionTracker group = tracker.taskGroupExecutionTracker;
            Long taskId = tracker.task.getTaskID();
            if (!isRunning || !group.enterCooperativeCall(taskId, myThread)) {
                return false;
            }
            ClassLoader workerLoader = myThread.getContextClassLoader();
            try {
                if (exclusiveTaskTracker.get() == null) {
                    timer.timerStart(tracker);
                }
                myThread.setContextClassLoader(group.context.getClassLoader(taskId));
                return tracker.task.call().isDone();
            } catch (Throwable failure) {
                group.exception(failure);
                logger.warning("Exception in " + tracker.task, failure);
                return false;
            } finally {
                timer.timerStop();
                group.cooperativeThreads.remove(taskId, myThread);
                // An idle shared worker can outlive every deployment it served.
                myThread.setContextClassLoader(workerLoader);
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
     * Owns a single deployment. The tracker monitor serializes callback entry, timer ownership and
     * the transition out of RUNNING. Never hold it across executor submission, connector code,
     * future completion or classloader release. The normal task call loop takes no such lock.
     */
    public final class TaskGroupExecutionTracker {

        // All transitions happen under the tracker monitor. Workers only read this volatile
        // field in their call loop. The last task freezes the terminal outcome under the same
        // monitor that closes callback admission on cancellation or failure.
        private volatile ExecutionState state = ExecutionState.RUNNING;
        private int remainingTasks;
        private Throwable failure;
        private final Map<TaskLocation, FlushTimer> timers = new HashMap<>();

        private final SlotContext allocation;
        private final boolean receivesFinalCheckpoint;
        private final TaskGroup taskGroup;
        final CompletableFuture<TaskExecutionState> future;
        volatile List<Future<?>> blockingFutures = emptyList();

        // A shared worker's future belongs to its whole loop. Only the current call belongs
        // to this deployment, so cancellation targets the registered thread for that call.
        private final ConcurrentMap<Long, Thread> cooperativeThreads = new ConcurrentHashMap<>();

        /** The concrete deployment whose tasks and resources are tracked by this instance. */
        private final TaskGroupContext context;

        TaskGroupExecutionTracker(
                @NonNull TaskGroupContext context,
                @NonNull CompletableFuture<TaskExecutionState> future) {
            this(context, future, null);
        }

        private TaskGroupExecutionTracker(
                TaskGroupContext context,
                CompletableFuture<TaskExecutionState> future,
                SlotContext allocation) {
            this.allocation = allocation;
            this.future = future;
            this.context = context;
            this.taskGroup = context.getTaskGroup();
            this.remainingTasks = taskGroup.getTasks().size();
            this.receivesFinalCheckpoint =
                    taskGroup.getTasks().stream().anyMatch(AbstractTask.class::isInstance);
        }

        /** A new allocation at the same location cannot claim an earlier tracker. */
        private void checkAllocation(SlotContext slot) {
            if (slot != null && slot != allocation) {
                throw new WrongTargetSlotException(
                        "Task group is active on a different allocation");
            }
        }

        /** Record the first failure and immediately stop admission, including during startup. */
        void exception(Throwable t) {
            requestStop(ExecutionState.FAILING, t);
        }

        private boolean acceptsCallbacks() {
            return isRunning && state == ExecutionState.RUNNING;
        }

        private void requireActive() {
            if (!acceptsCallbacks()) {
                throw new TaskGroupContextNotFoundException(
                        String.format(
                                "Task group %s execution %s is stopping.",
                                taskGroup.getTaskGroupLocation(), context.getExecutionId()));
            }
        }

        private void submitCallback(Runnable callback) {
            synchronized (this) {
                requireActive();
            }
            // No per-callback future is needed. The worker checks admission again even if
            // shutdown raced with execute(), and rejected submissions never acquire a reference.
            MDCTracer.tracing(executorService).execute(() -> runAsyncCallback(callback));
        }

        private void runAsyncCallback(Runnable callback) {
            try {
                runCallback(callback, null);
            } catch (Throwable t) {
                logger.warning(
                        "Async callback failed for task group execution "
                                + context.getExecutionId(),
                        t);
            }
        }

        /**
         * Admission happens on the worker. A queued callback owns no resources and becomes a no-op
         * if cancellation, completion or timer replacement wins the race. After admission the
         * callback can finish without delaying the group's terminal state.
         */
        private void runCallback(Runnable callback, FlushTimer timer) {
            if (!tryEnterCallback(timer)) {
                return;
            }
            try {
                callback.run();
            } finally {
                context.releaseResources();
            }
        }

        private synchronized boolean tryEnterCallback(FlushTimer timer) {
            if (!acceptsCallbacks()) {
                return false;
            }
            if (timer != null && timers.get(timer.location) != timer) {
                return false;
            }
            context.retainResources(1);
            return true;
        }

        /** A registration has an identity even while the scheduler has yet to return its future. */
        private final class FlushTimer {
            final TaskLocation location;
            // Published under the tracker monitor. Once detached from the map the handle
            // cannot change, so cancellation can safely run outside the monitor.
            ScheduledFuture<?> scheduled;

            FlushTimer(TaskLocation location) {
                this.location = location;
            }

            void cancel() {
                if (scheduled != null) {
                    scheduled.cancel(false);
                }
            }
        }

        private ScheduledFuture<?> registerTimer(
                TaskLocation location, Runnable callback, long intervalMs) {
            FlushTimer timer = new FlushTimer(location);
            FlushTimer previous;
            synchronized (this) {
                requireActive();
                previous = timers.put(location, timer);
            }
            if (previous != null) {
                previous.cancel();
            }

            ScheduledFuture<?> scheduled;
            try {
                Runnable tick =
                        new NamedTaskWrapper(
                                () -> runCallback(callback, timer), "TimerFlush-" + location);
                scheduled =
                        MDCTracer.tracing(timerFlushWorker)
                                .scheduleWithFixedDelay(
                                        tick, intervalMs, intervalMs, TimeUnit.MILLISECONDS);
            } catch (RuntimeException | Error e) {
                synchronized (this) {
                    timers.remove(location, timer);
                }
                throw e;
            }
            synchronized (this) {
                if (timers.get(location) == timer && acceptsCallbacks()) {
                    timer.scheduled = scheduled;
                    return scheduled;
                }
                timers.remove(location, timer);
            }
            // Close, replacement or shutdown won while the scheduler was accepting the timer.
            scheduled.cancel(false);
            return scheduled;
        }

        private void closeTimer(TaskLocation location, ScheduledFuture<?> expected) {
            FlushTimer timer;
            synchronized (this) {
                timer = timers.get(location);
                if (timer == null || (expected != null && timer.scheduled != expected)) {
                    return;
                }
                timers.remove(location);
            }
            timer.cancel();
        }

        private void cancelTimers() {
            List<FlushTimer> owned;
            synchronized (this) {
                if (timers.isEmpty()) {
                    return;
                }
                owned = new ArrayList<>(timers.values());
                timers.clear();
            }
            owned.forEach(FlushTimer::cancel);
        }

        /**
         * Stop admitting callbacks and reserve references for every cancellation hook in the same
         * transition. A concurrent last worker may now finish without racing those hooks.
         */
        private void requestStop(ExecutionState requested, Throwable cause) {
            Collection<Task> tasks = taskGroup.getTasks();
            boolean interrupt;
            synchronized (this) {
                // Preserve cancellation precedence until the last worker fixes the outcome.
                if (state == ExecutionState.FAILING && requested == ExecutionState.CANCELING) {
                    state = requested;
                    return;
                }
                if (state != ExecutionState.RUNNING) {
                    return;
                }
                failure = cause;
                state = requested;
                context.retainResources(tasks.size());
                // A failing worker is about to return. Avoid interrupting its own final report.
                interrupt = requested == ExecutionState.CANCELING || remainingTasks > 1;
            }
            cancelTimers();
            ExecutorService executor = MDCTracer.tracing(executorService);
            for (Task task : tasks) {
                submitCancellation(executor, task);
            }
            if (interrupt) {
                interruptWorkers();
            }
        }

        private void submitCancellation(ExecutorService executor, Task task) {
            try {
                executor.execute(() -> cancelTask(task));
            } catch (RuntimeException | Error e) {
                // Rejection or a failure to start the thread leaves this hook without an owner.
                context.releaseResources();
                logger.warning(
                        "Submitting cancellation for task " + task.getTaskID() + " failed", e);
            }
        }

        private void cancelTask(Task task) {
            try (TemporaryClassLoaderContext ignored =
                    TemporaryClassLoaderContext.of(context.getClassLoader(task.getTaskID()))) {
                task.cancel();
            } catch (Throwable t) {
                logger.warning(
                        "Cancel external resources for task " + task.getTaskID() + " failed", t);
            } finally {
                context.releaseResources();
            }
        }

        /**
         * Publish the call before reading the state. Either the stopping tracker observes the
         * thread, or the worker observes the stop and skips the call. The task itself runs outside
         * both the tracker monitor and the map update.
         */
        private boolean enterCooperativeCall(Long taskId, Thread worker) {
            cooperativeThreads.put(taskId, worker);
            if (state == ExecutionState.RUNNING) {
                return true;
            }
            cooperativeThreads.remove(taskId, worker);
            return false;
        }

        // Publishing the accepted batch replays early cancellation without resubmitting hooks.
        // Each future accounts for cancellation before entry as well as a running worker.
        private void interruptWorkers() {
            blockingFutures.forEach(f -> f.cancel(true));
            for (Long taskId : cooperativeThreads.keySet()) {
                // Serialize interrupt with deregistration for this task. A delayed cancellation
                // cannot interrupt a different task after the shared thread has moved on.
                cooperativeThreads.computeIfPresent(
                        taskId,
                        (id, worker) -> {
                            worker.interrupt();
                            return null;
                        });
            }
        }

        /** Finish exactly once, independently of callbacks still using this deployment. */
        void taskDone(Task task) {
            TaskGroupLocation location = taskGroup.getTaskGroupLocation();
            logger.info(
                    String.format(
                            "taskDone, taskId = %d, taskGroup = %s", task.getTaskID(), location));
            if (!completeLastTask()) {
                return;
            }
            cancelTimers();
            // Keep the final checkpoint target available before removing the live tracker.
            TaskGroupContext previous = null;
            synchronized (TaskExecutionService.this) {
                if (activeExecutions.get(location) == this) {
                    if (isRunning) {
                        if (state == ExecutionState.FINISHED && receivesFinalCheckpoint) {
                            context.retainForCheckpoint();
                        }
                        previous = finishedExecutionContexts.put(location, context);
                    }
                    activeExecutions.remove(location, this);
                }
            }
            if (previous != null) {
                previous.closeCheckpointAccess();
            }
            context.releaseResources();
            try {
                updateMetricsContextInImap();
            } catch (Throwable t) {
                logger.severe("update metrics context in imap failed", t);
            }

            logger.info(String.format("taskGroup %s complete with %s", location, state));
            if (state == ExecutionState.FAILED) {
                future.complete(new TaskExecutionState(location, state, failure));
            } else {
                future.complete(new TaskExecutionState(location, state));
            }
        }

        /** The last task decides the result. Later cancellations cannot change that result. */
        private synchronized boolean completeLastTask() {
            remainingTasks--;
            if (remainingTasks != 0) {
                return false;
            }
            if (state == ExecutionState.CANCELING) {
                state = ExecutionState.CANCELED;
            } else if (state == ExecutionState.FAILING) {
                state = ExecutionState.FAILED;
            } else {
                state = ExecutionState.FINISHED;
            }
            return true;
        }

        boolean executionCompletedExceptionally() {
            ExecutionState current = state;
            return current != ExecutionState.RUNNING && current != ExecutionState.FINISHED;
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
