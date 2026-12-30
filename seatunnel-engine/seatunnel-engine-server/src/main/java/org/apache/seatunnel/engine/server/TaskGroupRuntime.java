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

import org.apache.seatunnel.api.tracing.MDCScheduledExecutorService;
import org.apache.seatunnel.api.tracing.MDCTracer;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.server.ThreadShareMode;
import org.apache.seatunnel.engine.core.classloader.ClassLoaderService;
import org.apache.seatunnel.engine.server.TaskExecutionService.NamedTaskWrapper;
import org.apache.seatunnel.engine.server.TaskExecutionService.TaskGroupExecutionTracker;
import org.apache.seatunnel.engine.server.execution.ProgressState;
import org.apache.seatunnel.engine.server.execution.SlotAllocation;
import org.apache.seatunnel.engine.server.execution.Task;
import org.apache.seatunnel.engine.server.execution.TaskExecutionContext;
import org.apache.seatunnel.engine.server.execution.TaskGroup;
import org.apache.seatunnel.engine.server.execution.TaskGroupContext;
import org.apache.seatunnel.engine.server.execution.TaskGroupUtils;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.execution.TaskTracker;
import org.apache.seatunnel.engine.server.task.TaskGroupImmutableInformation;

import com.hazelcast.internal.serialization.Data;
import com.hazelcast.internal.serialization.SerializationService;
import com.hazelcast.jet.impl.execution.init.CustomClassLoadedObject;
import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;

import java.net.URL;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingDeque;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.function.IntFunction;

/**
 * Runs all local task groups on one JVM's schedulers. The Worker chooses the execution backend and
 * publishes each context. This runtime owns task initialization, scheduling and local teardown. It
 * neither chooses a Worker nor talks to the cluster.
 */
@Slf4j
final class TaskGroupRuntime implements AutoCloseable {
    private final SeaTunnelConfig config;
    private final ClassLoaderService classLoaderService;
    private final SerializationService serializer;
    private final String hzInstanceName;
    private final boolean child;
    private final ScheduledThreadPoolExecutor timerFlushWorker;
    private final LinkedBlockingDeque<TaskTracker> threadShareTaskQueue =
            new LinkedBlockingDeque<>();

    TaskGroupRuntime(
            SeaTunnelConfig config,
            ClassLoaderService classLoaderService,
            SerializationService serializer,
            String hzInstanceName,
            boolean child) {
        this.config = config;
        this.classLoaderService = classLoaderService;
        this.serializer = serializer;
        this.hzInstanceName = hzInstanceName;
        this.child = child;
        timerFlushWorker =
                new ScheduledThreadPoolExecutor(
                        config.getEngineConfig().getTimerFlushPoolSize(),
                        new TimerFlushThreadFactory());
        timerFlushWorker.setRemoveOnCancelPolicy(true);
        if (!child) {
            timerFlushWorker.setRejectedExecutionHandler(new ThreadPoolExecutor.CallerRunsPolicy());
        }
    }

    LinkedBlockingDeque<TaskTracker> sharedQueue() {
        return threadShareTaskQueue;
    }

    /**
     * The caller resolves connector jars on the Worker. Children load only the resulting local
     * URLs. Record acquisitions before deserialization so a failing task cannot leak its loader.
     */
    TaskGroupContext load(
            TaskGroupImmutableInformation info,
            SlotAllocation allocation,
            IntFunction<Collection<URL>> localJars)
            throws Exception {
        List<Data> data = info.getTasksData();
        List<Task> tasks = new ArrayList<>(data.size());
        List<Collection<URL>> acquired = new ArrayList<>(data.size());
        ConcurrentHashMap<Long, ClassLoader> loaders = new ConcurrentHashMap<>();
        ConcurrentHashMap<Long, Collection<URL>> taskJars = new ConcurrentHashMap<>();
        try {
            for (int i = 0; i < data.size(); i++) {
                List<URL> jars = new ArrayList<>(localJars.apply(i));
                ClassLoader loader = classLoaderService.getClassLoader(info.getJobId(), jars);
                acquired.add(jars);
                Task task =
                        jars.isEmpty()
                                ? serializer.toObject(data.get(i))
                                : CustomClassLoadedObject.deserializeWithCustomClassLoader(
                                        serializer, loader, data.get(i));
                if (loaders.putIfAbsent(task.getTaskID(), loader) != null) {
                    throw new IllegalArgumentException(
                            "Duplicate task ID "
                                    + task.getTaskID()
                                    + " for "
                                    + info.getTaskGroupLocation());
                }
                tasks.add(task);
                taskJars.put(task.getTaskID(), jars);
            }
            TaskGroup group =
                    TaskGroupUtils.createTaskGroup(
                            info.getTaskGroupType(),
                            info.getTaskGroupLocation(),
                            info.getTaskGroupName(),
                            tasks);
            return new TaskGroupContext(
                    info.getExecutionId(), group, loaders, taskJars, allocation);
        } catch (Throwable failure) {
            releaseClassLoadersAfterFailedDeployment(info.getJobId(), acquired, failure);
            throw failure;
        }
    }

    /**
     * Build task contexts before publication. Task initialization and the worker startup latch run
     * only after the deployment has become visible to cancellation.
     */
    PreparedTasks prepare(TaskGroup group, Function<Task, TaskExecutionContext> contextFactory) {
        group.init();
        PreparedTasks prepared = new PreparedTasks();
        ThreadShareMode mode = config.getEngineConfig().getTaskExecutionThreadShareMode();
        for (Task task : group.getTasks()) {
            TaskExecutionContext context = contextFactory.apply(task);
            task.setTaskExecutionContext(context);
            prepared.contexts.put(task.getTaskID(), context);
            boolean cooperate =
                    mode == ThreadShareMode.PART
                            ? task.isThreadsShare()
                            : mode != ThreadShareMode.OFF;
            (cooperate ? prepared.shared : prepared.blocking).add(task);
        }
        group.setTasksContext(prepared.contexts);
        return prepared;
    }

    void submit(
            TaskGroupExecutionTracker tracker,
            PreparedTasks prepared,
            ExecutorService executorService) {
        submitThreadShareTask(tracker, prepared.shared);
        submitBlockingTask(tracker, prepared.blocking, executorService);
    }

    ScheduledFuture<?> scheduleFlush(
            TaskLocation taskLocation, Runnable callback, long intervalMs) {
        MDCScheduledExecutorService scheduler = MDCTracer.tracing(timerFlushWorker);
        return scheduler.scheduleWithFixedDelay(
                new NamedTaskWrapper(callback, "TimerFlush-" + taskLocation),
                intervalMs,
                intervalMs,
                TimeUnit.MILLISECONDS);
    }

    /**
     * Release a deployment only when its last user has detached. A retained checkpoint callback can
     * still need the connector loader after the tasks themselves have finished.
     */
    void recycleClassLoader(TaskGroupContext context) {
        synchronized (context) {
            // Failure and an explicit CLEAN can arrive concurrently.
            if (context.getClassLoaders() == null) {
                return;
            }
            context.setClassLoaders(null);
        }
        long jobId = context.getTaskGroup().getTaskGroupLocation().getJobId();
        for (Collection<URL> jars : context.getJars().values()) {
            try {
                classLoaderService.releaseClassLoader(jobId, jars);
            } catch (Throwable failure) {
                log.error(
                        "Cannot release class loader for execution {}",
                        context.getExecutionId(),
                        failure);
            }
        }
    }

    /** Run fallback close on the task owner, preserving the original failure. */
    void closeUnfinishedTask(Task task) {
        try {
            task.close();
        } catch (Throwable failure) {
            log.error("Close task error: {}", task, failure);
        }
    }

    @Override
    public void close() {
        timerFlushWorker.shutdown();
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
                log.error(
                        "Release classloader after failed task deployment failed", cleanupFailure);
            }
        }
    }

    /**
     * Once published, every child task must either reach its worker or complete the tracker on this
     * thread. A cancellation during startup can otherwise leave the entire group alive.
     */
    private void submitThreadShareTask(TaskGroupExecutionTracker tracker, List<Task> tasks) {
        for (Task task : tasks) {
            if (!tracker.isStopping()) {
                try {
                    task.init();
                    threadShareTaskQueue.add(new TaskTracker(task, tracker));
                    continue;
                } catch (Throwable failure) {
                    // A connector can fail to link during init, before a worker owns this task.
                    tracker.exception(failure);
                    if (child) {
                        closeUnfinishedTask(task);
                    }
                }
            }
            tracker.taskDone(task);
        }
    }

    /**
     * Do not expose any worker future to cancellation until its worker has entered run(). Otherwise
     * the worker could be cancelled before it can count down the startup latch.
     */
    private void submitBlockingTask(
            TaskGroupExecutionTracker tracker, List<Task> tasks, ExecutorService executorService) {
        ExecutorService executor = MDCTracer.tracing(executorService);
        CountDownLatch started = new CountDownLatch(tasks.size());
        List<Future<?>> futures = new ArrayList<>(tasks.size());
        String name = "BlockingWorker-" + tracker.context().getTaskGroup().getTaskGroupLocation();
        for (Task task : tasks) {
            if (!tracker.isStopping()) {
                try {
                    BlockingWorker worker =
                            new BlockingWorker(new TaskTracker(task, tracker), started);
                    futures.add(executor.submit(new NamedTaskWrapper(worker, name)));
                    continue;
                } catch (Throwable failure) {
                    tracker.exception(failure);
                }
            }
            // The executor never took ownership. Complete this task exactly once here.
            started.countDown();
            tracker.taskDone(task);
        }
        boolean interrupted = false;
        while (started.getCount() != 0) {
            try {
                started.await();
            } catch (InterruptedException failure) {
                // The submitted workers still own their completion. Do not cancel a future
                // before its worker has entered run() and can release the group.
                interrupted = true;
                tracker.exception(failure);
            }
        }
        tracker.blockingFutures = futures;
        if (tracker.isStopping()) {
            tracker.cancelAllTask();
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    /** Temporary startup inputs. Ongoing work is tracked by the original TaskGroupContext. */
    static final class PreparedTasks {
        private final Map<Long, TaskExecutionContext> contexts = new ConcurrentHashMap<>();
        private final List<Task> shared = new ArrayList<>();
        private final List<Task> blocking = new ArrayList<>();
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

        @Override
        public void run() {
            TaskGroupExecutionTracker group = tracker.taskGroupExecutionTracker;
            Task task = tracker.task;
            startedLatch.countDown();
            if (group.isStopping()) {
                // This worker crossed cancellation during startup. Nothing was initialized.
                group.taskDone(task);
                return;
            }
            Thread current = Thread.currentThread();
            ClassLoader previous = current.getContextClassLoader();
            ProgressState result = null;
            try {
                current.setContextClassLoader(group.context().getClassLoader(task.getTaskID()));
                task.init();
                do {
                    result = task.call();
                } while (!result.isDone() && group.canContinue());
            } catch (InterruptedException failure) {
                log.warn("Interrupted task {} - {}", task.getTaskID(), task);
                if (!group.isStopping()) {
                    group.exception(failure);
                }
            } catch (Throwable failure) {
                if (group.isCancelled()) {
                    log.warn("Interrupted task {} - {}", task.getTaskID(), task);
                } else {
                    log.warn("Exception in " + task, failure);
                }
                group.exception(failure);
            } finally {
                try {
                    boolean unfinished = result == null || !result.isDone();
                    if (child) {
                        if (!group.isCancelled() && group.executionCompletedExceptionally()) {
                            group.cancelAllTask();
                        }
                        if (unfinished) {
                            closeUnfinishedTask(task);
                        }
                    }
                    group.taskDone(task);
                    if (!child && unfinished) {
                        // Preserve the thread backend's historical completion order.
                        closeUnfinishedTask(task);
                    }
                } finally {
                    current.setContextClassLoader(previous);
                }
            }
        }
    }

    /** Keep the historical thread name for both monitoring and thread dumps. */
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
}
