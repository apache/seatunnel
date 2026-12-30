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

package org.apache.seatunnel.engine.server.process;

import org.apache.seatunnel.api.common.metrics.MetricTags;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;

import com.hazelcast.core.HazelcastOverloadException;
import com.hazelcast.internal.metrics.MetricDescriptor;
import com.hazelcast.internal.metrics.MetricsCollectionContext;
import com.hazelcast.spi.impl.operationservice.InvocationBuilder;
import lombok.extern.slf4j.Slf4j;

import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.LongSupplier;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.Stream;

/**
 * Worker counters survive process exit until clean or redeployment. The process manager guards
 * publication and removal with its registry lock. Grouping and export run outside that lock.
 */
@Slf4j
final class JobProcessMetrics {
    // A master may disappear before it sends the final clean.
    static final int MAX_RETAINED_GROUPS = 4096;
    private final Semaphore pending = new Semaphore(MAX_RETAINED_GROUPS);
    private final Map<TaskGroupLocation, Group> retained = new LinkedHashMap<>();

    /** One per child. Order reports at handler entry, before deserialization and grouping. */
    static final class Live {
        private long started;
        private long published;
        // Clean invalidates this group's reports up to the last local handler already started.
        private final Map<TaskGroupLocation, Long> clearedThrough = new HashMap<>();
        private Map<TaskGroupLocation, Group> groups = new HashMap<>();

        private Backup periodic;

        /** Reserve before dropping the registry lock. A timed-out RPC still occupies the slot. */
        Backup reservePeriodic() {
            if (periodic != null && !periodic.transportFinished) {
                return null;
            }
            periodic = new Backup();
            return periodic;
        }

        Report beginReport() {
            return new Report(++started);
        }
    }

    /**
     * The deadline bounds notification delay, never the transport future. A separate physical
     * completion flag prevents a late periodic write racing a later tick after a timeout.
     */
    static final class Backup {
        private static final long TIMEOUT_NANOS = TimeUnit.SECONDS.toNanos(55);
        private final CompletableFuture<Void> result = new CompletableFuture<>();
        private final LongSupplier clock;
        private final long started;
        private volatile boolean transportFinished;
        private boolean authorized;

        Backup() {
            this(System::nanoTime);
        }

        Backup(LongSupplier clock) {
            this.clock = clock;
            started = clock.getAsLong();
            result.orTimeout(TIMEOUT_NANOS, TimeUnit.NANOSECONDS);
        }

        private boolean expired() {
            return result.isDone() || clock.getAsLong() - started >= TIMEOUT_NANOS;
        }

        // Preparation can block on the registry or outlast a delayed timeout callback.
        // Only this decision and the matching outcome check share a lock. Never run RPCs here.
        private synchronized boolean authorize() {
            if (expired()) {
                return false;
            }
            authorized = true;
            return true;
        }

        synchronized boolean uncertain() {
            return authorized && result.isCompletedExceptionally();
        }

        void send(Executor executor, Supplier<InvocationBuilder> prepare, boolean retry) {
            try {
                executor.execute(() -> dispatch(executor, prepare, retry));
            } catch (RejectedExecutionException rejected) {
                retryOrFinish(executor, prepare, retry, rejected);
            }
        }

        private void dispatch(
                Executor executor, Supplier<InvocationBuilder> prepare, boolean retry) {
            if (result.isDone()) {
                transportFinished = true;
                return;
            }
            InvocationBuilder request;
            try {
                request = prepare.get();
            } catch (RejectedExecutionException rejected) {
                retryOrFinish(executor, prepare, retry, rejected);
                return;
            } catch (RuntimeException failed) {
                finish(failed);
                return;
            }
            if (request == null) {
                finish(null);
                return;
            }
            if (!authorize()) {
                finish(new TimeoutException("Metrics backup expired before dispatch"));
                return;
            }
            try {
                CompletionStage<?> transport;
                try {
                    transport = request.invoke();
                } catch (HazelcastOverloadException refused) {
                    // No call ID was assigned. Unlike a timeout, this cannot leave a late write.
                    synchronized (this) {
                        authorized = false;
                    }
                    finish(refused);
                    return;
                }
                transport.whenComplete((ignored, error) -> finish(error));
            } catch (RuntimeException failed) {
                // Even a synchronous rejection here can no longer prove the write was skipped.
                result.completeExceptionally(failed);
            }
        }

        private void retryOrFinish(
                Executor executor,
                Supplier<InvocationBuilder> prepare,
                boolean retry,
                RejectedExecutionException rejected) {
            if (retry && !expired()) {
                send(executor, prepare, false);
            } else {
                finish(rejected);
            }
        }

        void finish(Throwable error) {
            if (error == null) {
                result.complete(null);
            } else {
                result.completeExceptionally(error);
            }
            transportFinished = true;
        }

        void logFailure(Object owner) {
            result.whenComplete(
                    (ignored, error) -> {
                        if (error != null) {
                            log.warn("Metrics backup unavailable for {}", owner, error);
                        }
                    });
        }
    }

    /** Capture the older periodic operation atomically with publication of the final group. */
    static final class Terminal {
        final Group sample;
        final CompletableFuture<Void> fenced = new CompletableFuture<>();
        private final Backup previous;
        private final Backup backup = new Backup();
        private final boolean missing;
        // A bounded diagnostic, separate from a legitimately oversized final sample.
        final String encodingFailure;

        Terminal(Backup previous, Group sample, boolean missing) {
            this(previous, sample, missing, null);
        }

        Terminal(Backup previous, Group sample, boolean missing, String encodingFailure) {
            this.sample = sample;
            this.previous = previous;
            this.missing = missing;
            this.encodingFailure = encodingFailure;
        }
    }

    /** The child may exit before the older backup finishes. Only notification waits for both. */
    void deliver(
            Terminal terminal,
            TaskGroupLocation location,
            Executor executor,
            Supplier<InvocationBuilder> prepare,
            Runnable notify) {
        Backup backup = terminal.backup;
        backup.logFailure(location);
        backup.result
                .handle((ignored, failure) -> null)
                .thenCombine(terminal.fenced, (ignored, fenced) -> null)
                .thenRun(notify);
        if (backup.result.isDone()) {
            return;
        }
        if (!pending.tryAcquire()) {
            backup.finish(new RejectedExecutionException("Too many pending metrics backups"));
            return;
        }
        backup.result.whenComplete((ignored, error) -> pending.release());
        CompletionStage<Void> prior =
                terminal.previous == null
                        ? CompletableFuture.completedFuture(null)
                        : terminal.previous.result;
        prior.whenComplete(
                (ignored, failure) -> {
                    if (terminal.previous != null && terminal.previous.uncertain()) {
                        backup.finish(failure);
                    } else if (terminal.missing || terminal.sample == null) {
                        backup.finish(null);
                    } else {
                        backup.send(executor, prepare, true);
                    }
                });
    }

    static final class Report {
        // Worker handler order only. The sender may have collected snapshots in another order.
        private final long sequence;
        private final Map<TaskGroupLocation, Group> groups = new HashMap<>();
        // Written under the manager lock at publication, then read only by the sender.
        private final Set<TaskGroupLocation> cleared = new HashSet<>();

        private Report(long sequence) {
            this.sequence = sequence;
        }

        // A terminal sample seals one deployment. It must not advance the periodic cleanup
        // watermark.
        static Report terminal() {
            return new Report(0);
        }

        void group(
                Map<TaskLocation, SeaTunnelMetricsContext> snapshot,
                Map<TaskLocation, String> names,
                Map<TaskGroupLocation, Long> executions) {
            snapshot.forEach(
                    (task, value) -> {
                        String name = names.get(task);
                        if (name != null) {
                            Group group =
                                    groups.computeIfAbsent(
                                            task.getTaskGroupLocation(),
                                            key -> new Group(executions.get(key)));
                            group.metrics.put(task, value);
                            group.names.put(task, name);
                        }
                    });
        }

        Group sample(TaskGroupLocation group) {
            return groups.get(group);
        }

        // The execution map also contains groups with no counters. Derive membership from the
        // original samples, never from groups (which now also contains sealed siblings).
        Set<TaskGroupLocation> candidates(Map<TaskLocation, SeaTunnelMetricsContext> snapshot) {
            Set<TaskGroupLocation> members = new HashSet<>();
            snapshot.keySet().forEach(task -> members.add(task.getTaskGroupLocation()));
            members.removeAll(cleared);
            return members;
        }

        void exclude(TaskGroupLocation group) {
            cleared.add(group);
        }

        // A concurrent clean may invalidate just one group of a multi-group report.
        Map<TaskLocation, SeaTunnelMetricsContext> forMaster(
                Map<TaskLocation, SeaTunnelMetricsContext> snapshot) {
            if (cleared.isEmpty()) {
                return snapshot;
            }
            Map<TaskLocation, SeaTunnelMetricsContext> remaining = new HashMap<>(snapshot);
            remaining.keySet().removeIf(task -> cleared.contains(task.getTaskGroupLocation()));
            return remaining;
        }
    }

    /** Publish the same read-only group data in both views. A slower old report cannot win. */
    boolean publish(Live live, Report report, Predicate<TaskGroupLocation> owned) {
        return publish(live, report, owned, owned);
    }

    boolean publish(
            Live live,
            Report report,
            Predicate<TaskGroupLocation> owned,
            Predicate<TaskGroupLocation> active) {
        // A later report still being grouped cannot serve the master's final metrics query.
        if (report.sequence <= live.published) {
            return false;
        }
        for (TaskGroupLocation group : report.groups.keySet()) {
            Group previous = live.groups.get(group);
            if (report.sequence <= live.clearedThrough.getOrDefault(group, 0L)
                    || (previous != null && previous.sealed)
                    || !active.test(group)) {
                report.cleared.add(group);
            }
        }
        report.groups.keySet().removeAll(report.cleared);
        report.groups.forEach(this::retain);
        trim(owned);
        // A periodic tick omits finished groups. Keep their frozen views for history queries
        // even when the retention cap has evicted the secondary copy.
        live.groups.forEach(
                (location, group) -> {
                    if (group.sealed && (owned.test(location) || retained.get(location) == group)) {
                        report.groups.put(location, group);
                    }
                });
        live.groups = report.groups;
        live.published = report.sequence;
        live.clearedThrough.values().removeIf(sequence -> sequence <= live.published);
        return true;
    }

    /**
     * Publish one final sample without replacing siblings. A state-only receipt pins the last good
     * sample.
     */
    Group seal(
            Live live,
            TaskGroupLocation location,
            long executionId,
            Report report,
            Predicate<TaskGroupLocation> owned) {
        Group group = report == null ? live.groups.get(location) : report.sample(location);
        if (group == null && report == null) {
            group = retained.get(location);
        }
        if (group == null || group.executionId != executionId) {
            remove(location, live);
            return null;
        }
        group.sealed = true;
        live.groups.put(location, group);
        retain(location, group);
        trim(owned);
        return group;
    }

    boolean current(Live live, TaskGroupLocation location, Group group) {
        return group != null
                && ((live != null && live.groups.get(location) == group)
                        || retained.get(location) == group);
    }

    private void retain(TaskGroupLocation location, Group group) {
        retained.remove(location);
        retained.put(location, group);
    }

    private void trim(Predicate<TaskGroupLocation> owned) {
        if (retained.size() > MAX_RETAINED_GROUPS) {
            evict(owned.negate());
            evict(ignored -> true);
        }
    }

    private void evict(Predicate<TaskGroupLocation> eligible) {
        Iterator<TaskGroupLocation> oldest = retained.keySet().iterator();
        while (retained.size() > MAX_RETAINED_GROUPS && oldest.hasNext()) {
            if (eligible.test(oldest.next())) {
                oldest.remove();
            }
        }
    }

    /** Publication may race a fast first sample of the replacement. Never clear that sample. */
    void removePredecessor(TaskGroupLocation group, long executionId, Live live) {
        Group previous = retained.get(group);
        if (previous != null && previous.executionId != executionId) {
            retained.remove(group, previous);
        }
        previous = live.groups.get(group);
        if (previous != null && previous.executionId != executionId) {
            live.groups.remove(group, previous);
        }
    }

    /** A retained sample can outlive its process and the slot that produced it. */
    void removeExecution(TaskGroupLocation location, long executionId, Live live) {
        Group sample = live == null ? null : live.groups.get(location);
        if (sample == null) {
            sample = retained.get(location);
        }
        if (sample != null && sample.executionId == executionId) {
            remove(location, live);
        }
    }

    void remove(TaskGroupLocation group, Live live) {
        retained.remove(group);
        if (live != null) {
            live.groups.remove(group);
            if (live.started > live.published) {
                live.clearedThrough.put(group, live.started);
            }
        }
    }

    Collection<Group> snapshot(Stream<Live> children) {
        Map<TaskGroupLocation, Group> combined = new HashMap<>(retained);
        children.forEach(live -> combined.putAll(live.groups));
        return combined.values();
    }

    static final class Group {
        private final Map<TaskLocation, SeaTunnelMetricsContext> metrics = new HashMap<>();
        private final Map<TaskLocation, String> names = new HashMap<>();
        private boolean sealed;
        private final long executionId;

        Group(long executionId) {
            this.executionId = executionId;
        }

        Map<TaskLocation, SeaTunnelMetricsContext> snapshot() {
            return metrics;
        }

        void provideMetrics(MetricDescriptor descriptor, MetricsCollectionContext context) {
            metrics.forEach(
                    (task, value) -> {
                        TaskGroupLocation group = task.getTaskGroupLocation();
                        value.provideDynamicMetrics(
                                descriptor
                                        .copy()
                                        .withTag(MetricTags.TASK_GROUP_LOCATION, group.toString())
                                        .withTag(MetricTags.JOB_ID, String.valueOf(task.getJobId()))
                                        .withTag(
                                                MetricTags.PIPELINE_ID,
                                                String.valueOf(task.getPipelineId()))
                                        .withTag(
                                                MetricTags.TASK_GROUP_ID,
                                                String.valueOf(group.getTaskGroupId()))
                                        .withTag(
                                                MetricTags.TASK_ID,
                                                String.valueOf(task.getTaskID()))
                                        .withTag(MetricTags.TASK_NAME, names.get(task)),
                                context);
                    });
        }
    }
}
