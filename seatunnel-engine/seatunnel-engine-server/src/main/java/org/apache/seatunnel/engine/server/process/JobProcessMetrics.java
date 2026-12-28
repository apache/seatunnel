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
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;

import com.hazelcast.internal.metrics.MetricDescriptor;
import com.hazelcast.internal.metrics.MetricsCollectionContext;

import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;
import java.util.stream.Stream;

/**
 * Worker counters survive process exit until clean or redeployment. The process manager guards
 * publication and removal with its registry lock. Grouping and export run outside that lock.
 */
final class JobProcessMetrics {
    // A master may disappear before it sends the final clean.
    private static final int MAX_RETAINED_GROUPS = 4096;
    private final Map<TaskGroupLocation, Group> retained = new LinkedHashMap<>();

    /** One per child. Order reports at handler entry, before deserialization and grouping. */
    static final class Live {
        private long started;
        private long published;
        // Clean invalidates this group's reports up to the last local handler already started.
        private final Map<TaskGroupLocation, Long> clearedThrough = new HashMap<>();
        private Map<TaskGroupLocation, Group> groups = new HashMap<>();

        Report beginReport() {
            return new Report(++started);
        }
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

        void group(
                Map<TaskLocation, SeaTunnelMetricsContext> snapshot,
                Map<TaskLocation, String> names) {
            snapshot.forEach(
                    (task, value) -> {
                        String name = names.get(task);
                        if (name != null) {
                            Group group =
                                    groups.computeIfAbsent(
                                            task.getTaskGroupLocation(), key -> new Group());
                            group.metrics.put(task, value);
                            group.names.put(task, name);
                        }
                    });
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
        // A later report still being grouped cannot serve the master's final metrics query.
        if (report.sequence <= live.published) {
            return false;
        }
        for (TaskGroupLocation group : report.groups.keySet()) {
            if (report.sequence <= live.clearedThrough.getOrDefault(group, 0L)
                    || !owned.test(group)) {
                report.cleared.add(group);
            }
        }
        report.groups.keySet().removeAll(report.cleared);
        live.groups = report.groups;
        live.groups.forEach(
                (location, group) -> {
                    retained.remove(location);
                    retained.put(location, group);
                });
        if (retained.size() > MAX_RETAINED_GROUPS) {
            evict(owned.negate());
            // Live groups are still exported even if there are more than the retention cap.
            evict(ignored -> true);
        }
        live.published = report.sequence;
        live.clearedThrough.values().removeIf(sequence -> sequence <= live.published);
        return true;
    }

    private void evict(Predicate<TaskGroupLocation> eligible) {
        Iterator<TaskGroupLocation> oldest = retained.keySet().iterator();
        while (retained.size() > MAX_RETAINED_GROUPS && oldest.hasNext()) {
            if (eligible.test(oldest.next())) {
                oldest.remove();
            }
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
