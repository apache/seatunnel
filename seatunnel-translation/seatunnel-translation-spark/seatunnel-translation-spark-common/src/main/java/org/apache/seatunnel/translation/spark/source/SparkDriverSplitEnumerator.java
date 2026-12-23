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

package org.apache.seatunnel.translation.spark.source;

import org.apache.seatunnel.api.common.metrics.AbstractMetricsContext;
import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.event.DefaultEventProcessor;
import org.apache.seatunnel.api.event.EventListener;
import org.apache.seatunnel.api.serialization.Serializer;
import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.SeaTunnelSource;
import org.apache.seatunnel.api.source.SourceEvent;
import org.apache.seatunnel.api.source.SourceSplit;
import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.api.source.SupportCoordinate;
import org.apache.seatunnel.api.source.event.EnumeratorCloseEvent;
import org.apache.seatunnel.api.source.event.EnumeratorOpenEvent;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import lombok.Getter;

import java.io.IOException;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/** Enumerates splits once on the Spark driver for bounded, non-coordinated sources. */
public final class SparkDriverSplitEnumerator {

    private static final Logger LOG = LoggerFactory.getLogger(SparkDriverSplitEnumerator.class);

    private SparkDriverSplitEnumerator() {}

    public static boolean supportsDriverSideEnumeration(SeaTunnelSource<?, ?, ?> source) {
        return !(source instanceof SupportCoordinate)
                && Boundedness.BOUNDED.equals(source.getBoundedness());
    }

    public static <T, SplitT extends SourceSplit, StateT extends Serializable>
            Optional<List<AssignedSplitPartition>> enumerate(
                    SeaTunnelSource<T, SplitT, StateT> source, int parallelism, String jobId) {
        if (parallelism <= 0) {
            throw new IllegalArgumentException("Parallelism must be positive, got: " + parallelism);
        }

        DriverSplitEnumeratorContext<SplitT> context =
                new DriverSplitEnumeratorContext<>(parallelism, jobId);
        SourceSplitEnumerator<SplitT, StateT> enumerator;
        try {
            enumerator = source.createEnumerator(context);
        } catch (Exception e) {
            throw new RuntimeException(
                    "Failed to create split enumerator on Spark driver for source: "
                            + source.getPluginName(),
                    e);
        }

        Throwable primaryFailure = null;
        try {
            enumerator.open();
            context.getEventListener().onEvent(new EnumeratorOpenEvent());
            for (int subtaskId = 0; subtaskId < parallelism; subtaskId++) {
                synchronized (context) {
                    context.registeredReaders.add(subtaskId);
                }
                enumerator.registerReader(subtaskId);
            }
            enumerator.run();
            drainPullSplits(enumerator, context, parallelism);
        } catch (Throwable t) {
            primaryFailure = t;
            throw new RuntimeException(
                    "Failed to enumerate splits on Spark driver for source: "
                            + source.getPluginName(),
                    t);
        } finally {
            try {
                enumerator.close();
                context.getEventListener().onEvent(new EnumeratorCloseEvent());
            } catch (Throwable closeFailure) {
                if (primaryFailure != null) {
                    primaryFailure.addSuppressed(closeFailure);
                } else {
                    throw new RuntimeException(
                            "Failed to close split enumerator on Spark driver for source: "
                                    + source.getPluginName(),
                            closeFailure);
                }
            }
        }

        if (!context.allReadersSignaledNoMoreSplits(parallelism)) {
            context.assignedSplits.clear();
            LOG.info(
                    "Split enumerator for source {} did not signal completion for all subtasks on Spark driver; falling back to executor-side split enumeration.",
                    source.getPluginName());
            return Optional.empty();
        }

        Serializer<SplitT> splitSerializer = source.getSplitSerializer();
        List<AssignedSplitPartition> partitions = new ArrayList<>();
        Iterator<Map.Entry<Integer, List<SplitT>>> iterator =
                context.assignedSplits.entrySet().iterator();
        while (iterator.hasNext()) {
            Map.Entry<Integer, List<SplitT>> entry = iterator.next();
            int subtaskId = entry.getKey();
            List<SplitT> splits = entry.getValue();
            iterator.remove();
            if (splits.isEmpty()) {
                continue;
            }
            List<byte[]> serializedSplits = new ArrayList<>(splits.size());
            for (SplitT split : splits) {
                try {
                    serializedSplits.add(splitSerializer.serialize(split));
                } catch (IOException e) {
                    throw new RuntimeException(
                            "Failed to serialize split "
                                    + split.splitId()
                                    + " on Spark driver for source: "
                                    + source.getPluginName(),
                            e);
                }
            }
            splits.clear();
            partitions.add(new AssignedSplitPartition(subtaskId, serializedSplits));
        }
        return Optional.of(partitions);
    }

    private static <SplitT extends SourceSplit, StateT extends Serializable> void drainPullSplits(
            SourceSplitEnumerator<SplitT, StateT> enumerator,
            DriverSplitEnumeratorContext<SplitT> context,
            int parallelism) {
        // Only pull when unassigned splits remain; push enumerators may throw on
        // handleSplitRequest.
        if (context.allReadersSignaledNoMoreSplits(parallelism)
                || enumerator.currentUnassignedSplitSize() <= 0) {
            return;
        }
        while (!context.allReadersSignaledNoMoreSplits(parallelism)) {
            int assignedBefore;
            int finishedBefore;
            synchronized (context) {
                assignedBefore = context.totalAssignedSplitCount;
                finishedBefore = context.noMoreSplitsReaders.size();
            }
            for (int subtaskId = 0; subtaskId < parallelism; subtaskId++) {
                boolean signaled;
                synchronized (context) {
                    signaled = context.noMoreSplitsReaders.contains(subtaskId);
                }
                if (!signaled) {
                    enumerator.handleSplitRequest(subtaskId);
                }
            }
            synchronized (context) {
                if (context.totalAssignedSplitCount == assignedBefore
                        && context.noMoreSplitsReaders.size() == finishedBefore) {
                    break;
                }
            }
        }
    }

    @Getter
    public static final class AssignedSplitPartition implements Serializable {

        private static final long serialVersionUID = 1L;

        /** Target reader subtask index in range {@code [0, parallelism)} */
        private final int subtaskId;

        /** Non-empty serialized source splits pre-assigned to this subtask on the driver */
        private final List<byte[]> serializedSplits;

        public AssignedSplitPartition(int subtaskId, List<byte[]> serializedSplits) {
            this.subtaskId = subtaskId;
            this.serializedSplits = serializedSplits;
        }
    }

    private static final class DriverSplitEnumeratorContext<SplitT extends SourceSplit>
            implements SourceSplitEnumerator.Context<SplitT> {

        private final int parallelism;
        private final EventListener eventListener;
        private final Set<Integer> registeredReaders = new LinkedHashSet<>();
        private final Map<Integer, List<SplitT>> assignedSplits = new LinkedHashMap<>();
        private final Set<Integer> noMoreSplitsReaders = new HashSet<>();
        private int totalAssignedSplitCount;

        private DriverSplitEnumeratorContext(int parallelism, String jobId) {
            this.parallelism = parallelism;
            this.eventListener = new DefaultEventProcessor(jobId);
            for (int subtaskId = 0; subtaskId < parallelism; subtaskId++) {
                this.assignedSplits.put(subtaskId, new ArrayList<>());
            }
        }

        @Override
        public int currentParallelism() {
            return parallelism;
        }

        @Override
        public synchronized Set<Integer> registeredReaders() {
            return Collections.unmodifiableSet(new LinkedHashSet<>(registeredReaders));
        }

        @Override
        public synchronized void assignSplit(int subtaskId, List<SplitT> splits) {
            if (splits == null || splits.isEmpty()) {
                return;
            }
            assignedSplits.computeIfAbsent(subtaskId, k -> new ArrayList<>()).addAll(splits);
            totalAssignedSplitCount += splits.size();
        }

        @Override
        public synchronized void signalNoMoreSplits(int subtask) {
            noMoreSplitsReaders.add(subtask);
        }

        @Override
        public void sendEventToSourceReader(int subtaskId, SourceEvent event) {
            throw new UnsupportedOperationException(
                    "Spark driver-side split enumeration does not support sending SourceEvent. "
                            + "Please implement the `SupportCoordinate` marker interface on the SeaTunnel source.");
        }

        @Override
        public MetricsContext getMetricsContext() {
            return new AbstractMetricsContext() {};
        }

        @Override
        public EventListener getEventListener() {
            return eventListener;
        }

        private synchronized boolean allReadersSignaledNoMoreSplits(int parallelism) {
            for (int subtaskId = 0; subtaskId < parallelism; subtaskId++) {
                if (!noMoreSplitsReaders.contains(subtaskId)) {
                    return false;
                }
            }
            return true;
        }
    }
}
