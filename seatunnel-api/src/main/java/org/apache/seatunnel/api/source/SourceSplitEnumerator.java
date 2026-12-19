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

package org.apache.seatunnel.api.source;

import org.apache.seatunnel.api.annotation.Experimental;
import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.event.EventListener;
import org.apache.seatunnel.api.state.CheckpointListener;

import java.io.IOException;
import java.util.Collections;
import java.util.List;
import java.util.Set;

/**
 * The {@link SourceSplitEnumerator} is responsible for enumerating the splits of a source. It will
 * run at master.
 *
 * @param <SplitT> source split type
 * @param <StateT>source split state type
 */
public interface SourceSplitEnumerator<SplitT extends SourceSplit, StateT>
        extends AutoCloseable, CheckpointListener {

    void open();

    /**
     * Executes engine setup steps.
     *
     * <p>Methods are typically called in this order before the first {@link #run()} invocation:
     *
     * <ol>
     *   <li>{@link #open()}
     *   <li>{@link #addSplitsBack(List, int)}
     *   <li>{@link #registerReader(int)}
     * </ol>
     *
     * <p>The engine only guarantees that {@link #run()} is invoked after {@link #open()} and after
     * every reader has been registered. It does not guarantee the order listed above: restored
     * splits may be returned via {@link #addSplitsBack(List, int)} at any point of the source
     * lifecycle, for example after a checkpoint restore, before or after {@link #run()}. How such
     * late returned splits are dispatched to readers is left to the implementation.
     */
    void run() throws Exception;

    /**
     * Called to close the enumerator, in case it holds on to any resources, like threads or network
     * connections.
     */
    @Override
    void close() throws IOException;

    /**
     * Add a split back to the split enumerator. It will only happen when a {@link SourceReader}
     * fails and there are splits assigned to it after the last successful checkpoint.
     *
     * @param splits The split to add back to the enumerator for reassignment.
     * @param subtaskId The id of the subtask to which the returned splits belong.
     */
    void addSplitsBack(List<SplitT> splits, int subtaskId);

    int currentUnassignedSplitSize();

    void handleSplitRequest(int subtaskId);

    void registerReader(int subtaskId);

    /**
     * Used to snapshot the state of the enumerator.
     *
     * <p><strong>Concurrency Consideration:</strong><br>
     * This method and {@link #run()} can be invoked concurrently by different threads.
     * Systematically manage shared state access to prevent race conditions.
     */
    StateT snapshotState(long checkpointId) throws Exception;

    /**
     * Handle the source event from {@link SourceReader}.
     *
     * @param subtaskId The id of the subtask to which the source event from.
     * @param sourceEvent source event.
     */
    default void handleSourceEvent(int subtaskId, SourceEvent sourceEvent) {}

    /**
     * Returns the latest progress snapshot of this enumerator, or {@code null} when it reports
     * none.
     *
     * <p>Contract for implementations:
     *
     * <ul>
     *   <li>Called from an engine thread at any time between construction and after {@link
     *       #close()}, concurrently with {@link #run()} and every other method.
     *   <li>Must only return a snapshot the enumerator already maintains, typically from a volatile
     *       field that is replaced where split state changes: discovery, assignment and {@link
     *       #addSplitsBack(List, int)}. It must not read the enumerator's live collections, do
     *       source, network, checkpoint or other blocking I/O, or take a lock that split planning
     *       or assignment holds.
     *   <li>Must not throw. Building a snapshot validates its input and can throw, so the
     *       enumerator must keep that failure out of split planning and assignment: it keeps the
     *       previous snapshot instead of failing the job.
     *   <li>Must not expose secrets: details never contain credentials, connection URLs or other
     *       authentication material.
     *   <li>Must report only what the enumerator knows itself, and never infer reader state; see
     *       {@link SourceEnumeratorMetrics} for the meaning of each field.
     * </ul>
     *
     * <p>The default implementation reports nothing, so existing enumerators are not affected. The
     * snapshot is for observation only and never takes part in checkpoint or recovery.
     */
    @Experimental
    default SourceEnumeratorMetrics getEnumeratorMetrics() {
        return null;
    }

    interface Context<SplitT extends SourceSplit> {

        int currentParallelism();

        /**
         * Get the currently registered readers. The mapping is from subtask id to the reader info.
         *
         * @return the currently registered readers.
         */
        Set<Integer> registeredReaders();

        /** Assign the splits. */
        void assignSplit(int subtaskId, List<SplitT> splits);

        /**
         * Assigns a single split.
         *
         * <p>When assigning multiple splits, it is more efficient to assign all of them in a single
         * call to the {@link #assignSplit} method.
         *
         * @param split The new split
         * @param subtaskId The index of the operator's parallel subtask that shall receive the
         *     split.
         */
        default void assignSplit(int subtaskId, SplitT split) {
            assignSplit(subtaskId, Collections.singletonList(split));
        }

        /**
         * Signals a subtask that it will not receive any further split.
         *
         * @param subtask The index of the operator's parallel subtask that shall be signaled it
         *     will not receive any further split.
         */
        void signalNoMoreSplits(int subtask);

        /**
         * Send a source event to a source reader. The source reader is identified by its subtask
         * id.
         *
         * @param subtaskId the subtask id of the source reader to send this event to.
         * @param event the source event to send.
         */
        void sendEventToSourceReader(int subtaskId, SourceEvent event);

        /** @return metricsContext of this reader. */
        MetricsContext getMetricsContext();

        /**
         * Get the {@link EventListener} of this enumerator.
         *
         * @return
         */
        EventListener getEventListener();
    }
}
