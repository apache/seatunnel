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
import java.util.List;

/**
 * The {@link SourceReader} is used to generate source record, and it will be running at worker.
 *
 * @param <T> record type.
 * @param <SplitT> source split type.
 */
public interface SourceReader<T, SplitT extends SourceSplit>
        extends AutoCloseable, CheckpointListener {

    /** Open the source reader. */
    void open() throws Exception;

    /**
     * Request cancellation of an in-flight source operation, such as a query blocked in an external
     * system.
     *
     * <p>Contract for implementations:
     *
     * <ul>
     *   <li>Called from an engine thread that is not the task thread, while {@link #open()}, {@link
     *       #pollNext(Collector)} or {@link #close()} may be running concurrently.
     *   <li>May be invoked multiple times, before {@link #open()}, between splits, or after {@link
     *       #close()}; implementations must be idempotent and thread-safe.
     *   <li>Must not acquire locks that the reader methods hold (e.g. the checkpoint lock), or the
     *       cancellation would deadlock behind the very operation it is meant to abort.
     *   <li>Must treat the request as sticky: a cancellation that arrives before the blocking
     *       operation starts must still take effect.
     * </ul>
     *
     * <p>The default implementation keeps existing source connectors source-compatible. Sources
     * that can block in an external client should override this method to abort the external
     * operation. Currently only the Zeta engine calls this hook; the Flink and Spark translation
     * layers do not.
     */
    default void cancel() {}

    /**
     * Called to close the reader, in case it holds on to any resources, like threads or network
     * connections.
     */
    @Override
    void close() throws IOException;

    /**
     * Generate the next batch of records.
     *
     * @param output output collector.
     * @throws Exception if error occurs.
     */
    void pollNext(Collector<T> output) throws Exception;

    /**
     * Get the current split checkpoint state by checkpointId.
     *
     * <p>If the source is bounded, checkpoint is not triggered.
     *
     * @param checkpointId checkpoint Id.
     * @return split checkpoint state.
     * @throws Exception if error occurs.
     */
    List<SplitT> snapshotState(long checkpointId) throws Exception;

    /**
     * Add the split checkpoint state to reader.
     *
     * @param splits split checkpoint state.
     */
    void addSplits(List<SplitT> splits);

    /**
     * This method is called when the reader is notified that it will not receive any further
     * splits.
     *
     * <p>It is triggered when the enumerator calls {@link
     * SourceSplitEnumerator.Context#signalNoMoreSplits(int)} with the reader's parallel subtask.
     */
    void handleNoMoreSplits();

    /**
     * Handle the source event form {@link SourceSplitEnumerator}.
     *
     * @param sourceEvent source event.
     */
    default void handleSourceEvent(SourceEvent sourceEvent) {}

    /**
     * Returns the latest progress snapshot of this reader, or {@code null} when it reports none.
     *
     * <p>Contract for implementations:
     *
     * <ul>
     *   <li>Called from an engine thread that is not the task thread, at any time between
     *       construction and after {@link #close()}, concurrently with every other method.
     *   <li>Must only return a snapshot the reader already maintains, typically from a volatile
     *       field that the read path replaces after emitting records. It must not do source,
     *       network, checkpoint or other blocking I/O, and must not take a lock that {@link
     *       #pollNext(Collector)}, {@link #snapshotState(long)} or split handling holds.
     *   <li>May replace the snapshot at a bounded rate instead of once per record. The reader must
     *       then also replace it when it changes split or phase, goes idle or completes, so that
     *       the last emitted record does not stay unreported.
     *   <li>Must not throw. Building a snapshot validates its input and can throw, so the reader
     *       must keep that failure out of {@link #pollNext(Collector)}: it keeps the previous
     *       snapshot instead of failing the job.
     *   <li>Must not expose secrets: split ids, coordinates and details never contain credentials,
     *       connection URLs or other authentication material.
     *   <li>Must be truthful: a value is {@link MetricAccuracy#EXACT} only when the reader's own
     *       state proves it; see {@link SourceReaderMetrics} for the meaning of each field.
     * </ul>
     *
     * <p>The default implementation reports nothing, so existing readers are not affected. The
     * snapshot is for observation only and never takes part in checkpoint or recovery.
     */
    @Experimental
    default SourceReaderMetrics getReaderMetrics() {
        return null;
    }

    interface Context {

        /** @return The index of this subtask. */
        int getIndexOfSubtask();

        /** @return boundedness of this reader. */
        Boundedness getBoundedness();

        /** Indicator that the input has reached the end of data. Then will cancel this reader. */
        void signalNoMoreElement();

        /**
         * Sends a split request to the source's {@link SourceSplitEnumerator}. This will result in
         * a call to the {@link SourceSplitEnumerator#handleSplitRequest(int)} method, with this
         * reader's parallel subtask id and the hostname where this reader runs.
         */
        void sendSplitRequest();

        /**
         * Send a source event to the source coordinator.
         *
         * @param sourceEvent the source event to coordinator.
         */
        void sendSourceEventToEnumerator(SourceEvent sourceEvent);

        /** @return metricsContext of this reader. */
        MetricsContext getMetricsContext();

        /**
         * Get the {@link EventListener} of this reader.
         *
         * @return
         */
        EventListener getEventListener();
    }
}
