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
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SeaTunnelSource;
import org.apache.seatunnel.api.source.SourceEvent;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.source.SourceSplit;
import org.apache.seatunnel.api.source.event.ReaderCloseEvent;
import org.apache.seatunnel.api.source.event.ReaderOpenEvent;
import org.apache.seatunnel.translation.source.BaseSourceFunction;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.sql.DriverManager;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

/** Executor-side source that reads pre-assigned splits enumerated on the Spark driver. */
@Slf4j
public class AssignedSplitsSource<T, SplitT extends SourceSplit> implements BaseSourceFunction<T> {

    private static final long EMPTY_POLL_SLEEP_MS = 100L;

    static {
        // Load DriverManager first to avoid deadlock when multiple JDBC drivers register on JDK 8.
        DriverManager.getDrivers();
    }

    private final List<byte[]> serializedSplits;
    private final Serializer<SplitT> splitSerializer;
    private final SourceReader.Context readerContext;
    private final SourceReader<T, SplitT> reader;
    private final Runnable onNoMoreElement;
    private final AtomicBoolean readerClosed = new AtomicBoolean(false);
    private volatile boolean running = true;
    private volatile boolean readerOpenEventSent;

    public AssignedSplitsSource(
            SeaTunnelSource<T, SplitT, ?> source,
            List<byte[]> serializedSplits,
            String jobId,
            int subtaskId,
            Runnable onNoMoreElement) {
        this.serializedSplits = serializedSplits;
        this.splitSerializer = source.getSplitSerializer();
        this.onNoMoreElement = onNoMoreElement;
        this.readerContext =
                new AssignedSplitsReaderContext(source.getBoundedness(), jobId, subtaskId);
        try {
            this.reader = source.createReader(readerContext);
        } catch (Exception e) {
            throw new RuntimeException(
                    "Failed to create SourceReader for assigned splits on Spark executor", e);
        }
    }

    @Override
    public void open() throws Exception {
        try {
            List<SplitT> splits = new ArrayList<>(serializedSplits.size());
            for (byte[] splitBytes : serializedSplits) {
                splits.add(splitSerializer.deserialize(splitBytes));
            }
            reader.open();
            readerContext.getEventListener().onEvent(new ReaderOpenEvent());
            readerOpenEventSent = true;
            reader.addSplits(splits);
            reader.handleNoMoreSplits();
        } catch (Throwable openFailure) {
            running = false;
            if (readerClosed.compareAndSet(false, true)) {
                try {
                    reader.close();
                } catch (Throwable closeFailure) {
                    openFailure.addSuppressed(closeFailure);
                } finally {
                    if (readerOpenEventSent) {
                        readerOpenEventSent = false;
                        try {
                            readerContext.getEventListener().onEvent(new ReaderCloseEvent());
                        } catch (Throwable eventFailure) {
                            openFailure.addSuppressed(eventFailure);
                        }
                    }
                }
            }
            if (openFailure instanceof Exception) {
                throw (Exception) openFailure;
            }
            throw (Error) openFailure;
        }
    }

    @Override
    public void run(Collector<T> collector) throws Exception {
        while (running) {
            reader.pollNext(collector);
            if (!running) {
                break;
            }
            if (collector.isEmptyThisPollNext()) {
                Thread.sleep(EMPTY_POLL_SLEEP_MS);
            } else {
                collector.resetEmptyThisPollNext();
                Thread.sleep(0L);
            }
        }
        log.debug("Assigned splits source reader completed.");
    }

    @Override
    public Map<Integer, List<byte[]>> snapshotState(long checkpointId) {
        return Collections.emptyMap();
    }

    @Override
    public void notifyCheckpointComplete(long checkpointId) throws Exception {
        reader.notifyCheckpointComplete(checkpointId);
    }

    @Override
    public void notifyCheckpointAborted(long checkpointId) throws Exception {
        reader.notifyCheckpointAborted(checkpointId);
    }

    @Override
    public void close() throws IOException {
        running = false;
        if (readerClosed.compareAndSet(false, true)) {
            try {
                reader.close();
            } finally {
                if (readerOpenEventSent) {
                    readerOpenEventSent = false;
                    readerContext.getEventListener().onEvent(new ReaderCloseEvent());
                }
            }
        }
    }

    private final class AssignedSplitsReaderContext implements SourceReader.Context {

        private final Boundedness boundedness;
        private final int subtaskId;
        private final EventListener eventListener;

        private AssignedSplitsReaderContext(Boundedness boundedness, String jobId, int subtaskId) {
            this.boundedness = boundedness;
            this.subtaskId = subtaskId;
            this.eventListener = new DefaultEventProcessor(jobId);
        }

        @Override
        public int getIndexOfSubtask() {
            return subtaskId;
        }

        @Override
        public Boundedness getBoundedness() {
            return boundedness;
        }

        @Override
        public void signalNoMoreElement() {
            running = false;
            onNoMoreElement.run();
        }

        @Override
        public void sendSplitRequest() {
            // Splits were pre-assigned on the driver before task startup.
        }

        @Override
        public void sendSourceEventToEnumerator(SourceEvent sourceEvent) {
            throw new UnsupportedOperationException(
                    "Spark assigned-splits source does not support sending SourceEvent. "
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
    }
}
