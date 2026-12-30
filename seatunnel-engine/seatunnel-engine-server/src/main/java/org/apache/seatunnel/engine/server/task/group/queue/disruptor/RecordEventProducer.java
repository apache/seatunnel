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

package org.apache.seatunnel.engine.server.task.group.queue.disruptor;

import org.apache.seatunnel.api.common.metrics.Counter;
import org.apache.seatunnel.api.signal.Signal;
import org.apache.seatunnel.api.table.type.Record;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointBarrier;
import org.apache.seatunnel.engine.server.task.flow.IntermediateQueueFlowLifeCycle;
import org.apache.seatunnel.engine.server.task.record.Barrier;
import org.apache.seatunnel.engine.server.trace.StainTraceStage;
import org.apache.seatunnel.engine.server.trace.StainTraceUtils;

import com.lmax.disruptor.RingBuffer;
import lombok.extern.slf4j.Slf4j;

import java.util.concurrent.CancellationException;
import java.util.concurrent.locks.LockSupport;

@Slf4j
public class RecordEventProducer {

    /**
     * Pre-processes barriers and stain trace metadata before handing the record to the ring buffer.
     */
    public static void onData(
            Record<?> record,
            RingBuffer<RecordEvent> ringBuffer,
            IntermediateQueueFlowLifeCycle intermediateQueueFlowLifeCycle,
            Counter putBlockedNs,
            Counter totalQueueSize,
            Counter queueSize,
            Counter flushSignalQueueSuccessTotal,
            Counter flushSignalQueueFailureTotal) {
        onData(
                record,
                ringBuffer,
                intermediateQueueFlowLifeCycle,
                putBlockedNs,
                totalQueueSize,
                queueSize,
                flushSignalQueueSuccessTotal,
                flushSignalQueueFailureTotal,
                () -> {});
    }

    /** Check the consumer before any side effects, including acknowledging a barrier. */
    public static void onData(
            Record<?> record,
            RingBuffer<RecordEvent> ringBuffer,
            IntermediateQueueFlowLifeCycle intermediateQueueFlowLifeCycle,
            Counter putBlockedNs,
            Counter totalQueueSize,
            Counter queueSize,
            Counter flushSignalQueueSuccessTotal,
            Counter flushSignalQueueFailureTotal,
            Runnable checkFailure) {
        checkFailure.run();

        if (record.getData() instanceof Barrier) {
            CheckpointBarrier barrier = (CheckpointBarrier) record.getData();
            intermediateQueueFlowLifeCycle.getRunningTask().ack(barrier);
            if (barrier.prepareClose(
                    intermediateQueueFlowLifeCycle.getRunningTask().getTaskLocation())) {
                intermediateQueueFlowLifeCycle.setPrepareClose(true);
            }
            publishRecord(record, ringBuffer, totalQueueSize, checkFailure);
        } else if (record.getData() instanceof Signal) {
            if (intermediateQueueFlowLifeCycle.getPrepareClose()) {
                return;
            }
            publishSignalRecord(
                    record,
                    ringBuffer,
                    totalQueueSize,
                    flushSignalQueueSuccessTotal,
                    flushSignalQueueFailureTotal);
        } else {
            if (intermediateQueueFlowLifeCycle.getPrepareClose()) {
                return;
            }
            publishDataRecord(
                    record,
                    ringBuffer,
                    intermediateQueueFlowLifeCycle,
                    putBlockedNs,
                    totalQueueSize,
                    queueSize,
                    checkFailure);
        }
    }

    /** A failed processor can release its last slot as it exits. Recheck before claiming it. */
    private static long nextSequence(
            RingBuffer<RecordEvent> ringBuffer, Counter putBlockedNs, Runnable checkFailure) {
        if (!ringBuffer.hasAvailableCapacity(1)) {
            long start = putBlockedNs == null ? 0 : System.nanoTime();
            do {
                checkFailure.run();
                if (Thread.currentThread().isInterrupted()) {
                    throw new CancellationException("Interrupted waiting for Disruptor capacity");
                }
                LockSupport.parkNanos(1L);
            } while (!ringBuffer.hasAvailableCapacity(1));
            if (putBlockedNs != null) {
                putBlockedNs.inc(System.nanoTime() - start);
            }
        }
        // Only the single producer can claim the available slot.
        checkFailure.run();
        return ringBuffer.next();
    }

    /** Publishes a barrier record without backpressure metrics, but tracks queue size. */
    private static void publishRecord(
            Record<?> record,
            RingBuffer<RecordEvent> ringBuffer,
            Counter totalQueueSize,
            Runnable checkFailure) {
        long sequence = nextSequence(ringBuffer, null, checkFailure);
        try {
            ringBuffer.get(sequence).setRecord(record);
        } finally {
            ringBuffer.publish(sequence);
            totalQueueSize.inc();
        }
    }

    /** Non-blocking publish for signal records; tracks success/failure via injected counters. */
    private static void publishSignalRecord(
            Record<?> record,
            RingBuffer<RecordEvent> ringBuffer,
            Counter totalQueueSize,
            Counter flushSignalQueueSuccessTotal,
            Counter flushSignalQueueFailureTotal) {
        boolean published = ringBuffer.tryPublishEvent((event, seq) -> event.setRecord(record));
        if (published) {
            totalQueueSize.inc();
            flushSignalQueueSuccessTotal.inc();
        } else {
            flushSignalQueueFailureTotal.inc();
        }
    }

    /** Publishes a data record with backpressure metrics and stain trace. */
    private static void publishDataRecord(
            Record<?> record,
            RingBuffer<RecordEvent> ringBuffer,
            IntermediateQueueFlowLifeCycle intermediateQueueFlowLifeCycle,
            Counter putBlockedNs,
            Counter totalQueueSize,
            Counter queueSize,
            Runnable checkFailure) {

        boolean metricsEnabled =
                intermediateQueueFlowLifeCycle != null
                        && intermediateQueueFlowLifeCycle.getRunningTask() != null
                        && intermediateQueueFlowLifeCycle.getRunningTask().isObservabilityEnabled();

        long sequence =
                nextSequence(ringBuffer, metricsEnabled ? putBlockedNs : null, checkFailure);
        try {
            RecordEvent recordEvent = ringBuffer.get(sequence);
            recordEvent.setRecord(record);
            if (record.getData() instanceof SeaTunnelRow) {
                SeaTunnelRow row = (SeaTunnelRow) record.getData();
                if (StainTraceUtils.hasPayload(row)) {
                    StainTraceUtils.appendIfPresent(
                            row,
                            StainTraceStage.QUEUE_IN,
                            intermediateQueueFlowLifeCycle.getRunningTask().getTaskID(),
                            System.currentTimeMillis(),
                            intermediateQueueFlowLifeCycle.getStainTraceMaxEntriesPerTrace(),
                            intermediateQueueFlowLifeCycle.getStainTraceEntriesTruncatedTotal());
                }
            }
        } finally {
            ringBuffer.publish(sequence);
            totalQueueSize.inc();
            if (metricsEnabled) {
                queueSize.inc();
            }
        }
    }
}
