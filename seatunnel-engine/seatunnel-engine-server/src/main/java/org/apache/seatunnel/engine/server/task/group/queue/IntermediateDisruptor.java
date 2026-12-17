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

package org.apache.seatunnel.engine.server.task.group.queue;

import org.apache.seatunnel.api.common.metrics.Counter;
import org.apache.seatunnel.api.table.type.Record;
import org.apache.seatunnel.api.transform.Collector;
import org.apache.seatunnel.engine.common.utils.ExceptionUtil;
import org.apache.seatunnel.engine.server.task.group.queue.disruptor.RecordEvent;
import org.apache.seatunnel.engine.server.task.group.queue.disruptor.RecordEventHandler;
import org.apache.seatunnel.engine.server.task.group.queue.disruptor.RecordEventProducer;

import com.lmax.disruptor.ExceptionHandler;
import com.lmax.disruptor.RingBuffer;
import com.lmax.disruptor.TimeoutException;
import com.lmax.disruptor.dsl.Disruptor;

import java.io.IOException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

public class IntermediateDisruptor extends AbstractIntermediateQueue<Disruptor<RecordEvent>> {

    private final QueueState queueState;

    public IntermediateDisruptor(
            Disruptor<RecordEvent> queue,
            Counter totalIntermediateQueueSize,
            Counter intermediateQueueSize,
            Counter putBlockedNs,
            Counter flushSignalQueueSuccessTotal,
            Counter flushSignalQueueFailureTotal) {
        this(
                new QueueState(
                        queue,
                        totalIntermediateQueueSize,
                        intermediateQueueSize,
                        putBlockedNs,
                        flushSignalQueueSuccessTotal,
                        flushSignalQueueFailureTotal));
    }

    public IntermediateDisruptor(QueueState queueState) {
        super(queueState.disruptor);
        this.queueState = queueState;
    }

    private volatile boolean isExecuted;

    @Override
    public void received(Record<?> record) {
        RecordEventProducer.onData(
                record,
                getIntermediateQueue().getRingBuffer(),
                getIntermediateQueueFlowLifeCycle(),
                queueState.putBlockedNs,
                queueState.totalQueueSize,
                queueState.queueSize,
                queueState.flushSignalQueueSuccessTotal,
                queueState.flushSignalQueueFailureTotal,
                queueState.checkFailure);
    }

    @Override
    public void collect(Collector<Record<?>> collector) throws Exception {
        queueState.throwIfFailed();
        if (!isExecuted) {
            getIntermediateQueue().setDefaultExceptionHandler(queueState);
            getIntermediateQueue()
                    .handleEventsWith(
                            new RecordEventHandler(
                                    getRunningTask(),
                                    collector,
                                    getIntermediateQueueFlowLifeCycle(),
                                    queueState.totalQueueSize,
                                    queueState.queueSize));
            getIntermediateQueue().start();
            isExecuted = true;
        } else {
            Thread.sleep(100);
        }
        queueState.throwIfFailed();
    }

    @Override
    public boolean isReadyToClose() {
        RingBuffer<RecordEvent> ringBuffer = getIntermediateQueue().getRingBuffer();
        boolean drained = ringBuffer.getCursor() == ringBuffer.getMinimumGatingSequence();
        // Check after reading the sequence: a failed processor can release its last slot on exit.
        queueState.throwIfFailed();
        return drained;
    }

    @Override
    public void close() throws IOException {
        // A consumer can fail while another wrapper is already waiting for the queue to drain.
        while (queueState.failure.get() == null) {
            try {
                getIntermediateQueue().shutdown(100, TimeUnit.MILLISECONDS);
                return;
            } catch (TimeoutException draining) {
                // Continue draining only while the consumer can still make progress.
            }
        }
    }

    /** The producer and consumer have separate flow lifecycles but share one terminal failure. */
    public static final class QueueState implements ExceptionHandler<RecordEvent> {
        private final Disruptor<RecordEvent> disruptor;
        private final Counter totalQueueSize;
        private final Counter queueSize;
        private final Counter putBlockedNs;
        private final Counter flushSignalQueueSuccessTotal;
        private final Counter flushSignalQueueFailureTotal;
        private final AtomicReference<Throwable> failure = new AtomicReference<>();
        private final Runnable checkFailure = this::throwIfFailed;

        public QueueState(
                Disruptor<RecordEvent> disruptor,
                Counter totalQueueSize,
                Counter queueSize,
                Counter putBlockedNs,
                Counter flushSignalQueueSuccessTotal,
                Counter flushSignalQueueFailureTotal) {
            this.disruptor = disruptor;
            this.totalQueueSize = totalQueueSize;
            this.queueSize = queueSize;
            this.putBlockedNs = putBlockedNs;
            this.flushSignalQueueSuccessTotal = flushSignalQueueSuccessTotal;
            this.flushSignalQueueFailureTotal = flushSignalQueueFailureTotal;
        }

        private void throwIfFailed() {
            Throwable cause = failure.get();
            if (cause != null) {
                ExceptionUtil.sneakyThrow(cause);
            }
        }

        private void fail(Throwable cause) {
            if (failure.compareAndSet(null, cause)) {
                // Halt before the processor can fetch another batch, even if records are queued.
                disruptor.halt();
            }
        }

        @Override
        public void handleEventException(Throwable cause, long sequence, RecordEvent event) {
            fail(cause);
        }

        @Override
        public void handleOnStartException(Throwable cause) {
            fail(cause);
        }

        @Override
        public void handleOnShutdownException(Throwable cause) {
            fail(cause);
        }
    }
}
