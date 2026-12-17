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
import org.apache.seatunnel.engine.server.task.group.queue.disruptor.RecordEvent;
import org.apache.seatunnel.engine.server.task.group.queue.disruptor.RecordEventHandler;
import org.apache.seatunnel.engine.server.task.group.queue.disruptor.RecordEventProducer;

import com.lmax.disruptor.dsl.Disruptor;

import java.io.IOException;

public class IntermediateDisruptor extends AbstractIntermediateQueue<Disruptor<RecordEvent>> {

    private final Counter totalIntermediateQueueSize;
    private final Counter intermediateQueueSize;
    private final Counter putBlockedNs;
    private final Counter flushSignalQueueSuccessTotal;
    private final Counter flushSignalQueueFailureTotal;

    public IntermediateDisruptor(
            Disruptor<RecordEvent> queue,
            Counter totalIntermediateQueueSize,
            Counter intermediateQueueSize,
            Counter putBlockedNs,
            Counter flushSignalQueueSuccessTotal,
            Counter flushSignalQueueFailureTotal) {
        super(queue);
        this.totalIntermediateQueueSize = totalIntermediateQueueSize;
        this.intermediateQueueSize = intermediateQueueSize;
        this.putBlockedNs = putBlockedNs;
        this.flushSignalQueueSuccessTotal = flushSignalQueueSuccessTotal;
        this.flushSignalQueueFailureTotal = flushSignalQueueFailureTotal;
    }

    private boolean consumerRegistered;
    private volatile boolean started;

    @Override
    public void received(Record<?> record) {
        RecordEventProducer.onData(
                record,
                getIntermediateQueue().getRingBuffer(),
                getIntermediateQueueFlowLifeCycle(),
                putBlockedNs,
                totalIntermediateQueueSize,
                intermediateQueueSize,
                flushSignalQueueSuccessTotal,
                flushSignalQueueFailureTotal);
    }

    /** Disruptor initializes a new consumer at the current cursor, skipping earlier records. */
    @Override
    public void registerConsumer(Collector<Record<?>> collector) {
        if (consumerRegistered) {
            return;
        }
        getIntermediateQueue()
                .handleEventsWith(
                        new RecordEventHandler(
                                getRunningTask(),
                                collector,
                                getIntermediateQueueFlowLifeCycle(),
                                totalIntermediateQueueSize,
                                intermediateQueueSize));
        consumerRegistered = true;
    }

    @Override
    public void collect(Collector<Record<?>> collector) throws Exception {
        if (started) {
            Thread.sleep(100);
            return;
        }
        // Standalone callers can still start consumption directly through collect().
        registerConsumer(collector);
        getIntermediateQueue().start();
        started = true;
    }

    @Override
    public void close() throws IOException {
        // Both ends share the Disruptor. Only the consumer that started it can drain the backlog.
        if (started) {
            getIntermediateQueue().shutdown();
        }
    }
}
