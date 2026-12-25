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
import org.apache.seatunnel.api.common.metrics.MetricNames;
import org.apache.seatunnel.api.signal.FlushSignal;
import org.apache.seatunnel.api.table.type.Record;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.transform.Collector;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointType;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointBarrier;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;
import org.apache.seatunnel.engine.server.task.SeaTunnelTask;
import org.apache.seatunnel.engine.server.task.flow.IntermediateQueueFlowLifeCycle;
import org.apache.seatunnel.engine.server.task.group.TaskGroupWithIntermediateDisruptor;
import org.apache.seatunnel.engine.server.task.group.queue.IntermediateDisruptor;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import com.lmax.disruptor.RingBuffer;
import com.lmax.disruptor.Sequence;

import java.time.Duration;
import java.util.Collections;

class RecordEventProducerTest {

    private static final int CAPACITY = 16;
    private static final long QUEUE_ID = 7L;
    private static final TaskLocation TASK_LOCATION =
            new TaskLocation(new TaskGroupLocation(1L, 1, 1L), 1L, 1);

    private final SeaTunnelMetricsContext metrics = new SeaTunnelMetricsContext();
    private final Counter putBlockedNs =
            metrics.counter(MetricNames.INTERMEDIATE_QUEUE_PUT_BLOCKED_NANOS + "#" + QUEUE_ID);
    private final Counter totalQueueSize = metrics.counter(MetricNames.INTERMEDIATE_QUEUE_SIZE);
    private final Counter queueSize =
            metrics.counter(MetricNames.INTERMEDIATE_QUEUE_SIZE + "#" + QUEUE_ID);
    private final Counter signalSuccess =
            metrics.counter(MetricNames.FLUSH_SIGNAL_QUEUE_SUCCESS_TOTAL);
    private final Counter signalFailure =
            metrics.counter(MetricNames.FLUSH_SIGNAL_QUEUE_FAILURE_TOTAL);
    private final SeaTunnelTask task = Mockito.mock(SeaTunnelTask.class);
    private final Sequence consumed = new Sequence(-1L);
    private RingBuffer<RecordEvent> ringBuffer;
    private IntermediateQueueFlowLifeCycle<?> flow;
    private IntermediateQueueFlowLifeCycle<?> consumerFlow;

    @BeforeEach
    void setUp() {
        Mockito.when(task.getTaskLocation()).thenReturn(TASK_LOCATION);
        Mockito.when(task.isObservabilityEnabled()).thenReturn(true);
        TaskGroupWithIntermediateDisruptor group =
                new TaskGroupWithIntermediateDisruptor(
                        TASK_LOCATION.getTaskGroupLocation(), "test", Collections.emptyList());
        group.init();
        // Zeta shares the ring and counters, but each side has its own close state.
        IntermediateDisruptor producer =
                (IntermediateDisruptor) group.getQueueCache(QUEUE_ID, CAPACITY, metrics);
        flow = new IntermediateQueueFlowLifeCycle<>(task, new CompletableFuture<>(), producer);
        consumerFlow =
                new IntermediateQueueFlowLifeCycle<>(
                        task,
                        new CompletableFuture<>(),
                        group.getQueueCache(QUEUE_ID, CAPACITY, metrics));
        ringBuffer = producer.getIntermediateQueue().getRingBuffer();
        ringBuffer.addGatingSequences(consumed);
    }

    @Test
    void signalIsPublishedWhenCapacityAvailable() {
        long seqBefore = ringBuffer.getCursor();
        flow.received(new Record<>(FlushSignal.of(1L, 42L)));

        long seqAfter = ringBuffer.getCursor();
        Assertions.assertEquals(seqBefore + 1, seqAfter, "signal should advance cursor by 1");
        RecordEvent event = ringBuffer.get(seqAfter);
        Assertions.assertInstanceOf(
                FlushSignal.class,
                event.getRecord().getData(),
                "published event must carry FlushSignal");
        assertQueueSizes(1L, 1L);
        Assertions.assertEquals(1L, signalSuccess.getCount());
        Assertions.assertEquals(0L, signalFailure.getCount());
        Assertions.assertEquals(0L, putBlockedNs.getCount());
    }

    @Test
    void signalIsDroppedSilentlyWhenRingBufferIsFull() {
        fillWithData();
        long cursorBefore = ringBuffer.getCursor();

        try {
            Assertions.assertTimeoutPreemptively(
                    Duration.ofSeconds(5),
                    () -> flow.received(new Record<>(FlushSignal.of(1L, 42L))));
        } finally {
            // Unblock a regressed blocking publisher even if it ignores interrupts.
            consumed.set(cursorBefore);
        }

        Assertions.assertEquals(
                cursorBefore,
                ringBuffer.getCursor(),
                "cursor must not advance when signal was dropped");
        assertQueueSizes(CAPACITY, CAPACITY);
        Assertions.assertEquals(0L, signalSuccess.getCount());
        Assertions.assertEquals(1L, signalFailure.getCount());
        Assertions.assertEquals(0L, putBlockedNs.getCount());
    }

    @Test
    void dataAndSignalsAreDroppedDuringPrepareClose() {
        flow.setPrepareClose(true);
        long cursorBefore = ringBuffer.getCursor();

        flow.received(new Record<>(new SeaTunnelRow(new Object[] {"v"})));
        flow.received(new Record<>(FlushSignal.of(1L, 42L)));

        Assertions.assertEquals(
                cursorBefore,
                ringBuffer.getCursor(),
                "data and signals must be dropped during prepareClose");
        assertQueueSizes(0L, 0L);
    }

    @Test
    void finalBarrierClosesEachSideAfterEarlierSignals() throws Exception {
        CheckpointBarrier closeBarrier =
                new CheckpointBarrier(
                        1L, System.currentTimeMillis(), CheckpointType.COMPLETED_POINT_TYPE);

        flow.received(new Record<>(FlushSignal.of(1L, 42L)));
        flow.received(new Record<>(closeBarrier));

        Assertions.assertTrue(flow.getPrepareClose(), "prepareClose should be true after barrier");
        Mockito.verify(task).ack(closeBarrier);
        Assertions.assertFalse(consumerFlow.getPrepareClose());
        assertQueueSizes(2L, 2L);
        Assertions.assertEquals(0L, putBlockedNs.getCount());
        drain();
        Assertions.assertTrue(consumerFlow.getPrepareClose());
        assertQueueSizes(0L, 0L);
    }

    @Test
    void disabledObservabilityOnlyTracksTotalQueueSize() throws Exception {
        Mockito.when(task.isObservabilityEnabled()).thenReturn(false);
        flow.received(new Record<>(new CheckpointBarrier(1L, 0L, CheckpointType.CHECKPOINT_TYPE)));
        flow.received(new Record<>(FlushSignal.of(1L, 42L)));

        assertQueueSizes(2L, 0L);
        Assertions.assertEquals(1L, signalSuccess.getCount());
        drain();
        assertQueueSizes(0L, 0L);
    }

    @Test
    void drainingSignalsRestoresBothQueueSizes() throws Exception {
        for (int i = 0; i < 3; i++) {
            flow.received(new Record<>(FlushSignal.of(1L, i)));
        }
        drain();
        assertQueueSizes(0L, 0L);
    }

    @Test
    void fullQueueAfterCheckpointsReportsAllOccupiedSlots() throws Exception {
        for (int i = 0; i < CAPACITY; i++) {
            flow.received(
                    new Record<>(new CheckpointBarrier(i, 0L, CheckpointType.CHECKPOINT_TYPE)));
        }
        drain();
        fillWithData();
        assertQueueSizes(CAPACITY, CAPACITY);
        drain();
        assertQueueSizes(0L, 0L);
    }

    private void fillWithData() {
        for (int i = 0; i < CAPACITY; i++) {
            flow.received(new Record<>(new SeaTunnelRow(new Object[] {i})));
        }
        Assertions.assertEquals(0L, ringBuffer.remainingCapacity());
    }

    @SuppressWarnings("unchecked")
    private void drain() throws Exception {
        // Drive the real handler synchronously so no background consumer races the assertions.
        RecordEventHandler handler =
                new RecordEventHandler(
                        task,
                        Mockito.mock(Collector.class),
                        consumerFlow,
                        totalQueueSize,
                        queueSize);
        long cursor = ringBuffer.getCursor();
        for (long seq = consumed.get() + 1; seq <= cursor; seq++) {
            handler.onEvent(ringBuffer.get(seq), seq, seq == cursor);
        }
        consumed.set(cursor);
    }

    private void assertQueueSizes(long total, long perQueue) {
        Assertions.assertEquals(total, totalQueueSize.getCount());
        Assertions.assertEquals(perQueue, queueSize.getCount());
    }
}
