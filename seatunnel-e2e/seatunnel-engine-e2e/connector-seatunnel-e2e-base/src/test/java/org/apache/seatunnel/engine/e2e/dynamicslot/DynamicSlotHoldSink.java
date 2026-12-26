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

package org.apache.seatunnel.engine.e2e.dynamicslot;

import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.common.sink.AbstractSimpleSink;
import org.apache.seatunnel.connectors.seatunnel.common.sink.AbstractSinkWriter;

import java.io.IOException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Test-only sink that parks every writer on its first row until the test releases it.
 *
 * <p>{@code DynamicSlotLifecycleIT} uses the park to observe a job while all of its task groups are
 * deployed and running: in dynamic-slot mode the worker has to have created and assigned one slot
 * per task group before any row can be accepted, so the observation is a direct view of the
 * resource the engine granted. Releasing the gate lets the bounded source drain and the batch job
 * finish, which is when the worker must give the dynamically created slots back.
 *
 * <p>The sink itself is a passive fixture: it only counts accepted rows.
 */
public class DynamicSlotHoldSink extends AbstractSimpleSink<SeaTunnelRow, Void> {

    /** Row gate shared by every writer of the current job; replaced on each {@link #holdRows}. */
    private static volatile CountDownLatch rowGate = new CountDownLatch(0);

    private static final AtomicLong ROWS_WRITTEN = new AtomicLong();

    /** Arms the gate: writers created after this call park on their first row. */
    public static void holdRows() {
        rowGate = new CountDownLatch(1);
    }

    /** Releases every parked writer and leaves later writers unblocked. */
    public static void releaseRows() {
        rowGate.countDown();
    }

    public static long rowsWritten() {
        return ROWS_WRITTEN.get();
    }

    public static void resetRows() {
        ROWS_WRITTEN.set(0L);
    }

    @Override
    public AbstractSinkWriter<SeaTunnelRow, Void> createWriter(SinkWriter.Context context) {
        CountDownLatch gate = rowGate;
        return new HoldWriter(gate);
    }

    @Override
    public String getPluginName() {
        return DynamicSlotHoldSinkFactory.IDENTIFIER;
    }

    /** Writer that parks on the first row while the gate is closed, then counts rows. */
    private static final class HoldWriter extends AbstractSinkWriter<SeaTunnelRow, Void> {

        private final CountDownLatch gate;

        private HoldWriter(CountDownLatch gate) {
            this.gate = gate;
        }

        @Override
        public void write(SeaTunnelRow element) throws IOException {
            awaitUninterruptibly(gate);
            ROWS_WRITTEN.incrementAndGet();
        }

        @Override
        public void close() {}

        private static void awaitUninterruptibly(CountDownLatch gate) {
            boolean interrupted = false;
            while (true) {
                try {
                    gate.await();
                    break;
                } catch (InterruptedException e) {
                    interrupted = true;
                }
            }
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
