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

package org.apache.seatunnel.engine.e2e.stalecheckpoint;

import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.common.sink.AbstractSinkWriter;

import java.io.IOException;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Sink writer whose failure is controlled by the test.
 *
 * <p>While {@link #ARMED} is {@code false} the writer accepts rows and checkpoints, so the pipeline
 * can reach {@code RUNNING} and complete real checkpoints. Once the test arms it, the next {@link
 * #snapshotState(long)} call fails. Failing on the checkpoint barrier instead of on a row keeps the
 * injection independent of whether the source still has data to read: the periodic scheduler keeps
 * reaching the sink for as long as the job runs. With {@code job.retry.times = 0} the checkpoint
 * failure drives the pipeline and the job to a terminal state. {@link #WRITER_INSTANCES} counts how
 * many times the engine created a writer, i.e. how many deployments the pipeline had.
 */
public class StaleCheckpointFailingSinkWriter extends AbstractSinkWriter<SeaTunnelRow, Void> {

    public static final AtomicBoolean ARMED = new AtomicBoolean(false);

    public static final AtomicInteger WRITER_INSTANCES = new AtomicInteger();

    public static final AtomicInteger WRITTEN_ROWS = new AtomicInteger();

    private final int writerInstance = WRITER_INSTANCES.incrementAndGet();

    @Override
    public void write(SeaTunnelRow element) {
        WRITTEN_ROWS.incrementAndGet();
    }

    @Override
    public List<Void> snapshotState(long checkpointId) throws IOException {
        if (ARMED.get()) {
            throw new IOException(
                    "stale-checkpoint-failing-sink: injected snapshot failure for checkpoint "
                            + checkpointId
                            + " in writer instance "
                            + writerInstance);
        }
        return Collections.emptyList();
    }

    @Override
    public void close() {
        // Nothing to release.
    }

    public static void arm() {
        ARMED.set(true);
    }

    public static void reset() {
        ARMED.set(false);
        WRITER_INSTANCES.set(0);
        WRITTEN_ROWS.set(0);
    }
}
