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

package org.apache.seatunnel.engine.e2e.threadshare;

import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.common.sink.AbstractSinkWriter;

import java.util.Optional;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Sink writer of the {@link CooperativeProbeSink} fixture.
 *
 * <p>Each writer records the thread of every {@link #write(SeaTunnelRow)} call and the number of
 * rows it accepted. {@link #WRITERS} holds every writer the engine created, in creation order, so
 * the size of that queue is the number of deployments of the pipeline, i.e. the observable retry
 * budget. {@link #ARMED} makes the writer fail its next {@link #prepareCommit()}: every deployment
 * of a streaming pipeline keeps receiving checkpoint barriers, so the failure is deterministic
 * whether or not rows are still arriving. A failed preparation is an ordinary task failure that
 * consumes the pipeline retry budget.
 *
 * <p>{@link #ARMED} is test-global: the test must call {@link #reset()} before submitting a job and
 * again after every job it submitted has stopped.
 */
public class CooperativeProbeSinkWriter extends AbstractSinkWriter<SeaTunnelRow, Void> {

    public static final AtomicBoolean ARMED = new AtomicBoolean(false);

    public static final Queue<CooperativeProbeSinkWriter> WRITERS = new ConcurrentLinkedQueue<>();

    private static final AtomicInteger SEQUENCE = new AtomicInteger();

    private final int instance = SEQUENCE.incrementAndGet();

    private final Set<Long> writeThreads = ConcurrentHashMap.newKeySet();

    private final AtomicInteger rows = new AtomicInteger();

    CooperativeProbeSinkWriter() {
        WRITERS.add(this);
    }

    @Override
    public void write(SeaTunnelRow element) {
        writeThreads.add(Thread.currentThread().getId());
        rows.incrementAndGet();
    }

    /** Fails the checkpoint of this deployment once the test has armed the writer. */
    @Override
    public Optional<Void> prepareCommit() {
        if (ARMED.get()) {
            throw new IllegalStateException(
                    "cooperative-probe-sink: injected checkpoint failure in writer instance "
                            + instance);
        }
        return Optional.empty();
    }

    @Override
    public void close() {}

    public int getInstance() {
        return instance;
    }

    public Set<Long> getWriteThreads() {
        return writeThreads;
    }

    public int getRows() {
        return rows.get();
    }

    public static void reset() {
        ARMED.set(false);
        WRITERS.clear();
        SEQUENCE.set(0);
    }
}
