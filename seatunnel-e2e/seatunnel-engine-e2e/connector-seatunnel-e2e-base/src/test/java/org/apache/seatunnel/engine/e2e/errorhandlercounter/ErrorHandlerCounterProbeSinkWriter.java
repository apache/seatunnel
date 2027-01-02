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

package org.apache.seatunnel.engine.e2e.errorhandlercounter;

import org.apache.seatunnel.api.common.error.RowErrorClassification;
import org.apache.seatunnel.api.common.error.SupportRowLevelErrorClassifier;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.common.sink.AbstractSinkWriter;

import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Writer of {@link ErrorHandlerCounterProbeSink}, the sink fixture of {@link
 * org.apache.seatunnel.engine.e2e.ErrorHandlerCounterLifecycleIT}.
 *
 * <p>The writer accepts rows and checkpoints unless the test targets it with one of two failures:
 *
 * <ul>
 *   <li>a writer targeted by {@link #armRowLevelFailure(int)} fails its first row once with {@link
 *       RowLevelFailure}. The writer is a {@link SupportRowLevelErrorClassifier} and classifies
 *       that exception as a row-level error, so the engine's error handler handles it (in {@code
 *       LOG} mode it is logged and the row is dropped) and the job keeps running. Every other
 *       exception, including {@link SystemFailure}, is classified as a system error and fails the
 *       task. This is the only way to make the engine's error-handler threshold counter advance by
 *       an exact, test-controlled amount.
 *   <li>writers targeted by {@link #armSystemFailure(int, boolean)} throw {@link SystemFailure}
 *       from every row they receive and from every checkpoint they prepare, so the attempt fails
 *       whether or not rows are still arriving. The failure is one-shot unless {@code persistent}
 *       is set, so the restored attempt either runs normally (one restore) or fails again until the
 *       retry budget is exhausted.
 * </ul>
 *
 * <p><b>Targets are writer instances.</b> Several jobs of the test run side by side in one engine,
 * and a writer cannot know its job, so a failure is never aimed at "the next row of any writer": a
 * long-running sibling would consume it. Every writer takes a serial number when the engine creates
 * it ({@link #WRITER_INSTANCES}), and the test derives the serial number of the writer a job is
 * about to get from the count before it submits the job, or from the count before the restore it
 * asks for.
 */
public class ErrorHandlerCounterProbeSinkWriter extends AbstractSinkWriter<SeaTunnelRow, Void>
        implements SupportRowLevelErrorClassifier<SeaTunnelRow> {

    /** No writer is targeted. */
    public static final int NO_TARGET = 0;

    /**
     * Serial number of the writer that fails its first row with a row-level error, or {@link
     * #NO_TARGET}. Read when a writer is created, so the test sets it before submitting the job.
     */
    public static final AtomicInteger ROW_LEVEL_FAILURE_TARGET = new AtomicInteger(NO_TARGET);

    /**
     * Every writer with a serial number at or above this value fails with a system error, or {@link
     * Integer#MAX_VALUE} when none is targeted. The lower bound covers the writer of the current
     * attempt and every writer of a later attempt of the same job, which is how a persistent
     * failure exhausts the retry budget of one job without touching any other.
     */
    public static final AtomicInteger SYSTEM_FAILURE_FROM_INSTANCE =
            new AtomicInteger(Integer.MAX_VALUE);

    /** Number of sink writers the engine created since the last {@link #reset()}. */
    public static final AtomicInteger WRITER_INSTANCES = new AtomicInteger();

    /** Number of rows written since the last {@link #reset()}. */
    public static final AtomicInteger WRITTEN_ROWS = new AtomicInteger();

    /** Number of row-level failures thrown since the last {@link #reset()}. */
    public static final AtomicInteger ROW_LEVEL_FAILURES = new AtomicInteger();

    /** Number of system failures thrown since the last {@link #armSystemFailure(int, boolean)}. */
    public static final AtomicInteger SYSTEM_FAILURES = new AtomicInteger();

    private static volatile boolean systemFailurePersistent = false;

    private final int writerInstance = WRITER_INSTANCES.incrementAndGet();

    /** True when this writer is the row-level failure target and has not failed its row yet. */
    private boolean rowLevelFailurePending = ROW_LEVEL_FAILURE_TARGET.get() == writerInstance;

    @Override
    public void write(SeaTunnelRow element) {
        if (rowLevelFailurePending) {
            rowLevelFailurePending = false;
            ROW_LEVEL_FAILURE_TARGET.compareAndSet(writerInstance, NO_TARGET);
            ROW_LEVEL_FAILURES.incrementAndGet();
            throw new RowLevelFailure(writerInstance);
        }
        failIfSystemFailureTargeted("write");
        WRITTEN_ROWS.incrementAndGet();
    }

    @Override
    public Optional<Void> prepareCommit() {
        failIfSystemFailureTargeted("prepareCommit");
        return Optional.empty();
    }

    private void failIfSystemFailureTargeted(String operation) {
        if (writerInstance < SYSTEM_FAILURE_FROM_INSTANCE.get()) {
            return;
        }
        if (!systemFailurePersistent) {
            SYSTEM_FAILURE_FROM_INSTANCE.set(Integer.MAX_VALUE);
        }
        SYSTEM_FAILURES.incrementAndGet();
        throw new SystemFailure(operation, writerInstance);
    }

    @Override
    public RowErrorClassification classifyRowError(Throwable t, SeaTunnelRow row) {
        return t instanceof RowLevelFailure
                ? RowErrorClassification.ROW_ERROR
                : RowErrorClassification.SYSTEM_ERROR;
    }

    @Override
    public void close() {}

    /**
     * Makes the writer with the given serial number fail its first row once with a row-level error
     * that the error handler must handle.
     *
     * @param writerInstance serial number the writer will take when the engine creates it
     */
    public static void armRowLevelFailure(int writerInstance) {
        ROW_LEVEL_FAILURES.set(0);
        ROW_LEVEL_FAILURE_TARGET.set(writerInstance);
    }

    /**
     * Makes every writer from the given serial number on fail with a system error.
     *
     * @param fromWriterInstance serial number of the first writer that must fail
     * @param persistent {@code true} to keep failing every later writer until {@link
     *     #disarmSystemFailure()}, {@code false} to stop after the first failure
     */
    public static void armSystemFailure(int fromWriterInstance, boolean persistent) {
        systemFailurePersistent = persistent;
        SYSTEM_FAILURES.set(0);
        SYSTEM_FAILURE_FROM_INSTANCE.set(fromWriterInstance);
    }

    /** Stops the system failure; a persistent failure would otherwise fail every later attempt. */
    public static void disarmSystemFailure() {
        SYSTEM_FAILURE_FROM_INSTANCE.set(Integer.MAX_VALUE);
        systemFailurePersistent = false;
    }

    /** Clears every counter and disarms every failure; called before the first job submission. */
    public static void reset() {
        ROW_LEVEL_FAILURE_TARGET.set(NO_TARGET);
        disarmSystemFailure();
        WRITER_INSTANCES.set(0);
        WRITTEN_ROWS.set(0);
        ROW_LEVEL_FAILURES.set(0);
        SYSTEM_FAILURES.set(0);
    }

    /** Serial number the next created writer takes; the writer of a job submitted right now. */
    public static int nextWriterInstance() {
        return WRITER_INSTANCES.get() + 1;
    }

    /** Row-level failure: handled by the error handler, the task keeps running. */
    static final class RowLevelFailure extends RuntimeException {
        RowLevelFailure(int writerInstance) {
            super(
                    "error-handler-counter-probe: injected row-level failure in writer instance "
                            + writerInstance);
        }
    }

    /** System failure: not handled by the error handler, the task fails. */
    static final class SystemFailure extends RuntimeException {
        SystemFailure(String operation, int writerInstance) {
            super(
                    "error-handler-counter-probe: injected system failure in "
                            + operation
                            + " of writer instance "
                            + writerInstance);
        }
    }
}
