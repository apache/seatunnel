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

package org.apache.seatunnel.engine.e2e.restoremetrics;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.common.sink.AbstractSinkWriter;

import java.io.IOException;

/**
 * Writes rows slowly and fails the first writer of a sink label after a configured number of rows.
 *
 * <p>The slow pace keeps the sink written-row metric growing by a handful of rows per second, so a
 * test can observe whether the metric of a restored pipeline starts over or continues from the
 * counts of the failed attempt.
 *
 * <p>The writer of the restored attempt additionally holds its progress before the write that
 * follows {@link RestoreMetricsProbe#PARK_AFTER_ROWS} successful writes, so the test can read the
 * restored attempt's metrics while the attempt is still at a known small row count.
 */
public class RestoreMetricsProbeSinkWriter extends AbstractSinkWriter<SeaTunnelRow, Void> {

    private final RestoreMetricsProbe.SinkState state;
    private final int writerOrdinal;
    private final int failAfterRows;
    private final long writeIntervalMs;

    private int rowsWrittenByThisWriter;

    public RestoreMetricsProbeSinkWriter(ReadonlyConfig config) {
        String label = config.get(RestoreMetricsProbeSinkFactory.SINK_LABEL);
        this.state = RestoreMetricsProbe.of(label);
        this.writerOrdinal = this.state.writerOpened();
        this.failAfterRows = config.get(RestoreMetricsProbeSinkFactory.FAIL_AFTER_ROWS);
        this.writeIntervalMs = config.get(RestoreMetricsProbeSinkFactory.WRITE_INTERVAL_MS);
    }

    @Override
    public void write(SeaTunnelRow element) throws IOException {
        if (writeIntervalMs > 0) {
            try {
                Thread.sleep(writeIntervalMs);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException("Interrupted while pacing the probe sink", e);
            }
        }
        if (writerOrdinal == RestoreMetricsProbe.RESTORED_WRITER_ORDINAL
                && rowsWrittenByThisWriter == RestoreMetricsProbe.PARK_AFTER_ROWS) {
            // Hold the restored attempt before this row is written. The park happens here, after
            // the engine created the writer and its metrics context, so it cannot prevent the
            // metrics from being initialised; it only stops the row counter from running away
            // before the test has read the low-value phase of the new attempt.
            state.parkRestoredWriter(rowsWrittenByThisWriter);
        }
        rowsWrittenByThisWriter++;
        if (failAfterRows > 0
                && rowsWrittenByThisWriter >= failAfterRows
                && state.fireFailureOnce()) {
            throw new IOException(
                    String.format(
                            "probe sink fails on purpose after %s rows of this attempt",
                            rowsWrittenByThisWriter));
        }
    }

    @Override
    public void close() {}
}
