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
 */
public class RestoreMetricsProbeSinkWriter extends AbstractSinkWriter<SeaTunnelRow, Void> {

    private final RestoreMetricsProbe.SinkState state;
    private final int failAfterRows;
    private final long writeIntervalMs;

    private int rowsWrittenByThisWriter;

    public RestoreMetricsProbeSinkWriter(ReadonlyConfig config) {
        String label = config.get(RestoreMetricsProbeSinkFactory.SINK_LABEL);
        this.state = RestoreMetricsProbe.of(label);
        this.failAfterRows = config.get(RestoreMetricsProbeSinkFactory.FAIL_AFTER_ROWS);
        this.writeIntervalMs = config.get(RestoreMetricsProbeSinkFactory.WRITE_INTERVAL_MS);
        this.state.writerOpened();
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
