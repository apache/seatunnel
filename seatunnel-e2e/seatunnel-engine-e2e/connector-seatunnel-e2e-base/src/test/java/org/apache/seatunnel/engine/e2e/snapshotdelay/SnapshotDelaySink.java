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

package org.apache.seatunnel.engine.e2e.snapshotdelay;

import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.common.sink.AbstractSimpleSink;
import org.apache.seatunnel.connectors.seatunnel.common.sink.AbstractSinkWriter;

/**
 * Test-only sink without committers or writer state. Its writer acknowledges every checkpoint
 * barrier only after a configurable delay in {@code snapshotState}, which is used by {@code
 * MultiPipelineSavepointRestoreIT} to make one pipeline of a two-pipeline job checkpoint more
 * slowly than its sibling and therefore reach lower checkpoint ids.
 *
 * <p>Every barrier that reaches the writer is recorded in {@link SnapshotDelayProbe} under the
 * configured record key, so the test can observe the first checkpoint id of each pipeline after a
 * restore without relying on the engine's client checkpoint-history protocol.
 *
 * <p>The sink is deliberately row-agnostic: it only needs to be a real sink task in the pipeline so
 * that the checkpoint barrier travels through a real writer.
 */
public class SnapshotDelaySink extends AbstractSimpleSink<SeaTunnelRow, Void> {

    private final long snapshotHoldMs;

    private final String recordKey;

    public SnapshotDelaySink(long snapshotHoldMs, String recordKey) {
        this.snapshotHoldMs = snapshotHoldMs;
        this.recordKey = recordKey;
    }

    @Override
    public AbstractSinkWriter<SeaTunnelRow, Void> createWriter(SinkWriter.Context context) {
        return new SnapshotDelaySinkWriter(snapshotHoldMs, recordKey);
    }

    @Override
    public String getPluginName() {
        return SnapshotDelaySinkFactory.IDENTIFIER;
    }
}
