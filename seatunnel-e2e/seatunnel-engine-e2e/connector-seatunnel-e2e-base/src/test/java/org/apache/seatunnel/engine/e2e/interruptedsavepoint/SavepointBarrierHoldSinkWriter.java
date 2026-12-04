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

package org.apache.seatunnel.engine.e2e.interruptedsavepoint;

import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.common.sink.AbstractSinkWriter;

import java.util.Optional;

/**
 * Writer of {@link SavepointBarrierHoldSink}. It discards the rows it receives so that the sink
 * never delays the barrier, and parks inside {@link #prepareCommit(long)} on the barrier of the
 * checkpoint id it is acknowledging.
 *
 * <p>{@code prepareCommit(long)} is called by {@code SinkFlowLifeCycle#processCheckpointBarrier}
 * with the id of the barrier that is currently being acknowledged, before the task reports the
 * acknowledgement to the master. Parking here therefore freezes the pipeline with exactly one
 * checkpoint barrier received but not acknowledged, and the checkpoint id it reports is the
 * identity of that specific barrier.
 */
public class SavepointBarrierHoldSinkWriter extends AbstractSinkWriter<SeaTunnelRow, Void> {

    private final String holdKey;

    public SavepointBarrierHoldSinkWriter(String holdKey) {
        this.holdKey = holdKey;
    }

    @Override
    public void write(SeaTunnelRow element) {
        // The rows are irrelevant: the test only observes checkpoint barriers on this sink.
    }

    @Override
    public Optional<Void> prepareCommit(long checkpointId) {
        SavepointBarrierHoldGate.awaitBarrierRelease(holdKey, checkpointId);
        return Optional.empty();
    }

    @Override
    public void close() {
        // No resources to release.
    }
}
