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

package org.apache.seatunnel.engine.e2e.checkpointpacing;

import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.common.sink.AbstractSimpleSink;
import org.apache.seatunnel.connectors.seatunnel.common.sink.AbstractSinkWriter;

/**
 * Test-only stateless sink without committers.
 *
 * <p>It persists every row it receives to a local text file so the test can prove the job is really
 * consuming data while the checkpoint pacing is measured, and it records for every checkpoint the
 * moment its barrier reached the writer (see {@link CheckpointBarrierRecorder}).
 *
 * <p>Having no committer keeps the pipeline down to a split enumerator plus one chained
 * source-and-sink task, so the barrier observation is local to the only task group that has to
 * acknowledge each checkpoint.
 */
public class CheckpointBarrierProbeSink extends AbstractSimpleSink<SeaTunnelRow, Void> {

    /** Key that identifies the barrier observations of this test. */
    private final String probeKey;

    /** Directory that receives one text file per writer instance. */
    private final String outputPath;

    public CheckpointBarrierProbeSink(String probeKey, String outputPath) {
        this.probeKey = probeKey;
        this.outputPath = outputPath;
    }

    @Override
    public AbstractSinkWriter<SeaTunnelRow, Void> createWriter(SinkWriter.Context context) {
        return new CheckpointBarrierProbeSinkWriter(context, probeKey, outputPath);
    }

    @Override
    public String getPluginName() {
        return CheckpointBarrierProbeSinkFactory.IDENTIFIER;
    }
}
