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

package org.apache.seatunnel.engine.e2e.failedjobrestore;

import org.apache.seatunnel.api.sink.SeaTunnelSink;
import org.apache.seatunnel.api.sink.SinkCommitter;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import java.util.List;
import java.util.Optional;

/**
 * Test-only sink fixture for {@link org.apache.seatunnel.engine.e2e.FailedJobCheckpointRestoreIT}.
 *
 * <p>The sink applies backpressure (a short sleep per row) so periodic checkpoints keep completing
 * while the job runs, and it can be armed to throw once on a later row, failing the job
 * permanently. It has no committer, no commit info and no state, so the job's only recovery point
 * is the engine checkpoint.
 */
public class FailOnceSink implements SeaTunnelSink<SeaTunnelRow, Void, Void, Void> {

    @Override
    public String getPluginName() {
        return FailOnceSinkFactory.IDENTIFIER;
    }

    @Override
    public SinkWriter<SeaTunnelRow, Void, Void> createWriter(SinkWriter.Context context) {
        return new FailOnceSinkWriter();
    }

    @Override
    public SinkWriter<SeaTunnelRow, Void, Void> restoreWriter(
            SinkWriter.Context context, List<Void> states) {
        return new FailOnceSinkWriter();
    }

    @Override
    public Optional<SinkCommitter<Void>> createCommitter() {
        return Optional.empty();
    }
}
