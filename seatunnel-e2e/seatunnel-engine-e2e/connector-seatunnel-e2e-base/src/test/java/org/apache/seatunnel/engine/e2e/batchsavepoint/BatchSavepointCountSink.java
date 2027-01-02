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

package org.apache.seatunnel.engine.e2e.batchsavepoint;

import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.common.sink.AbstractSimpleSink;
import org.apache.seatunnel.connectors.seatunnel.common.sink.AbstractSinkWriter;

/**
 * Test-only sink used by {@link BatchSavepointRestoreCheckpointDisabledIT}.
 *
 * <p>It has no committer and no writer state: every writer instance appends the rows it receives to
 * its own file in {@code output_path}, which lets the test attribute the rows written by each job
 * incarnation to that incarnation. It adds no Transform, SQL or connector behaviour of its own, and
 * deliberately no delay, so the savepoint window is controlled by the source fixture instead of by
 * how fast this sink happens to consume rows.
 */
public class BatchSavepointCountSink extends AbstractSimpleSink<SeaTunnelRow, Void> {

    private final String outputPath;

    public BatchSavepointCountSink(String outputPath) {
        this.outputPath = outputPath;
    }

    @Override
    public AbstractSinkWriter<SeaTunnelRow, Void> createWriter(SinkWriter.Context context) {
        return new BatchSavepointCountSinkWriter(context, outputPath);
    }

    @Override
    public String getPluginName() {
        return BatchSavepointCountSinkFactory.IDENTIFIER;
    }
}
