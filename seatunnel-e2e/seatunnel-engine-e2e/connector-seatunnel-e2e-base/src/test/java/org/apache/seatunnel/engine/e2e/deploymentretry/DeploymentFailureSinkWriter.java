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

package org.apache.seatunnel.engine.e2e.deploymentretry;

import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.common.sink.AbstractSinkWriter;

import java.io.IOException;

/**
 * Writer of {@link DeploymentFailureSink}.
 *
 * <p>It holds no output state on purpose: the contract under test is the engine's decision to
 * restore a pipeline whose task group could not be deployed, so the writer only proves that after
 * the recovery the pipeline really runs and consumes rows. Every observation is reported to {@link
 * DeploymentFailureProbe} for the test to assert on.
 */
public class DeploymentFailureSinkWriter extends AbstractSinkWriter<SeaTunnelRow, Void> {

    private volatile boolean closed;

    @Override
    public void write(SeaTunnelRow element) throws IOException {
        DeploymentFailureProbe.rowWritten();
    }

    @Override
    public void close() throws IOException {
        if (!closed) {
            closed = true;
            DeploymentFailureProbe.writerClosed();
        }
    }
}
