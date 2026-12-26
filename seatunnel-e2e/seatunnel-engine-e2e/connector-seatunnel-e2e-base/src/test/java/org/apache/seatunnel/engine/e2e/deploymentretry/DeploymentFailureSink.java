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

import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.common.sink.AbstractSimpleSink;
import org.apache.seatunnel.connectors.seatunnel.common.sink.AbstractSinkWriter;

/**
 * Test-only sink whose writer creation can be made to fail for a configured number of deployments.
 *
 * <p>{@code SinkWriter} creation runs inside {@code SinkFlowLifeCycle#restoreState}, which the
 * master invokes for the initial deployment (with an empty state list) and again after every
 * pipeline restore. A throw here is therefore a real deployment-time failure of the pipeline, not a
 * data-processing failure: the task group never reaches {@code RUNNING} and the master has to
 * decide whether the pipeline restore budget set by {@code job.retry.times} still allows another
 * attempt. That decision is the contract under test.
 */
public class DeploymentFailureSink extends AbstractSimpleSink<SeaTunnelRow, Void> {

    @Override
    public AbstractSinkWriter<SeaTunnelRow, Void> createWriter(SinkWriter.Context context) {
        DeploymentFailureProbe.beforeCreateWriter();
        DeploymentFailureProbe.writerOpened();
        return new DeploymentFailureSinkWriter();
    }

    @Override
    public String getPluginName() {
        return DeploymentFailureSinkFactory.IDENTIFIER;
    }
}
