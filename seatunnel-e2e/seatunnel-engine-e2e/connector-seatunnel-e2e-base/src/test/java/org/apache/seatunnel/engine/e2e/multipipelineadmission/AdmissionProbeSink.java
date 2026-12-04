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

package org.apache.seatunnel.engine.e2e.multipipelineadmission;

import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.common.sink.AbstractSimpleSink;

import java.io.IOException;

/**
 * Test-only sink used to observe whether a pipeline of a multi-pipeline job ever started.
 *
 * <p>The sink has no committer and no writer state, so the physical plan of a parallel-1 streaming
 * pipeline is one split enumerator, one source task and one sink task. The label option lets the
 * test tell the two pipelines of the target job apart in {@link AdmissionProbe}.
 */
public class AdmissionProbeSink extends AbstractSimpleSink<SeaTunnelRow, Void> {

    private final String label;

    public AdmissionProbeSink(String label) {
        this.label = label;
    }

    @Override
    public AdmissionProbeSinkWriter createWriter(SinkWriter.Context context) throws IOException {
        return new AdmissionProbeSinkWriter(label);
    }

    @Override
    public String getPluginName() {
        return AdmissionProbeSinkFactory.IDENTIFIER;
    }
}
