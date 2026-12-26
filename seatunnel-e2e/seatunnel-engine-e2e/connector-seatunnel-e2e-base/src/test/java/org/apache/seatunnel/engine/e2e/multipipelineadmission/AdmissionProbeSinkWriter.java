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

import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.common.sink.AbstractSinkWriter;

import java.io.IOException;

/**
 * Row-counting test writer.
 *
 * <p>It records the fact that its pipeline was deployed and started executing, which is exactly
 * what must not happen for a pipeline whose sibling pipeline could not be fully resourced.
 */
public class AdmissionProbeSinkWriter extends AbstractSinkWriter<SeaTunnelRow, Void> {

    private final String label;

    public AdmissionProbeSinkWriter(String label) {
        this.label = label;
        AdmissionProbe.onWriterOpened(label);
    }

    @Override
    public void write(SeaTunnelRow element) throws IOException {
        AdmissionProbe.onRowWritten(label);
    }

    @Override
    public void close() throws IOException {
        // nothing to release
    }
}
