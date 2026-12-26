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

package org.apache.seatunnel.engine.server.task.operation;

import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.observability.cdc.CdcProgressEnvelope;
import org.apache.seatunnel.engine.server.observability.cdc.CdcProgressOwner;
import org.apache.seatunnel.engine.server.observability.cdc.CdcProgressService;
import org.apache.seatunnel.engine.server.serializable.TaskDataSerializerHook;

import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.IdentifiedDataSerializable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

/** Sends the latest worker-local CDC progress reports to the master. */
public class ReportCdcProgressOperation extends TracingOperation
        implements IdentifiedDataSerializable {

    private List<CdcProgressEnvelope<?>> reports;

    public ReportCdcProgressOperation() {}

    public ReportCdcProgressOperation(List<? extends CdcProgressEnvelope<?>> reports) {
        this.reports = new ArrayList<>(reports);
    }

    @Override
    public void runInternal() throws Exception {
        SeaTunnelServer seaTunnelServer = getService();
        CdcProgressService service = seaTunnelServer.getCdcProgressService();
        service.acceptReports(
                service.getGeneration(), getCallerAddress(), CdcProgressOwner.READER, reports);
    }

    @Override
    protected void writeInternal(ObjectDataOutput out) throws IOException {
        super.writeInternal(out);
        CdcProgressReportSerializer.validateSize(
                reports.size(), "report", CdcProgressReportSerializer.MAX_BATCH_ENTRIES);
        out.writeInt(reports.size());
        for (CdcProgressEnvelope<?> report : reports) {
            CdcProgressReportSerializer.writeEnvelope(out, report);
        }
    }

    @Override
    protected void readInternal(ObjectDataInput in) throws IOException {
        super.readInternal(in);
        int reportCount = CdcProgressReportSerializer.readSize(in, "report");
        reports = new ArrayList<>(reportCount);
        for (int i = 0; i < reportCount; i++) {
            reports.add(CdcProgressReportSerializer.readEnvelope(in));
        }
    }

    @Override
    public int getFactoryId() {
        return TaskDataSerializerHook.FACTORY_ID;
    }

    @Override
    public int getClassId() {
        return TaskDataSerializerHook.REPORT_CDC_PROGRESS_OPERATION;
    }
}
