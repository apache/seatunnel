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

package org.apache.seatunnel.connectors.seatunnel.tablestore.source;

import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.tablestore.config.TableStoreConfig;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.MockedConstruction;

import com.alicloud.openservices.tablestore.tunnel.worker.TunnelWorker;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class TableStoreSourceReaderTest {

    @ParameterizedTest
    @EnumSource(Boundedness.class)
    void onlyBoundedReadersFinishAfterDrainingReassignedSplits(Boundedness mode) throws Exception {
        SourceReader.Context context = mock(SourceReader.Context.class);
        when(context.getBoundedness()).thenReturn(mode);
        Collector<SeaTunnelRow> output = mock(Collector.class);
        when(output.getCheckpointLock()).thenReturn(new Object());
        TableStoreSourceReader reader =
                new TableStoreSourceReader(context, new TableStoreConfig(), null) {
                    @Override
                    public String getTunel(TableStoreSourceSplit split) {
                        return split.getTableName();
                    }
                };
        reader.addSplits(
                List.of(
                        new TableStoreSourceSplit(0, "orders", "order_id"),
                        new TableStoreSourceSplit(2, "customers", "customer_id")));
        reader.handleNoMoreSplits();

        try (MockedConstruction<TunnelWorker> workers = mockConstruction(TunnelWorker.class)) {
            reader.pollNext(output);
            verify(context, never()).signalNoMoreElement();
            reader.pollNext(output);
            assertEquals(2, workers.constructed().size());
            for (TunnelWorker worker : workers.constructed()) {
                verify(worker).connectAndWorking();
            }
            verify(context, times(mode == Boundedness.BOUNDED ? 1 : 0)).signalNoMoreElement();
        }
    }
}
