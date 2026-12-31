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

package org.apache.seatunnel.connectors.seatunnel.iotdbv2.sink.relational;

import org.apache.seatunnel.connectors.seatunnel.iotdbv2.config.SinkConfig;
import org.apache.seatunnel.connectors.seatunnel.iotdbv2.serialize.relational.IoTDBv2RelationalRecord;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedConstruction;
import org.mockito.Mockito;

import shaded.org.apache.iotdb.isession.ITableSession;
import shaded.org.apache.iotdb.session.TableSessionBuilder;
import shaded.org.apache.tsfile.enums.ColumnCategory;
import shaded.org.apache.tsfile.enums.TSDataType;
import shaded.org.apache.tsfile.write.record.Tablet;

import java.util.List;

import static java.util.Collections.emptyList;
import static java.util.Collections.singletonList;

class IoTDBv2RelationalSinkClientTest {
    private static final List<String> FIELDS = singletonList("value");
    private static final List<TSDataType> TYPES = singletonList(TSDataType.INT64);
    private static final int CAPACITY =
            new Tablet("metrics", FIELDS, TYPES, singletonList(ColumnCategory.FIELD))
                    .getMaxRowNumber();

    private final ITableSession session = Mockito.mock(ITableSession.class);

    @Test
    void shouldKeepFullTabletsUntilTheConfiguredBatchIsReady() throws Exception {
        int batchSize = 2 * CAPACITY;
        IoTDBv2RelationalSinkClient client = createClient(batchSize);
        try (MockedConstruction<TableSessionBuilder> ignored = mockSession()) {
            for (long time = 0; time < batchSize - 1; time++) {
                client.write(record("metrics", time));
            }
            Mockito.verify(session, Mockito.never()).insert(Mockito.any(Tablet.class));
            client.write(record("metrics", batchSize - 1));

            ArgumentCaptor<Tablet> inserts = ArgumentCaptor.forClass(Tablet.class);
            Mockito.verify(session, Mockito.times(2)).insert(inserts.capture());
            List<Tablet> tablets = inserts.getAllValues();
            assertTablet(tablets.get(0), "metrics", 0, CAPACITY);
            assertTablet(tablets.get(1), "metrics", CAPACITY, CAPACITY);
            client.close();
            Mockito.verify(session, Mockito.times(2)).insert(Mockito.any(Tablet.class));
        }
    }

    @Test
    void shouldCountRowsAcrossTablesWhenOneTabletRollsOver() throws Exception {
        IoTDBv2RelationalSinkClient client = createClient(CAPACITY + 3);
        try (MockedConstruction<TableSessionBuilder> ignored = mockSession()) {
            client.write(record("metrics", 0));
            client.write(record("events", 10_000));
            for (long time = 1; time <= CAPACITY; time++) {
                client.write(record("metrics", time));
            }
            Mockito.verify(session, Mockito.never()).insert(Mockito.any(Tablet.class));
            client.write(record("events", 10_001));

            ArgumentCaptor<Tablet> inserts = ArgumentCaptor.forClass(Tablet.class);
            Mockito.verify(session, Mockito.times(3)).insert(inserts.capture());
            List<Tablet> tablets = inserts.getAllValues();
            assertTablet(tablets.get(0), "metrics", 0, CAPACITY);
            assertTablet(tablets.get(1), "events", 10_000, 2);
            assertTablet(tablets.get(2), "metrics", CAPACITY, 1);
            client.close();
            Mockito.verify(session, Mockito.times(3)).insert(Mockito.any(Tablet.class));
        }
    }

    private IoTDBv2RelationalSinkClient createClient(int batchSize) {
        SinkConfig config = new SinkConfig(singletonList("localhost:6667"), "root", "root");
        config.setStorageGroup("test");
        config.setBatchSize(batchSize);
        return new IoTDBv2RelationalSinkClient(config, emptyList(), emptyList(), FIELDS, TYPES);
    }

    private MockedConstruction<TableSessionBuilder> mockSession() {
        return Mockito.mockConstruction(
                TableSessionBuilder.class,
                Mockito.withSettings().defaultAnswer(Mockito.RETURNS_SELF),
                (builder, context) -> Mockito.when(builder.build()).thenReturn(session));
    }

    private IoTDBv2RelationalRecord record(String table, long time) {
        return new IoTDBv2RelationalRecord(
                table, time, emptyList(), emptyList(), singletonList(time));
    }

    private void assertTablet(Tablet tablet, String table, long firstTime, int rowCount) {
        Assertions.assertEquals(table, tablet.getTableName());
        Assertions.assertEquals(rowCount, tablet.getRowSize());
        for (int row = 0; row < rowCount; row++) {
            Assertions.assertEquals(firstTime + row, tablet.getTimestamp(row));
            Assertions.assertEquals(firstTime + row, tablet.getValue(row, 0));
        }
    }
}
