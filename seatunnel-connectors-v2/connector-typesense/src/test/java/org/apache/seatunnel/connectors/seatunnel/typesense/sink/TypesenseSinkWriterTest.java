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

package org.apache.seatunnel.connectors.seatunnel.typesense.sink;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.RowKind;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.connectors.seatunnel.typesense.client.TypesenseClient;
import org.apache.seatunnel.connectors.seatunnel.typesense.exception.TypesenseConnectorException;

import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import org.mockito.MockedStatic;

import java.util.Collections;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class TypesenseSinkWriterTest {
    private final TypesenseClient client = mock(TypesenseClient.class);

    @Test
    void flushesEarlierUpsertsBeforeDelete() {
        TypesenseSinkWriter writer = createWriter();
        writer.write(row(RowKind.UPDATE_AFTER));
        writer.write(row(RowKind.DELETE));
        writer.prepareCommit();

        InOrder order = inOrder(client);
        order.verify(client).insert(eq("docs"), anyList());
        order.verify(client).deleteCollectionData("docs", "42");
        order.verifyNoMoreInteractions();
    }

    @Test
    void deleteBeforeInsertDoesNotSendAnEmptyBatch() {
        TypesenseSinkWriter writer = createWriter();
        writer.write(row(RowKind.DELETE));
        verify(client, never()).insert(eq("docs"), anyList());
        writer.write(row(RowKind.INSERT));
        writer.prepareCommit();

        verify(client).deleteCollectionData("docs", "42");
        verify(client).insert(eq("docs"), anyList());
    }

    @Test
    void failedFlushStopsDelete() {
        TypesenseSinkWriter writer = createWriter();
        doThrow(new RuntimeException("import failed")).when(client).insert(eq("docs"), anyList());
        writer.write(row(RowKind.INSERT));
        assertThrows(TypesenseConnectorException.class, () -> writer.write(row(RowKind.DELETE)));
        verify(client, never()).deleteCollectionData("docs", "42");
    }

    private TypesenseSinkWriter createWriter() {
        ReadonlyConfig config =
                ReadonlyConfig.fromMap(
                        Collections.singletonMap("primary_keys", Collections.singletonList("id")));
        CatalogTable table = mock(CatalogTable.class);
        when(table.getTableId()).thenReturn(TableIdentifier.of("typesense", "db", "docs"));
        when(table.getSeaTunnelRowType())
                .thenReturn(
                        new SeaTunnelRowType(
                                new String[] {"id"},
                                new SeaTunnelDataType<?>[] {BasicType.STRING_TYPE}));
        try (MockedStatic<TypesenseClient> factory = mockStatic(TypesenseClient.class)) {
            factory.when(() -> TypesenseClient.createInstance(config)).thenReturn(client);
            return new TypesenseSinkWriter(mock(SinkWriter.Context.class), table, config, 10, 1);
        }
    }

    private static SeaTunnelRow row(RowKind kind) {
        SeaTunnelRow row = new SeaTunnelRow(new Object[] {"42"});
        row.setRowKind(kind);
        return row;
    }
}
