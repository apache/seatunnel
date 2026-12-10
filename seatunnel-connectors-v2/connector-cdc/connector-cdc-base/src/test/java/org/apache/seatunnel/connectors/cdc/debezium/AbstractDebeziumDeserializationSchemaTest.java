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

package org.apache.seatunnel.connectors.cdc.debezium;

import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.table.catalog.CatalogTable;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import io.debezium.relational.Table;
import io.debezium.relational.TableId;
import io.debezium.relational.history.HistoryRecord;
import io.debezium.relational.history.TableChanges;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

class AbstractDebeziumDeserializationSchemaTest {

    @Test
    void restoreCheckpointHistoryTableChangesReplacesStaleHistory() {
        TestingDebeziumDeserializationSchema schema = new TestingDebeziumDeserializationSchema();
        TableId staleTable = new TableId("catalog", "database", "stale_table");
        TableId restoredTable = new TableId("catalog", "database", "restored_table");

        schema.restoreCheckpointHistoryTableChanges(
                Collections.singletonMap(staleTable, new byte[] {1}));

        Map<TableId, byte[]> checkpointHistory = new HashMap<>();
        checkpointHistory.put(restoredTable, new byte[] {2});
        schema.restoreCheckpointHistoryTableChanges(checkpointHistory);

        Map<TableId, byte[]> restoredHistory = schema.getHistoryTableChanges();
        Assertions.assertFalse(restoredHistory.containsKey(staleTable));
        Assertions.assertArrayEquals(new byte[] {2}, restoredHistory.get(restoredTable));
    }

    @Test
    void restoreCheckpointHistoryTableChangesIgnoresEmptyLegacyState() {
        TestingDebeziumDeserializationSchema schema = new TestingDebeziumDeserializationSchema();
        TableId tableId = new TableId("catalog", "database", "table");
        schema.restoreCheckpointHistoryTableChanges(
                Collections.singletonMap(tableId, new byte[] {1}));

        schema.restoreCheckpointHistoryTableChanges(Collections.emptyMap());

        Assertions.assertArrayEquals(new byte[] {1}, schema.getHistoryTableChanges().get(tableId));
    }

    @Test
    void failedSchemaRecordDoesNotPublishAnyOfItsTableHistory() {
        TableId existing = new TableId("catalog", "database", "existing_table");
        TableId added = new TableId("catalog", "database", "added_table");
        TestingDebeziumDeserializationSchema schema =
                new TestingDebeziumDeserializationSchema() {
                    @Override
                    protected void handleSchemaChangeRecord(
                            SourceRecord record, Collector<Object> out) {
                        throw new IllegalStateException("Schema processing failed");
                    }
                };
        schema.restoreCheckpointHistoryTableChanges(
                Collections.singletonMap(existing, new byte[] {1}));
        TableChanges changes = new TableChanges();
        changes.create(Table.editor().tableId(existing).create());
        changes.create(Table.editor().tableId(added).create());
        List<Struct> entries = new ConnectTableChangeSerializer().serialize(changes);
        Schema valueSchema =
                SchemaBuilder.struct()
                        .field(
                                HistoryRecord.Fields.TABLE_CHANGES,
                                SchemaBuilder.array(ConnectTableChangeSerializer.CHANGE_SCHEMA)
                                        .build())
                        .build();
        SourceRecord record =
                new SourceRecord(
                        Collections.emptyMap(),
                        Collections.emptyMap(),
                        "mysql-schema-changes",
                        SchemaBuilder.struct()
                                .name("io.debezium.connector.mysql.SchemaChangeKey")
                                .build(),
                        null,
                        valueSchema,
                        new Struct(valueSchema).put(HistoryRecord.Fields.TABLE_CHANGES, entries));

        Assertions.assertThrows(
                IllegalStateException.class, () -> schema.deserialize(record, null));

        Map<TableId, byte[]> history = schema.getHistoryTableChanges();
        Assertions.assertEquals(Collections.singleton(existing), history.keySet());
        Assertions.assertArrayEquals(new byte[] {1}, history.get(existing));
    }

    private static class TestingDebeziumDeserializationSchema
            extends AbstractDebeziumDeserializationSchema<Object> {

        private TestingDebeziumDeserializationSchema() {
            super(Collections.emptyMap());
        }

        @Override
        public List<CatalogTable> getProducedType() {
            return Collections.emptyList();
        }
    }
}
