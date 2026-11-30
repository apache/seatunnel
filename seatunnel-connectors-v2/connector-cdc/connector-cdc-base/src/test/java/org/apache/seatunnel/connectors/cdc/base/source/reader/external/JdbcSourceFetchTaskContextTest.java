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

package org.apache.seatunnel.connectors.cdc.base.source.reader.external;

import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.connectors.cdc.base.config.JdbcSourceConfig;
import org.apache.seatunnel.connectors.cdc.base.dialect.JdbcDataSourceDialect;
import org.apache.seatunnel.connectors.cdc.base.relational.JdbcSourceEventDispatcher;
import org.apache.seatunnel.connectors.cdc.base.source.offset.Offset;
import org.apache.seatunnel.connectors.cdc.base.source.split.SourceSplitBase;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import io.debezium.connector.AbstractSourceInfo;
import io.debezium.connector.base.ChangeEventQueue;
import io.debezium.data.Envelope;
import io.debezium.pipeline.DataChangeEvent;
import io.debezium.pipeline.ErrorHandler;
import io.debezium.pipeline.spi.OffsetContext;
import io.debezium.pipeline.spi.Partition;
import io.debezium.relational.Column;
import io.debezium.relational.RelationalDatabaseSchema;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;
import io.debezium.relational.Tables;

import java.sql.Types;
import java.util.Collections;
import java.util.concurrent.atomic.AtomicInteger;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** Unit tests for the split range check of {@link JdbcSourceFetchTaskContext}. */
public class JdbcSourceFetchTaskContextTest {

    private static final TableId TABLE_ID = new TableId("inventory", null, "orders");

    @Test
    public void testIsRecordBetweenFiltersRecordsBySplitRange() {
        CountingFetchTaskContext context = newContext(buildTable(TABLE_ID, "id"));

        // First split of the table: (-inf, 10)
        Assertions.assertTrue(context.isRecordBetween(record(5L), null, new Object[] {10L}));
        Assertions.assertFalse(context.isRecordBetween(record(10L), null, new Object[] {10L}));
        Assertions.assertFalse(context.isRecordBetween(record(11L), null, new Object[] {10L}));

        // Middle split: [10, 20)
        Assertions.assertTrue(
                context.isRecordBetween(record(10L), new Object[] {10L}, new Object[] {20L}));
        Assertions.assertTrue(
                context.isRecordBetween(record(19L), new Object[] {10L}, new Object[] {20L}));
        Assertions.assertFalse(
                context.isRecordBetween(record(20L), new Object[] {10L}, new Object[] {20L}));

        // Last split: [20, +inf)
        Assertions.assertTrue(context.isRecordBetween(record(20L), new Object[] {20L}, null));
        Assertions.assertFalse(context.isRecordBetween(record(19L), new Object[] {20L}, null));

        // A full range split accepts every record.
        Assertions.assertTrue(context.isRecordBetween(record(19L), null, null));
    }

    @Test
    public void testIsRecordBetweenResolvesSplitKeyOncePerTable() {
        CountingFetchTaskContext context = newContext(buildTable(TABLE_ID, "id"));

        for (long id = 0; id < 100; id++) {
            Assertions.assertTrue(
                    context.isRecordBetween(record(id), null, new Object[] {1000L}),
                    "record " + id + " belongs to the first split");
        }

        Assertions.assertEquals(
                1,
                context.getSplitKeyResolutions(),
                "the split key metadata must be resolved once for all records of one table");
    }

    @Test
    public void testIsRecordBetweenRebuildsSplitKeyAfterSchemaChange() {
        RelationalDatabaseSchema schema = mock(RelationalDatabaseSchema.class);
        Table originalTable = buildTable(TABLE_ID, "id");
        when(schema.tableFor(TABLE_ID)).thenReturn(originalTable);
        CountingFetchTaskContext context = newContext(schema);

        Assertions.assertTrue(context.isRecordBetween(record("id", 5L), null, new Object[] {10L}));
        Assertions.assertEquals(1, context.getSplitKeyResolutions());

        // A schema change makes the schema registry hand out a new table instance whose primary
        // key column has a different name, so a stale cache entry is observable in the record
        // lookup as well as in the resolution count.
        when(schema.tableFor(TABLE_ID)).thenReturn(buildTable(TABLE_ID, "order_id"));
        Assertions.assertTrue(
                context.isRecordBetween(record("order_id", 6L), null, new Object[] {10L}),
                "the split key must be read under the primary key name of the new table schema");
        Assertions.assertEquals(
                2,
                context.getSplitKeyResolutions(),
                "the cached split key metadata must not survive a table schema change");
    }

    private static CountingFetchTaskContext newContext(Table table) {
        RelationalDatabaseSchema schema = mock(RelationalDatabaseSchema.class);
        when(schema.tableFor(TABLE_ID)).thenReturn(table);
        return newContext(schema);
    }

    private static CountingFetchTaskContext newContext(RelationalDatabaseSchema schema) {
        return new CountingFetchTaskContext(schema);
    }

    private static Table buildTable(TableId tableId, String primaryKeyName) {
        return Table.editor()
                .tableId(tableId)
                .addColumn(
                        Column.editor()
                                .name(primaryKeyName)
                                .type("BIGINT")
                                .jdbcType(Types.BIGINT)
                                .optional(false)
                                .create())
                .addColumn(
                        Column.editor()
                                .name("product")
                                .type("VARCHAR")
                                .jdbcType(Types.VARCHAR)
                                .optional(true)
                                .create())
                .setPrimaryKeyNames(primaryKeyName)
                .create();
    }

    private static SourceRecord record(long splitKey) {
        return record("id", splitKey);
    }

    private static SourceRecord record(String splitKeyFieldName, long splitKey) {
        Schema sourceSchema =
                SchemaBuilder.struct()
                        .name("io.debezium.connector.mysql.Source")
                        .field(AbstractSourceInfo.DATABASE_NAME_KEY, Schema.STRING_SCHEMA)
                        .field(AbstractSourceInfo.TABLE_NAME_KEY, Schema.STRING_SCHEMA)
                        .field(Envelope.FieldName.TIMESTAMP, Schema.OPTIONAL_INT64_SCHEMA)
                        .build();
        Schema valueSchema =
                SchemaBuilder.struct()
                        .name("inventory.orders.Envelope")
                        .field(Envelope.FieldName.SOURCE, sourceSchema)
                        .field(Envelope.FieldName.OPERATION, Schema.STRING_SCHEMA)
                        .field(Envelope.FieldName.TIMESTAMP, Schema.OPTIONAL_INT64_SCHEMA)
                        .build();
        Struct source =
                new Struct(sourceSchema)
                        .put(AbstractSourceInfo.DATABASE_NAME_KEY, "inventory")
                        .put(AbstractSourceInfo.TABLE_NAME_KEY, "orders")
                        .put(Envelope.FieldName.TIMESTAMP, 0L);
        Struct value =
                new Struct(valueSchema)
                        .put(Envelope.FieldName.SOURCE, source)
                        .put(Envelope.FieldName.OPERATION, "c")
                        .put(Envelope.FieldName.TIMESTAMP, 0L);
        Schema keySchema =
                SchemaBuilder.struct().field(splitKeyFieldName, Schema.INT64_SCHEMA).build();
        Struct key = new Struct(keySchema).put(splitKeyFieldName, splitKey);
        return new SourceRecord(
                Collections.emptyMap(),
                Collections.emptyMap(),
                "inventory.orders",
                keySchema,
                key,
                valueSchema,
                value);
    }

    /** Counts how often the split key type of a table is resolved. */
    private static final class CountingFetchTaskContext extends JdbcSourceFetchTaskContext {

        private final RelationalDatabaseSchema databaseSchema;
        private final AtomicInteger splitKeyResolutions = new AtomicInteger();

        private CountingFetchTaskContext(RelationalDatabaseSchema databaseSchema) {
            super(mock(JdbcSourceConfig.class), mock(JdbcDataSourceDialect.class));
            this.databaseSchema = databaseSchema;
        }

        private int getSplitKeyResolutions() {
            return splitKeyResolutions.get();
        }

        @Override
        public RelationalDatabaseSchema getDatabaseSchema() {
            return databaseSchema;
        }

        @Override
        public SeaTunnelRowType getSplitType(Table table) {
            splitKeyResolutions.incrementAndGet();
            String splitKeyName = table.primaryKeyColumns().get(0).name();
            return new SeaTunnelRowType(
                    new String[] {splitKeyName}, new SeaTunnelDataType<?>[] {BasicType.LONG_TYPE});
        }

        @Override
        public void configure(SourceSplitBase sourceSplitBase) {}

        @Override
        public Offset getStreamOffset(SourceRecord record) {
            return null;
        }

        @Override
        public ErrorHandler getErrorHandler() {
            return null;
        }

        @Override
        public JdbcSourceEventDispatcher getDispatcher() {
            return null;
        }

        @Override
        public OffsetContext getOffsetContext() {
            return null;
        }

        @Override
        public Partition getPartition() {
            return null;
        }

        @Override
        public ChangeEventQueue<DataChangeEvent> getQueue() {
            return null;
        }

        @Override
        public Tables.TableFilter getTableFilter() {
            return null;
        }

        @Override
        public void close() {}
    }
}
