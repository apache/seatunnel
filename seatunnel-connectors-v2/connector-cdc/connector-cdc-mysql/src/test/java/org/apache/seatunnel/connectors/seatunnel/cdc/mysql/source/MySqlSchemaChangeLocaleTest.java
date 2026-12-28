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

package org.apache.seatunnel.connectors.seatunnel.cdc.mysql.source;

import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.schema.event.AlterTableAddColumnEvent;
import org.apache.seatunnel.api.table.schema.event.AlterTableColumnsEvent;
import org.apache.seatunnel.api.table.schema.event.SchemaChangeEvent;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.RowKind;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.cdc.debezium.row.SeaTunnelRowDebeziumDeserializeSchema;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.config.MySqlSourceConfigFactory;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;

import io.debezium.connector.AbstractSourceInfo;
import io.debezium.data.Envelope;
import io.debezium.relational.history.HistoryRecord;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Locale;

/**
 * A DDL event and the row that follows it, read through {@link
 * SeaTunnelRowDebeziumDeserializeSchema} with the real MySQL parser and type conversion, under the
 * locales that change the case of {@code i}.
 *
 * <p>Before the parser normalized the type name with {@code Locale.ROOT}, {@code ADD COLUMN c_int
 * int} produced the type {@code İNT} under these locales. The conversion then failed, the
 * deserializer skipped the schema change, and the next row was still read with the old three-column
 * schema, so its {@code c_int} value was lost.
 */
@ResourceLock("java.util.Locale")
class MySqlSchemaChangeLocaleTest {

    private static final String DATABASE = "test_db";
    private static final String TABLE = "orders";
    private static final Schema SOURCE_SCHEMA =
            SchemaBuilder.struct()
                    .field(AbstractSourceInfo.DATABASE_NAME_KEY, Schema.STRING_SCHEMA)
                    .field(AbstractSourceInfo.TABLE_NAME_KEY, Schema.STRING_SCHEMA)
                    .build();
    private static final Schema DDL_KEY_SCHEMA =
            SchemaBuilder.struct()
                    .name("io.debezium.connector.mysql.SchemaChangeKey")
                    .field("databaseName", Schema.STRING_SCHEMA)
                    .build();
    private static final Schema TABLE_CHANGE_SCHEMA =
            SchemaBuilder.struct()
                    .name("io.debezium.connector.mysql.TableChange")
                    .field("type", Schema.STRING_SCHEMA)
                    .field("id", Schema.STRING_SCHEMA)
                    .build();
    private static final Schema DDL_VALUE_SCHEMA =
            SchemaBuilder.struct()
                    .field(Envelope.FieldName.SOURCE, SOURCE_SCHEMA)
                    .field(HistoryRecord.Fields.DDL_STATEMENTS, Schema.OPTIONAL_STRING_SCHEMA)
                    .field(
                            HistoryRecord.Fields.TABLE_CHANGES,
                            SchemaBuilder.array(TABLE_CHANGE_SCHEMA).optional().build())
                    .build();
    private static final Schema ROW_SCHEMA =
            SchemaBuilder.struct()
                    .field("id", Schema.INT32_SCHEMA)
                    .field("name", Schema.STRING_SCHEMA)
                    .field("amount", Schema.INT64_SCHEMA)
                    .field("c_int", Schema.INT32_SCHEMA)
                    .build();
    private static final Schema DATA_VALUE_SCHEMA =
            SchemaBuilder.struct()
                    .field(Envelope.FieldName.OPERATION, Schema.STRING_SCHEMA)
                    .field(Envelope.FieldName.BEFORE, ROW_SCHEMA)
                    .field(Envelope.FieldName.AFTER, ROW_SCHEMA)
                    .field(Envelope.FieldName.SOURCE, SOURCE_SCHEMA)
                    .build();

    @Test
    void addColumnAndTheNextRowAreIndependentOfDefaultLocale() throws Exception {
        Locale defaultLocale = Locale.getDefault();
        Locale displayLocale = Locale.getDefault(Locale.Category.DISPLAY);
        Locale formatLocale = Locale.getDefault(Locale.Category.FORMAT);
        try {
            for (String languageTag : Arrays.asList("tr-TR", "az-AZ")) {
                Locale.setDefault(Locale.forLanguageTag(languageTag));
                RecordingCollector collector = new RecordingCollector();
                SeaTunnelRowDebeziumDeserializeSchema deserializer =
                        SeaTunnelRowDebeziumDeserializeSchema.builder()
                                .setTables(
                                        new ArrayList<>(Collections.singletonList(catalogTable())))
                                .setSchemaChangeResolver(
                                        new MySqlSchemaChangeResolver(sourceConfigFactory()))
                                .build();

                deserializer.deserialize(
                        ddlRecord("ALTER TABLE orders ADD COLUMN c_int int"), collector);
                deserializer.deserialize(
                        dataRecord(
                                new Struct(ROW_SCHEMA)
                                        .put("id", 1)
                                        .put("name", "a")
                                        .put("amount", 2L)
                                        .put("c_int", 7)),
                        collector);

                // The schema change is emitted, and the emitted schema carries the column as INT.
                Assertions.assertEquals(1, collector.events.size(), languageTag);
                AlterTableAddColumnEvent addColumn =
                        (AlterTableAddColumnEvent)
                                ((AlterTableColumnsEvent) collector.events.get(0))
                                        .getEvents()
                                        .get(0);
                Assertions.assertEquals("c_int", addColumn.getColumn().getName(), languageTag);
                Assertions.assertEquals(
                        BasicType.INT_TYPE, addColumn.getColumn().getDataType(), languageTag);
                Assertions.assertEquals(
                        BasicType.INT_TYPE,
                        addColumn
                                .getChangeAfter()
                                .getTableSchema()
                                .getColumn("c_int")
                                .getDataType(),
                        languageTag);

                // The next row is read with the emitted schema, so it keeps the new column.
                Assertions.assertEquals(1, collector.rows.size(), languageTag);
                SeaTunnelRow row = collector.rows.get(0);
                Assertions.assertEquals(RowKind.INSERT, row.getRowKind(), languageTag);
                Assertions.assertEquals(4, row.getArity(), languageTag);
                Assertions.assertEquals(7, row.getField(3), languageTag);
            }
        } finally {
            Locale.setDefault(defaultLocale);
            Locale.setDefault(Locale.Category.DISPLAY, displayLocale);
            Locale.setDefault(Locale.Category.FORMAT, formatLocale);
        }
    }

    private static MySqlSourceConfigFactory sourceConfigFactory() {
        MySqlSourceConfigFactory factory = new MySqlSourceConfigFactory();
        factory.hostname("localhost");
        factory.username("test");
        factory.password("test");
        return factory;
    }

    private static SourceRecord ddlRecord(String ddl) {
        Struct source = source();
        Struct value =
                new Struct(DDL_VALUE_SCHEMA)
                        .put(Envelope.FieldName.SOURCE, source)
                        .put(HistoryRecord.Fields.DDL_STATEMENTS, ddl)
                        .put(HistoryRecord.Fields.TABLE_CHANGES, Collections.emptyList());
        Struct key = new Struct(DDL_KEY_SCHEMA).put("databaseName", DATABASE);
        return new SourceRecord(
                Collections.emptyMap(),
                Collections.emptyMap(),
                "topic",
                null,
                DDL_KEY_SCHEMA,
                key,
                DDL_VALUE_SCHEMA,
                value);
    }

    private static SourceRecord dataRecord(Struct after) {
        Struct value =
                new Struct(DATA_VALUE_SCHEMA)
                        .put(Envelope.FieldName.OPERATION, Envelope.Operation.CREATE.code())
                        .put(Envelope.FieldName.AFTER, after)
                        .put(Envelope.FieldName.SOURCE, source());
        return new SourceRecord(
                Collections.emptyMap(),
                Collections.emptyMap(),
                "topic",
                null,
                null,
                null,
                DATA_VALUE_SCHEMA,
                value);
    }

    private static Struct source() {
        return new Struct(SOURCE_SCHEMA)
                .put(AbstractSourceInfo.DATABASE_NAME_KEY, DATABASE)
                .put(AbstractSourceInfo.TABLE_NAME_KEY, TABLE);
    }

    private static CatalogTable catalogTable() {
        TableSchema schema =
                TableSchema.builder()
                        .column(PhysicalColumn.of("id", BasicType.INT_TYPE, 0, false, null, null))
                        .column(
                                PhysicalColumn.of(
                                        "name", BasicType.STRING_TYPE, 64, true, null, null))
                        .column(
                                PhysicalColumn.of(
                                        "amount", BasicType.LONG_TYPE, 0, true, null, null))
                        .build();
        return CatalogTable.of(
                TableIdentifier.of("mysql", DATABASE, null, TABLE),
                schema,
                Collections.emptyMap(),
                Collections.emptyList(),
                null);
    }

    /** Keeps schema change events and data rows apart, as the source emitter does. */
    private static class RecordingCollector implements Collector<SeaTunnelRow> {
        private final List<SchemaChangeEvent> events = new ArrayList<>();
        private final List<SeaTunnelRow> rows = new ArrayList<>();

        @Override
        public void collect(SeaTunnelRow record) {
            rows.add(record);
        }

        @Override
        public void collect(SchemaChangeEvent event) {
            events.add(event);
        }

        @Override
        public Object getCheckpointLock() {
            return this;
        }
    }
}
