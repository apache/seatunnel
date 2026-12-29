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

package org.apache.seatunnel.connectors.seatunnel.hudi.sink.convert;

import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.RowKind;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.connectors.seatunnel.hudi.config.HudiTableConfig;

import org.apache.avro.Schema;
import org.apache.avro.SchemaBuilder;
import org.apache.avro.generic.GenericRecord;
import org.apache.hudi.common.model.HoodieAvroPayload;
import org.apache.hudi.common.model.HoodieKey;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.WriteOperationType;
import org.apache.hudi.common.util.StringUtils;
import org.apache.hudi.exception.HoodieKeyException;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.UUID;

class HudiRecordConverterTest {

    private static final String[] FIELD_NAMES = {"id", "name", "age", "dt"};

    private static final SeaTunnelRowType ROW_TYPE =
            new SeaTunnelRowType(
                    FIELD_NAMES,
                    new SeaTunnelDataType[] {
                        BasicType.STRING_TYPE,
                        BasicType.STRING_TYPE,
                        BasicType.INT_TYPE,
                        BasicType.STRING_TYPE
                    });

    private static Schema avroSchema(String... fieldNames) {
        SchemaBuilder.FieldAssembler<Schema> fields = SchemaBuilder.record("test").fields();
        for (String fieldName : fieldNames) {
            SchemaBuilder.FieldTypeBuilder<Schema> type = fields.name(fieldName).type();
            if ("age".equals(fieldName)) {
                fields = type.nullable().intType().noDefault();
            } else {
                fields = type.nullable().stringType().noDefault();
            }
        }
        return fields.endRecord();
    }

    private static HudiTableConfig config(String recordKeyFields, String partitionFields) {
        return HudiTableConfig.builder()
                .recordKeyFields(recordKeyFields)
                .partitionFields(partitionFields)
                .opType(WriteOperationType.UPSERT)
                .build();
    }

    private static GenericRecord insertValue(HoodieRecord<HoodieAvroPayload> record, Schema schema)
            throws IOException {
        return (GenericRecord) record.getData().getInsertValue(schema).get();
    }

    private static SeaTunnelRow row(Object... values) {
        SeaTunnelRow row = new SeaTunnelRow(values);
        row.setRowKind(RowKind.INSERT);
        return row;
    }

    @Test
    void shouldConvertEveryFieldIntoTheAvroRecord() throws IOException {
        HudiRecordConverter converter = new HudiRecordConverter();
        Schema schema = avroSchema(FIELD_NAMES);
        HudiTableConfig config = config("id", "dt");

        HoodieRecord<HoodieAvroPayload> record =
                converter.convertRow(
                        schema, ROW_TYPE, row("id-1", "alice", 30, "2024-01-01"), config);

        GenericRecord payload = insertValue(record, schema);
        Assertions.assertEquals("id-1", payload.get("id").toString());
        Assertions.assertEquals("alice", payload.get("name").toString());
        Assertions.assertEquals(30, ((Number) payload.get("age")).intValue());
        Assertions.assertEquals("2024-01-01", payload.get("dt").toString());
        Assertions.assertSame(schema, payload.getSchema());
    }

    @Test
    void shouldFormatARecordKeyWithSeveralFields() {
        HudiRecordConverter converter = new HudiRecordConverter();

        String recordKey =
                converter.getRecordKey(
                        row("id-1", "alice", 30, "2024-01-01"), ROW_TYPE, config("id,name", "dt"));

        Assertions.assertEquals("id:id-1,name:alice", recordKey);
    }

    @Test
    void shouldUsePlaceholdersForNullAndEmptyRecordKeyValues() {
        HudiRecordConverter converter = new HudiRecordConverter();

        Assertions.assertEquals(
                "id:__null__,name:x",
                converter.getRecordKey(row(null, "x", 1, "d"), ROW_TYPE, config("id,name", "dt")));
        Assertions.assertEquals(
                "id:__empty__,name:x",
                converter.getRecordKey(row("", "x", 1, "d"), ROW_TYPE, config("id,name", "dt")));
    }

    @Test
    void shouldRejectRecordKeyWithOnlyNullOrEmptyValues() {
        HudiRecordConverter converter = new HudiRecordConverter();

        Assertions.assertThrows(
                HoodieKeyException.class,
                () ->
                        converter.getRecordKey(
                                row(null, "", 1, "d"), ROW_TYPE, config("id,name", "dt")));
    }

    @Test
    void shouldFormatPartitionPathWithDefaultForMissingValues() {
        HudiRecordConverter converter = new HudiRecordConverter();

        Assertions.assertEquals(
                "dt=2024-01-01/name=alice",
                converter.getRecordPartitionPath(
                        row("id-1", "alice", 30, "2024-01-01"), ROW_TYPE, config("id", "dt,name")));
        Assertions.assertEquals(
                "dt=default/name=alice",
                converter.getRecordPartitionPath(
                        row("id-1", "alice", 30, null), ROW_TYPE, config("id", "dt,name")));
    }

    @Test
    void shouldReturnEmptyPartitionPathForANonPartitionedTable() {
        HudiRecordConverter converter = new HudiRecordConverter();

        Assertions.assertEquals(
                "",
                converter.getRecordPartitionPath(
                        row("id-1", "alice", 30, "2024-01-01"), ROW_TYPE, config("id", "")));
    }

    @Test
    void shouldResolveFieldValueByName() {
        HudiRecordConverter converter = new HudiRecordConverter();
        SeaTunnelRow row = row("id-1", "alice", 30, "2024-01-01");

        Assertions.assertEquals(
                "alice", converter.getNestedFieldValAsString(row, ROW_TYPE, "name"));
        Assertions.assertEquals("30", converter.getNestedFieldValAsString(row, ROW_TYPE, "age"));
        Assertions.assertEquals(
                StringUtils.objToString(null),
                converter.getNestedFieldValAsString(row, ROW_TYPE, "not_a_column"));
    }

    @Test
    void shouldRebuildTheRowPlanWhenTheAvroSchemaChanges() throws IOException {
        HudiRecordConverter converter = new HudiRecordConverter();
        Schema original = avroSchema(FIELD_NAMES);

        HoodieRecord<HoodieAvroPayload> first =
                converter.convertRow(
                        original,
                        ROW_TYPE,
                        row("id-1", "alice", 30, "2024-01-01"),
                        config("id", ""));
        Assertions.assertEquals("id-1", insertValue(first, original).get("id").toString());

        // A schema change replaces the Avro schema instance; the cached plan must not be reused, so
        // every value has to land on the position the new schema gives its field.
        Schema reordered = avroSchema("dt", "name", "id", "age");
        HoodieRecord<HoodieAvroPayload> second =
                converter.convertRow(
                        reordered,
                        ROW_TYPE,
                        row("id-2", "bob", 40, "2024-02-02"),
                        config("id", ""));
        GenericRecord payload = insertValue(second, reordered);
        Assertions.assertSame(reordered, payload.getSchema());
        Assertions.assertEquals("id-2", payload.get("id").toString());
        Assertions.assertEquals("bob", payload.get("name").toString());
        Assertions.assertEquals(40, ((Number) payload.get("age")).intValue());
        Assertions.assertEquals("2024-02-02", payload.get("dt").toString());
    }

    @Test
    void shouldReuseTheCachedPlanForRepeatedRows() throws IOException {
        HudiRecordConverter converter = new HudiRecordConverter();
        Schema schema = avroSchema(FIELD_NAMES);

        // Both conversions pass the same Schema and SeaTunnelRowType instances, so the second one
        // takes the cached plan; the values must still land on the right fields.
        HoodieRecord<HoodieAvroPayload> first =
                converter.convertRow(
                        schema,
                        ROW_TYPE,
                        row("id-1", "alice", 30, "2024-01-01"),
                        config("id", "dt"));
        HoodieRecord<HoodieAvroPayload> second =
                converter.convertRow(
                        schema, ROW_TYPE, row("id-2", "bob", 40, "2024-02-02"), config("id", "dt"));

        GenericRecord firstPayload = insertValue(first, schema);
        Assertions.assertEquals("id-1", firstPayload.get("id").toString());
        Assertions.assertEquals("alice", firstPayload.get("name").toString());
        Assertions.assertEquals(30, ((Number) firstPayload.get("age")).intValue());
        Assertions.assertEquals("2024-01-01", firstPayload.get("dt").toString());
        Assertions.assertEquals("id:id-1", first.getKey().getRecordKey());

        GenericRecord secondPayload = insertValue(second, schema);
        Assertions.assertEquals("id-2", secondPayload.get("id").toString());
        Assertions.assertEquals("bob", secondPayload.get("name").toString());
        Assertions.assertEquals(40, ((Number) secondPayload.get("age")).intValue());
        Assertions.assertEquals("2024-02-02", secondPayload.get("dt").toString());
        Assertions.assertEquals("id:id-2", second.getKey().getRecordKey());
        Assertions.assertNotSame(firstPayload, secondPayload);
    }

    @Test
    void shouldRejectARecordKeyRequestWithoutRecordKeyFields() {
        HudiRecordConverter converter = new HudiRecordConverter();
        HudiTableConfig upsertWithoutKey =
                HudiTableConfig.builder()
                        .partitionFields("dt")
                        .opType(WriteOperationType.UPSERT)
                        .build();

        HoodieKeyException failure =
                Assertions.assertThrows(
                        HoodieKeyException.class,
                        () ->
                                converter.getHoodieKey(
                                        row("id-1", "alice", 30, "2024-01-01"),
                                        ROW_TYPE,
                                        upsertWithoutKey));
        Assertions.assertTrue(
                failure.getMessage().startsWith("record_key_fields is required"),
                failure.getMessage());
    }

    @Test
    void shouldFailWhenTheAvroSchemaHasNoMatchingField() {
        HudiRecordConverter converter = new HudiRecordConverter();
        Schema missingColumn = avroSchema("id", "name");

        Assertions.assertThrows(
                IllegalArgumentException.class,
                () ->
                        converter.convertRow(
                                missingColumn,
                                ROW_TYPE,
                                row("id-1", "alice", 30, "2024-01-01"),
                                config("id", "")));
    }

    @Test
    void shouldBuildTheHoodieKeyFromTheConfiguredFields() {
        HudiRecordConverter converter = new HudiRecordConverter();

        HoodieKey key =
                converter.getHoodieKey(
                        row("id-1", "alice", 30, "2024-01-01"), ROW_TYPE, config("id,name", "dt"));

        Assertions.assertEquals("id:id-1,name:alice", key.getRecordKey());
        Assertions.assertEquals("dt=2024-01-01", key.getPartitionPath());
    }

    @Test
    void shouldGenerateAKeyForAPartitionedInsertWithoutRecordKeyFields() {
        HudiRecordConverter converter = new HudiRecordConverter();
        // record_key_fields is optional for an INSERT: the key is generated as a UUID and the
        // partition path still has to resolve the configured partition column.
        HudiTableConfig insertConfig =
                HudiTableConfig.builder()
                        .partitionFields("dt")
                        .opType(WriteOperationType.INSERT)
                        .build();

        HoodieKey key =
                converter.getHoodieKey(
                        row("id-1", "alice", 30, "2024-01-01"), ROW_TYPE, insertConfig);

        Assertions.assertNotNull(UUID.fromString(key.getRecordKey()));
        Assertions.assertEquals("dt=2024-01-01", key.getPartitionPath());
    }
}
