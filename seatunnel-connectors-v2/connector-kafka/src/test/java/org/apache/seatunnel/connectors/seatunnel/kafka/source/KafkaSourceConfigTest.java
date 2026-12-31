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

package org.apache.seatunnel.connectors.seatunnel.kafka.source;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.serialization.DeserializationSchema;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.common.exception.SeaTunnelRuntimeException;
import org.apache.seatunnel.format.avro.AvroDeserializationSchema;
import org.apache.seatunnel.format.avro.AvroFormatOptions;
import org.apache.seatunnel.format.avro.AvroSerializationSchema;
import org.apache.seatunnel.format.json.debezium.DebeziumJsonDeserializationSchemaDispatcher;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.apache.seatunnel.api.options.ConnectorCommonOptions.DATABASE_NAME;
import static org.apache.seatunnel.api.options.ConnectorCommonOptions.SCHEMA_NAME;
import static org.apache.seatunnel.api.options.ConnectorCommonOptions.TABLE_NAME;
import static org.apache.seatunnel.api.options.table.TableIdentifierOptions.TABLE;
import static org.apache.seatunnel.connectors.seatunnel.kafka.config.KafkaSourceOptions.DEBEZIUM_RECORD_INCLUDE_SCHEMA;
import static org.apache.seatunnel.connectors.seatunnel.kafka.config.KafkaSourceOptions.DEBEZIUM_RECORD_TABLE_FILTER;
import static org.apache.seatunnel.connectors.seatunnel.kafka.config.KafkaSourceOptions.MESSAGE_FORMAT_ERROR_HANDLE_WAY_OPTION;

public class KafkaSourceConfigTest {

    @Test
    void testDebeziumJsonDeserializationSchemaDispatcher() {
        Map<String, Object> schemaFields = new HashMap<>();
        schemaFields.put("id", "int");
        schemaFields.put("name", "string");
        schemaFields.put("description", "string");
        schemaFields.put("weight", "string");

        Map<String, Object> schema = new HashMap<>();
        schema.put("fields", schemaFields);

        Map<String, Object> debeziumRecordTableFilter = new HashMap<>();
        debeziumRecordTableFilter.put(DATABASE_NAME.key(), "test");
        debeziumRecordTableFilter.put(SCHEMA_NAME.key(), "test");
        debeziumRecordTableFilter.put(TABLE_NAME.key(), "test");

        Map<String, Object> configMap = new HashMap<>();
        configMap.put("bootstrap.servers", "localhost:9092");
        configMap.put("group.id", "test");
        configMap.put("topic", "test");
        configMap.put("schema", schema);
        configMap.put("format", "debezium_json");
        configMap.put(DEBEZIUM_RECORD_TABLE_FILTER.key(), debeziumRecordTableFilter);

        KafkaSourceConfig sourceConfig = new KafkaSourceConfig(ReadonlyConfig.fromMap(configMap));

        DeserializationSchema<SeaTunnelRow> deserializationSchema =
                sourceConfig.getMapMetadata().get(TablePath.of("test")).getDeserializationSchema();

        Assertions.assertTrue(deserializationSchema instanceof KafkaEventTimeDeserializationSchema);

        DeserializationSchema<SeaTunnelRow> innerSchema =
                ((KafkaEventTimeDeserializationSchema) deserializationSchema).getDelegate();

        Assertions.assertTrue(innerSchema instanceof DebeziumJsonDeserializationSchemaDispatcher);
        Assertions.assertNotNull(
                ((DebeziumJsonDeserializationSchemaDispatcher) innerSchema)
                        .getTableDeserializationMap()
                        .get(TablePath.of("test.test.test")));
    }

    @Test
    void testKafkaHeaderFieldsExtendsOutputSchema() {
        Map<String, Object> schemaFields = new HashMap<>();
        schemaFields.put("user_id", "int");
        schemaFields.put("name", "string");

        Map<String, Object> schema = new HashMap<>();
        schema.put("fields", schemaFields);

        Map<String, Object> configMap = new HashMap<>();
        configMap.put("bootstrap.servers", "localhost:9092");
        configMap.put("topic", "test");
        configMap.put("schema", schema);
        configMap.put("format", "json");
        configMap.put("kafka_headers_fields", Arrays.asList("correlation_id", "trace_id"));

        KafkaSourceConfig sourceConfig = new KafkaSourceConfig(ReadonlyConfig.fromMap(configMap));

        CatalogTable catalogTable =
                sourceConfig.getMapMetadata().get(TablePath.of("test")).getCatalogTable();
        SeaTunnelRowType rowType = catalogTable.getSeaTunnelRowType();

        // Schema should be extended with the 2 header fields
        Assertions.assertEquals(4, rowType.getTotalFields());
        List<String> fieldNames = Arrays.asList(rowType.getFieldNames());
        Assertions.assertTrue(fieldNames.contains("user_id"));
        Assertions.assertTrue(fieldNames.contains("name"));
        Assertions.assertTrue(fieldNames.contains("correlation_id"));
        Assertions.assertTrue(fieldNames.contains("trace_id"));
        // Header fields are STRING type
        Assertions.assertEquals(
                BasicType.STRING_TYPE, rowType.getFieldType(rowType.indexOf("correlation_id")));
        Assertions.assertEquals(
                BasicType.STRING_TYPE, rowType.getFieldType(rowType.indexOf("trace_id")));
    }

    @Test
    void testKafkaHeaderFieldsDeserializationSchemaWrapped() {
        Map<String, Object> schemaFields = new HashMap<>();
        schemaFields.put("user_id", "int");

        Map<String, Object> schema = new HashMap<>();
        schema.put("fields", schemaFields);

        Map<String, Object> configMap = new HashMap<>();
        configMap.put("bootstrap.servers", "localhost:9092");
        configMap.put("topic", "test");
        configMap.put("schema", schema);
        configMap.put("format", "json");
        configMap.put("kafka_headers_fields", Arrays.asList("correlation_id"));

        KafkaSourceConfig sourceConfig = new KafkaSourceConfig(ReadonlyConfig.fromMap(configMap));

        DeserializationSchema<SeaTunnelRow> deserializationSchema =
                sourceConfig.getMapMetadata().get(TablePath.of("test")).getDeserializationSchema();

        // Outer wrapper: KafkaEventTimeDeserializationSchema
        Assertions.assertInstanceOf(
                KafkaEventTimeDeserializationSchema.class, deserializationSchema);
        DeserializationSchema<SeaTunnelRow> inner =
                ((KafkaEventTimeDeserializationSchema) deserializationSchema).getDelegate();

        // Inner wrapper: KafkaHeadersDeserializationSchema
        Assertions.assertInstanceOf(KafkaHeadersDeserializationSchema.class, inner);
        SeaTunnelRowType producedType = (SeaTunnelRowType) inner.getProducedType();
        Assertions.assertEquals(2, producedType.getTotalFields());
        Assertions.assertEquals("correlation_id", producedType.getFieldName(1));
    }

    @Test
    void testKafkaHeaderFieldsExtendsSchemaForCompatibleKafkaConnectJsonFormat() {
        Map<String, Object> configMap = new HashMap<>();
        configMap.put("bootstrap.servers", "localhost:9092");
        configMap.put("topic", "test");
        configMap.put("format", "compatible_kafka_connect_json");
        configMap.put("kafka_headers_fields", Arrays.asList("correlation_id"));

        KafkaSourceConfig sourceConfig = new KafkaSourceConfig(ReadonlyConfig.fromMap(configMap));

        ConsumerMetadata metadata = sourceConfig.getMapMetadata().get(TablePath.of("test"));

        // Header fields stored for emitter-side injection
        Assertions.assertEquals(Arrays.asList("correlation_id"), metadata.getKafkaHeaderFields());

        // Output schema includes header field
        SeaTunnelRowType rowType = metadata.getCatalogTable().getSeaTunnelRowType();
        List<String> fieldNames = Arrays.asList(rowType.getFieldNames());
        Assertions.assertTrue(fieldNames.contains("correlation_id"));
    }

    @Test
    void testKafkaHeaderFieldsNotAppliedToNativeFormat() {
        Map<String, Object> configMap = new HashMap<>();
        configMap.put("bootstrap.servers", "localhost:9092");
        configMap.put("topic", "test");
        configMap.put("format", "native");
        configMap.put("kafka_headers_fields", Arrays.asList("correlation_id"));

        KafkaSourceConfig sourceConfig = new KafkaSourceConfig(ReadonlyConfig.fromMap(configMap));

        CatalogTable catalogTable =
                sourceConfig.getMapMetadata().get(TablePath.of("test")).getCatalogTable();
        SeaTunnelRowType rowType = catalogTable.getSeaTunnelRowType();

        // NATIVE format already has its own fixed schema; header fields should NOT be added
        List<String> fieldNames = Arrays.asList(rowType.getFieldNames());
        Assertions.assertFalse(
                fieldNames.contains("correlation_id"),
                "NATIVE format should not add kafka_headers_fields to schema");
    }

    @Test
    void testDeserializationWithSchema() {
        Map<String, Object> schemaFields = new HashMap<>();
        schemaFields.put("id", "int");
        schemaFields.put("name", "string");
        schemaFields.put("description", "string");
        schemaFields.put("weight", "string");

        Map<String, Object> schema = new HashMap<>();
        schema.put("fields", schemaFields);
        schema.put(TABLE.key(), "db1.table1");

        Map<String, Object> configMap = new HashMap<>();
        configMap.put("bootstrap.servers", "localhost:9092");
        configMap.put("group.id", "test");
        configMap.put("topic", "test");
        configMap.put("schema", schema);
        configMap.put("format", "text");

        KafkaSourceConfig sourceConfig = new KafkaSourceConfig(ReadonlyConfig.fromMap(configMap));

        DeserializationSchema<SeaTunnelRow> deserializationSchema =
                sourceConfig
                        .getMapMetadata()
                        .get(TablePath.of("db1.table1"))
                        .getDeserializationSchema();

        Assertions.assertNotNull(deserializationSchema);
    }

    @Test
    void testSchemaTableWithMultipleDotsCanBeUsedAsOpaqueTablePath() {
        String table = "reg.country.user_activity.activity";

        Map<String, Object> schemaFields = new HashMap<>();
        schemaFields.put("id", "int");
        schemaFields.put("name", "string");

        Map<String, Object> schema = new HashMap<>();
        schema.put("fields", schemaFields);
        schema.put(TABLE.key(), table);

        Map<String, Object> configMap = new HashMap<>();
        configMap.put("bootstrap.servers", "localhost:9092");
        configMap.put("group.id", "test");
        configMap.put("topic", "test");
        configMap.put("schema", schema);
        configMap.put("format", "json");

        KafkaSourceConfig sourceConfig = new KafkaSourceConfig(ReadonlyConfig.fromMap(configMap));

        Assertions.assertNotNull(sourceConfig.getMapMetadata().get(TablePath.of(null, table)));
    }

    // With the option enabled on the source, a message whose ROW value was written by an enabled
    // sink reads back with a null ROW field.
    @Test
    void testAvroRowNullableDeserializesNullRowField() throws IOException {
        KafkaSourceConfig sourceConfig =
                new KafkaSourceConfig(ReadonlyConfig.fromMap(avroSourceConfig(true)));
        ConsumerMetadata metadata = sourceConfig.getMapMetadata().get(TablePath.of("test"));
        SeaTunnelRowType rowType = metadata.getCatalogTable().getSeaTunnelRowType();
        Assertions.assertEquals(2, rowType.getTotalFields());

        DeserializationSchema<SeaTunnelRow> deserializationSchema =
                metadata.getDeserializationSchema();
        // The AVRO schema is always the delegate of the event time wrapper.
        Assertions.assertInstanceOf(
                KafkaEventTimeDeserializationSchema.class, deserializationSchema);
        Assertions.assertInstanceOf(
                AvroDeserializationSchema.class,
                ((KafkaEventTimeDeserializationSchema) deserializationSchema).getDelegate());

        SeaTunnelRow sourceRow = new SeaTunnelRow(rowType.getTotalFields());
        sourceRow.setField(rowType.indexOf("id"), 1);
        sourceRow.setField(rowType.indexOf("payload"), null);
        byte[] message = new AvroSerializationSchema(rowType, true).serialize(sourceRow);

        SeaTunnelRow row = deserializationSchema.deserialize(message);

        Assertions.assertEquals(1, row.getField(rowType.indexOf("id")));
        Assertions.assertNull(row.getField(rowType.indexOf("payload")));
    }

    // The option is opt-in: when it is absent the source keeps the legacy ROW layout, so messages
    // written with the default layout still read back unchanged.
    @Test
    void testAvroRowNullableAbsentKeepsLegacyLayout() throws IOException {
        assertLegacyAvroLayoutRoundTrip(null);
    }

    @Test
    void testAvroRowNullableFalseKeepsLegacyLayout() throws IOException {
        assertLegacyAvroLayoutRoundTrip(false);
    }

    // The option has to be declared by the source factory, otherwise the unknown option validator
    // rejects a job that sets avro_row_nullable.
    @Test
    void testKafkaSourceFactoryAcceptsAvroRowNullable() {
        Assertions.assertTrue(
                new KafkaSourceFactory()
                        .optionRule()
                        .getOptionalOptions()
                        .contains(AvroFormatOptions.AVRO_ROW_NULLABLE));
        Assertions.assertFalse(AvroFormatOptions.AVRO_ROW_NULLABLE.defaultValue());
    }

    /**
     * Builds an AVRO source config whose schema contains a nested ROW field, as a nested map is the
     * idiomatic way to declare a ROW in the schema block.
     *
     * @param rowNullable value for the avro_row_nullable option, or null to leave it unset
     * @return config map accepted by {@link KafkaSourceConfig}
     */
    private static Map<String, Object> avroSourceConfig(Boolean rowNullable) {
        Map<String, Object> payloadFields = new LinkedHashMap<>();
        payloadFields.put("InnerID", "int");
        Map<String, Object> schemaFields = new LinkedHashMap<>();
        schemaFields.put("id", "int");
        schemaFields.put("payload", payloadFields);
        Map<String, Object> schema = new HashMap<>();
        schema.put("fields", schemaFields);

        Map<String, Object> configMap = new HashMap<>();
        configMap.put("bootstrap.servers", "localhost:9092");
        configMap.put("group.id", "test");
        configMap.put("topic", "test");
        configMap.put("schema", schema);
        configMap.put("format", "avro");
        if (rowNullable != null) {
            configMap.put(AvroFormatOptions.AVRO_ROW_NULLABLE.key(), rowNullable);
        }
        return configMap;
    }

    /**
     * Serializes a row with a present ROW value in the legacy layout and asserts that the source
     * schema built from the given config reads it back unchanged.
     *
     * @param rowNullable value for the avro_row_nullable option, or null to leave it unset
     */
    private static void assertLegacyAvroLayoutRoundTrip(Boolean rowNullable) throws IOException {
        KafkaSourceConfig sourceConfig =
                new KafkaSourceConfig(ReadonlyConfig.fromMap(avroSourceConfig(rowNullable)));
        ConsumerMetadata metadata = sourceConfig.getMapMetadata().get(TablePath.of("test"));
        SeaTunnelRowType rowType = metadata.getCatalogTable().getSeaTunnelRowType();

        SeaTunnelRow sourceRow = new SeaTunnelRow(rowType.getTotalFields());
        sourceRow.setField(rowType.indexOf("id"), 1);
        sourceRow.setField(rowType.indexOf("payload"), new SeaTunnelRow(new Object[] {42}));
        byte[] message = new AvroSerializationSchema(rowType, false).serialize(sourceRow);

        SeaTunnelRow row = metadata.getDeserializationSchema().deserialize(message);

        Assertions.assertEquals(1, row.getField(rowType.indexOf("id")));
        Assertions.assertEquals(
                42, ((SeaTunnelRow) row.getField(rowType.indexOf("payload"))).getField(0));
    }

    /** CDC JSON formats whose deserializer owns an ignore-parse-errors switch. */
    private static final List<String> CDC_FORMATS =
            Arrays.asList("canal_json", "ogg_json", "maxwell_json", "debezium_json");

    private static final byte[] NOT_JSON = "{not json".getBytes(StandardCharsets.UTF_8);

    @Test
    void testCdcFormatDeserializersSurfaceParseErrors() throws IOException {
        for (String format : CDC_FORMATS) {
            for (String errorHandleWay : Arrays.asList(null, "fail", "skip")) {
                DeserializationSchema<SeaTunnelRow> schema =
                        cdcConfig(format, errorHandleWay, false)
                                .getMapMetadata()
                                .get(TablePath.of("test"))
                                .getDeserializationSchema();
                String label = format + " / " + errorHandleWay;
                RowCollector collector = new RowCollector();
                Assertions.assertThrows(
                        SeaTunnelRuntimeException.class,
                        () -> schema.deserialize(NOT_JSON, collector),
                        label + ": malformed JSON must reach the emitter");
                Assertions.assertThrows(
                        SeaTunnelRuntimeException.class,
                        () -> schema.deserialize(unknownOperation(format), collector),
                        label + ": unknown operation must reach the emitter");
                Assertions.assertTrue(collector.rows.isEmpty(), label);
                schema.deserialize(insert(format), collector);
                Assertions.assertEquals(1, collector.rows.size(), label);
                Assertions.assertEquals(1, collector.rows.get(0).getField(0), label);
                Assertions.assertEquals("a", collector.rows.get(0).getField(1), label);
            }
        }
    }

    @Test
    void testFormatErrorHandleWayFailRejectsMalformedCdcMessages() {
        for (String format : CDC_FORMATS) {
            for (String errorHandleWay : Arrays.asList(null, "fail")) {
                KafkaSourceConfig config = cdcConfig(format, errorHandleWay, false);
                String label = format + " / " + errorHandleWay;
                RowCollector collector = new RowCollector();
                KafkaSourceSplitState state = emitterState();
                Assertions.assertThrows(
                        SeaTunnelRuntimeException.class,
                        () -> emit(config, 7L, NOT_JSON, collector, state),
                        label);
                Assertions.assertThrows(
                        SeaTunnelRuntimeException.class,
                        () -> emit(config, 8L, unknownOperation(format), collector, state),
                        label);
                Assertions.assertTrue(collector.rows.isEmpty(), label);
                Assertions.assertEquals(
                        -1L, state.getCurrentOffset(), label + ": offset not advanced");
            }
        }
    }

    @Test
    void testMaxwellFailureOmitsRowAndNestedExceptionValues() {
        byte[] record =
                bytes(
                        "{\"type\":\"private-operation\",\"data\":{\"id\":1,\"name\":\"private-row\"}}");
        SeaTunnelRuntimeException failure = assertCdcFailure("maxwell_json", record);
        Assertions.assertTrue(failure.getMessage().contains("Maxwell JSON"));
    }

    @Test
    void testMalformedCdcJsonOmitsParserInput() {
        for (String format : CDC_FORMATS) {
            assertCdcFailure(format, bytes("{private-input"));
        }
    }

    private static SeaTunnelRuntimeException assertCdcFailure(String format, byte[] message) {
        KafkaSourceConfig config = cdcConfig(format, null, false);
        RowCollector collector = new RowCollector();
        KafkaSourceSplitState state = emitterState();
        SeaTunnelRuntimeException failure =
                Assertions.assertThrows(
                        SeaTunnelRuntimeException.class,
                        () -> emit(config, 7L, message, collector, state));
        Assertions.assertFalse(failure.getMessage().contains("private-"), format);
        Assertions.assertTrue(failure.getMessage().contains("COMMON-02"), format);
        Assertions.assertTrue(
                failure.getMessage().contains("topic: test, partition: 0, offset: 7"), format);
        Assertions.assertNull(failure.getCause(), format);
        Assertions.assertEquals(-1L, state.getCurrentOffset());
        Assertions.assertTrue(collector.rows.isEmpty());
        return failure;
    }

    @Test
    void testDeliveryFailureDoesNotAdvanceOffset() throws Exception {
        for (String format : CDC_FORMATS) {
            for (String policy : Arrays.asList("skip", "fail")) {
                KafkaSourceConfig config = cdcConfig(format, policy, false);
                KafkaRecordEmitter emitter =
                        new KafkaRecordEmitter(
                                config.getMapMetadata(), config.getMessageFormatErrorHandleWay());
                KafkaSourceSplitState state = emitterState();
                state.setCurrentOffset(7L);
                boolean multiRow = "canal_json".equals(format);
                byte[] value =
                        multiRow
                                ? bytes("{\"type\":\"INSERT\",\"data\":[{\"id\":3},{\"id\":4}]}")
                                : insert(format);
                ConsumerRecord<byte[], byte[]> message =
                        new ConsumerRecord<>("test", 0, 7L, null, value);
                IllegalStateException failure = new IllegalStateException("downstream failure");
                RowCollector rejecting =
                        new RowCollector() {
                            @Override
                            public void collect(SeaTunnelRow row) {
                                if (multiRow && Integer.valueOf(3).equals(row.getField(0))) {
                                    super.collect(row);
                                    return;
                                }
                                throw failure;
                            }
                        };
                Assertions.assertSame(
                        failure,
                        Assertions.assertThrows(
                                IllegalStateException.class,
                                () -> emitter.emitRecord(message, rejecting, state),
                                format + policy));
                Assertions.assertEquals(multiRow ? 1 : 0, rejecting.rows.size());
                Assertions.assertEquals(7L, state.getCurrentOffset());
                RowCollector retry = new RowCollector();
                emitter.emitRecord(message, retry, state);
                Assertions.assertEquals(multiRow ? 2 : 1, retry.rows.size());
                Assertions.assertEquals(8L, state.getCurrentOffset());
            }
        }
    }

    @Test
    void testCanalConvertsTheWholeMessageBeforeEmittingRows() throws Exception {
        byte[] bad = bytes("{\"type\":\"INSERT\",\"data\":[{\"id\":2},{\"id\":\"bad\"}]}");
        byte[] good = bytes("{\"type\":\"INSERT\",\"data\":[{\"id\":3},{\"id\":4}]}");
        for (String policy : Arrays.asList("fail", "skip")) {
            KafkaSourceConfig config = cdcConfig("canal_json", policy, false);
            RowCollector collector = new RowCollector();
            KafkaSourceSplitState state = emitterState();
            emit(config, 6L, insert("canal_json"), collector, state);
            if ("fail".equals(policy)) {
                Assertions.assertThrows(
                        SeaTunnelRuntimeException.class,
                        () -> emit(config, 7L, bad, collector, state));
                Assertions.assertEquals(7L, state.getCurrentOffset());
            } else {
                emit(config, 7L, bad, collector, state);
                Assertions.assertEquals(8L, state.getCurrentOffset());
            }
            Assertions.assertEquals(1, collector.rows.size(), policy);
            Assertions.assertEquals(1, collector.rows.get(0).getField(0));
            long next = state.getCurrentOffset();
            emit(config, next, good, collector, state);
            Assertions.assertEquals(next + 1, state.getCurrentOffset());
            Assertions.assertEquals(3, collector.rows.size());
            Assertions.assertEquals(3, collector.rows.get(1).getField(0));
            Assertions.assertEquals(4, collector.rows.get(2).getField(0));
        }
    }

    @Test
    void testFormatErrorHandleWaySkipDropsMalformedCdcMessages() throws Exception {
        for (String format : CDC_FORMATS) {
            KafkaSourceConfig config = cdcConfig(format, "skip", false);
            RowCollector collector = new RowCollector();
            KafkaSourceSplitState state = emitterState();
            emit(config, 7L, NOT_JSON, collector, state);
            Assertions.assertEquals(
                    8L, state.getCurrentOffset(), format + ": skipped offset advanced");
            emit(config, 8L, unknownOperation(format), collector, state);
            Assertions.assertTrue(collector.rows.isEmpty(), format + ": bad messages are dropped");
            emit(config, 9L, insert(format), collector, state);
            Assertions.assertEquals(1, collector.rows.size(), format + ": good message still read");
            Assertions.assertEquals(10L, state.getCurrentOffset(), format);
        }
    }

    @Test
    void testFormatErrorHandleWayAppliesToDebeziumTableFilterDispatcher() throws Exception {
        KafkaSourceConfig failing = cdcConfig("debezium_json", null, true);
        Assertions.assertTrue(
                ((KafkaEventTimeDeserializationSchema)
                                        failing.getMapMetadata()
                                                .get(TablePath.of("test"))
                                                .getDeserializationSchema())
                                .getDelegate()
                        instanceof DebeziumJsonDeserializationSchemaDispatcher);
        Assertions.assertThrows(
                SeaTunnelRuntimeException.class,
                () -> emit(failing, 1L, NOT_JSON, new RowCollector(), emitterState()));
        Assertions.assertThrows(
                SeaTunnelRuntimeException.class,
                () ->
                        emit(
                                failing,
                                1L,
                                unknownOperation("debezium_json"),
                                new RowCollector(),
                                emitterState()));

        KafkaSourceConfig skipping = cdcConfig("debezium_json", "skip", true);
        RowCollector collector = new RowCollector();
        KafkaSourceSplitState state = emitterState();
        emit(skipping, 1L, NOT_JSON, collector, state);
        emit(skipping, 2L, unknownOperation("debezium_json"), collector, state);
        Assertions.assertTrue(collector.rows.isEmpty());
        emit(skipping, 3L, insert("debezium_json"), collector, state);
        Assertions.assertEquals(1, collector.rows.size());
        Assertions.assertEquals(4L, state.getCurrentOffset());
    }

    @Test
    void strictDebeziumFilterSkipsTablelessLogicalMessageThenEmitsNextRow() throws Exception {
        KafkaSourceConfig config = cdcConfig("debezium_json", null, true);
        RowCollector collector = new RowCollector();
        KafkaSourceSplitState state = emitterState();
        emit(
                config,
                6L,
                bytes(
                        "{\"op\":\"m\",\"source\":{\"connector\":\"postgresql\",\"schema\":null,\"table\":null}}"),
                collector,
                state);
        Assertions.assertTrue(collector.rows.isEmpty());
        Assertions.assertEquals(7L, state.getCurrentOffset());
        emit(config, 7L, insert("debezium_json"), collector, state);
        Assertions.assertEquals(1, collector.rows.size());
        Assertions.assertEquals(8L, state.getCurrentOffset());
        Assertions.assertThrows(
                SeaTunnelRuntimeException.class,
                () ->
                        emit(
                                config,
                                8L,
                                bytes(
                                        "{\"op\":\"c\",\"source\":{\"connector\":\"postgresql\"},\"after\":{\"id\":2}}"),
                                collector,
                                state));
        Assertions.assertEquals(8L, state.getCurrentOffset());
        Assertions.assertEquals(1, collector.rows.size());
    }

    private static KafkaSourceConfig cdcConfig(
            String format, String errorHandleWay, boolean debeziumTableFilter) {
        Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("id", "int");
        fields.put("name", "string");
        Map<String, Object> schema = new HashMap<>();
        schema.put("fields", fields);

        Map<String, Object> configMap = new HashMap<>();
        configMap.put("bootstrap.servers", "localhost:9092");
        configMap.put("topic", "test");
        configMap.put("schema", schema);
        configMap.put("format", format);
        configMap.put(DEBEZIUM_RECORD_INCLUDE_SCHEMA.key(), false);
        if (errorHandleWay != null) {
            configMap.put(MESSAGE_FORMAT_ERROR_HANDLE_WAY_OPTION.key(), errorHandleWay);
        }
        if (debeziumTableFilter) {
            Map<String, Object> filter = new HashMap<>();
            filter.put(DATABASE_NAME.key(), "db");
            filter.put(TABLE_NAME.key(), "t");
            configMap.put(DEBEZIUM_RECORD_TABLE_FILTER.key(), filter);
        }
        return new KafkaSourceConfig(ReadonlyConfig.fromMap(configMap));
    }

    /** Runs one record through {@link KafkaRecordEmitter} exactly as the source reader does. */
    private static void emit(
            KafkaSourceConfig config,
            long offset,
            byte[] value,
            RowCollector collector,
            KafkaSourceSplitState state)
            throws Exception {
        KafkaRecordEmitter emitter =
                new KafkaRecordEmitter(
                        config.getMapMetadata(), config.getMessageFormatErrorHandleWay());
        emitter.emitRecord(new ConsumerRecord<>("test", 0, offset, null, value), collector, state);
    }

    private static KafkaSourceSplitState emitterState() {
        return new KafkaSourceSplitState(
                new KafkaSourceSplit(TablePath.of("test"), new TopicPartition("test", 0)));
    }

    private static byte[] insert(String format) {
        switch (format) {
            case "canal_json":
                return bytes(
                        "{\"data\":[{\"id\":1,\"name\":\"a\"}],\"database\":\"db\",\"table\":\"t\","
                                + "\"type\":\"INSERT\",\"ts\":1,\"isDdl\":false,\"old\":null}");
            case "ogg_json":
                return bytes(
                        "{\"table\":\"DB.T\",\"op_type\":\"I\",\"op_ts\":\"2020-05-13 15:40:07.000000\","
                                + "\"after\":{\"id\":1,\"name\":\"a\"}}");
            case "maxwell_json":
                return bytes(
                        "{\"database\":\"db\",\"table\":\"t\",\"type\":\"insert\",\"ts\":1,"
                                + "\"data\":{\"id\":1,\"name\":\"a\"}}");
            case "debezium_json":
                return bytes(
                        "{\"before\":null,\"after\":{\"id\":1,\"name\":\"a\"},"
                                + "\"source\":{\"connector\":\"mysql\",\"db\":\"db\",\"table\":\"t\"},"
                                + "\"op\":\"c\",\"ts_ms\":1}");
            default:
                throw new IllegalArgumentException(format);
        }
    }

    private static byte[] unknownOperation(String format) {
        switch (format) {
            case "canal_json":
                return bytes(
                        "{\"data\":[{\"id\":1,\"name\":\"a\"}],\"database\":\"db\",\"table\":\"t\","
                                + "\"type\":\"XX\",\"isDdl\":false}");
            case "ogg_json":
                return bytes("{\"table\":\"DB.T\",\"op_type\":\"X\",\"after\":{\"id\":1}}");
            case "maxwell_json":
                return bytes(
                        "{\"database\":\"db\",\"table\":\"t\",\"type\":\"bogus\",\"data\":{\"id\":1}}");
            case "debezium_json":
                return bytes(
                        "{\"after\":{\"id\":1,\"name\":\"a\"},"
                                + "\"source\":{\"connector\":\"mysql\",\"db\":\"db\",\"table\":\"t\"},"
                                + "\"op\":\"x\"}");
            default:
                throw new IllegalArgumentException(format);
        }
    }

    private static byte[] bytes(String json) {
        return json.getBytes(StandardCharsets.UTF_8);
    }

    private static class RowCollector implements Collector<SeaTunnelRow> {
        private final List<SeaTunnelRow> rows = new ArrayList<>();

        @Override
        public void collect(SeaTunnelRow record) {
            rows.add(record);
        }

        @Override
        public Object getCheckpointLock() {
            return this;
        }
    }
}
