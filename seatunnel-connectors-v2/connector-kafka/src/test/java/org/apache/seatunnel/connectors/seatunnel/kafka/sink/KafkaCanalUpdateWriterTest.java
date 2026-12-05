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

package org.apache.seatunnel.connectors.seatunnel.kafka.sink;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.serialization.DefaultSerializer;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.table.catalog.CatalogTableUtil;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.DecimalType;
import org.apache.seatunnel.api.table.type.RowKind;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.connectors.seatunnel.kafka.state.KafkaSinkState;
import org.apache.seatunnel.format.json.canal.CanalJsonDeserializationSchema;

import org.apache.kafka.clients.producer.ProducerRecord;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import static org.apache.seatunnel.api.table.type.CommonOptions.EVENT_TIME;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Verifies opt-in Canal pairing, transport ownership and checkpoint recovery without a broker. */
class KafkaCanalUpdateWriterTest {
    private static final SeaTunnelRowType TYPE =
            new SeaTunnelRowType(
                    new String[] {"id", "amount", "route"},
                    new SeaTunnelDataType[] {
                        BasicType.INT_TYPE, new DecimalType(38, 18), BasicType.STRING_TYPE
                    });
    private final ObjectMapper mapper = new ObjectMapper();

    private static Map<String, Object> config(String semantics) {
        Map<String, Object> config = new HashMap<>();
        config.put("bootstrap.servers", "unused:9092");
        config.put("topic", "${route}");
        config.put("format", "canal_json");
        config.put("merge_update_event", true);
        config.put("partition_key_fields", Collections.singletonList("id"));
        config.put("semantics", semantics);
        return config;
    }

    private static SeaTunnelRow row(RowKind kind, int id, String amount, String route) {
        SeaTunnelRow row = new SeaTunnelRow(new Object[] {id, new BigDecimal(amount), route});
        row.setRowKind(kind);
        row.setTableId("db.orders");
        return row;
    }

    private static KafkaProduceSender<byte[], byte[]> sender(String semantics) {
        KafkaProduceSender<byte[], byte[]> sender = mock(KafkaProduceSender.class);
        when(sender.snapshotState(anyLong()))
                .thenAnswer(
                        call ->
                                "EXACTLY_ONCE".equals(semantics)
                                        ? Collections.singletonList(
                                                new KafkaSinkState(
                                                        "tx",
                                                        "prefix",
                                                        call.getArgument(0),
                                                        new Properties()))
                                        : Collections.emptyList());
        return sender;
    }

    private static KafkaSinkWriter writer(
            Map<String, Object> config,
            List<KafkaSinkState> state,
            KafkaProduceSender<byte[], byte[]> sender) {
        SinkWriter.Context context = mock(SinkWriter.Context.class);
        when(context.getNumberOfParallelSubtasks()).thenReturn(1);
        return new KafkaSinkWriter(context, TYPE, ReadonlyConfig.fromMap(config), state, sender);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void configuredTransactionPrefixDoesNotFenceAnotherWriter(boolean merge) {
        Map<String, Object> config = config("EXACTLY_ONCE");
        config.put("merge_update_event", merge);
        config.put("transaction_prefix", "orders-job");
        List<String> transactionIds = new ArrayList<>();
        for (int index = 0; index < 2; index++) {
            SinkWriter.Context context = mock(SinkWriter.Context.class);
            when(context.getIndexOfSubtask()).thenReturn(index);
            when(context.getNumberOfParallelSubtasks()).thenReturn(2);
            KafkaProduceSender<byte[], byte[]> sender = sender("EXACTLY_ONCE");
            KafkaSinkWriter writer =
                    new KafkaSinkWriter(
                            context,
                            TYPE,
                            ReadonlyConfig.fromMap(config),
                            Collections.emptyList(),
                            sender);
            ArgumentCaptor<String> transaction = ArgumentCaptor.forClass(String.class);
            verify(sender).beginTransaction(transaction.capture());
            transactionIds.add(transaction.getValue());
            writer.close();
        }
        Assertions.assertNotEquals(
                transactionIds.get(0),
                transactionIds.get(1),
                "Concurrent producers using one configured job prefix must not fence each other");
    }

    @ParameterizedTest
    @ValueSource(strings = {"NON", "AT_LEAST_ONCE", "EXACTLY_ONCE"})
    void checkpointBetweenImagesRestoresImmutableBefore(String semantics) throws Exception {
        KafkaProduceSender<byte[], byte[]> firstSender = sender(semantics);
        KafkaSinkWriter first = writer(config(semantics), Collections.emptyList(), firstSender);
        SeaTunnelRow before =
                row(RowKind.UPDATE_BEFORE, 1, "1234567890123456.123456789012345678", "orders");
        first.write(before);
        verify(firstSender, never()).send(any());
        first.prepareCommit();
        List<KafkaSinkState> snapshot = first.snapshotState(7);
        Assertions.assertEquals(1, snapshot.size());
        // Simulate engine serialization, then mutate the exact source object.
        DefaultSerializer<KafkaSinkState> serializer = new DefaultSerializer<>();
        KafkaSinkState restored = serializer.deserialize(serializer.serialize(snapshot.get(0)));
        before.setField(1, BigDecimal.ZERO);
        first.write(row(RowKind.UPDATE_AFTER, 1, "2.0", "orders"));

        KafkaProduceSender<byte[], byte[]> secondSender = sender(semantics);
        KafkaSinkWriter second =
                writer(config(semantics), Collections.singletonList(restored), secondSender);
        second.write(row(RowKind.UPDATE_AFTER, 1, "3.0", "orders"));
        ArgumentCaptor<ProducerRecord> captured = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(secondSender).send(captured.capture());
        String text =
                new String(
                        (byte[]) captured.getValue().value(),
                        java.nio.charset.StandardCharsets.UTF_8);
        Assertions.assertTrue(text.contains("1234567890123456.123456789012345678"), text);
        JsonNode value = mapper.readTree(text);
        Assertions.assertEquals("UPDATE", value.get("type").asText());
        Assertions.assertEquals(
                0,
                new BigDecimal("3.0")
                        .compareTo(value.get("data").get(0).get("amount").decimalValue()));
        List<SeaTunnelRow> decoded = new ArrayList<>();
        CanalJsonDeserializationSchema.builder(CatalogTableUtil.getCatalogTable("orders", TYPE))
                .setIgnoreParseErrors(false)
                .build()
                .deserialize(
                        (byte[]) captured.getValue().value(),
                        new Collector<SeaTunnelRow>() {
                            @Override
                            public void collect(SeaTunnelRow record) {
                                decoded.add(record);
                            }

                            @Override
                            public Object getCheckpointLock() {
                                return this;
                            }
                        });
        Assertions.assertEquals(2, decoded.size());
        Assertions.assertEquals(RowKind.UPDATE_BEFORE, decoded.get(0).getRowKind());
        Assertions.assertEquals(RowKind.UPDATE_AFTER, decoded.get(1).getRowKind());
        Assertions.assertEquals(
                new BigDecimal("1234567890123456.123456789012345678"), decoded.get(0).getField(1));
        Assertions.assertEquals(
                0, new BigDecimal("3.0").compareTo((BigDecimal) decoded.get(1).getField(1)));
        Assertions.assertNull(second.snapshotState(8).get(0).getPendingCanalUpdate());
        second.close();
        first.close();
    }

    @Test
    void bufferRestoreUsesConnectorLoaderInsteadOfEngineThreadLoader() throws Exception {
        KafkaProduceSender<byte[], byte[]> firstSender = sender("NON");
        KafkaSinkWriter first = writer(config("NON"), Collections.emptyList(), firstSender);
        first.write(row(RowKind.UPDATE_BEFORE, 1, "1", "orders"));
        List<KafkaSinkState> state = first.snapshotState(1);
        ClassLoader original = Thread.currentThread().getContextClassLoader();
        KafkaSinkWriter restored;
        try {
            Thread.currentThread().setContextClassLoader(new ClassLoader(null) {});
            restored = writer(config("NON"), state, sender("NON"));
        } finally {
            Thread.currentThread().setContextClassLoader(original);
        }
        restored.write(row(RowKind.UPDATE_AFTER, 1, "2", "orders"));
        restored.close();
        first.write(row(RowKind.UPDATE_AFTER, 1, "2", "orders"));
        first.close();
    }

    @Test
    void readsCheckpointSerializedByThePreMergeClass() throws Exception {
        // Generated with ObjectOutputStream from KafkaSinkState at
        // e7f08dc52e9b7f349f4ec907c56c6420965c146e.
        String legacy =
                "rO0ABXNyAERvcmcuYXBhY2hlLnNlYXR1bm5lbC5jb25uZWN0b3JzLnNlYXR1bm5lbC5rYWZrYS5zdGF0ZS5LYWZrYVNpbmtTdGF0ZSfRSzqS4Vs5AgAESgAMY2hlY2twb2ludElkTAAPa2Fma2FQcm9wZXJ0aWVzdAAWTGphdmEvdXRpbC9Qcm9wZXJ0aWVzO0wADXRyYW5zYWN0aW9uSWR0ABJMamF2YS9sYW5nL1N0cmluZztMABN0cmFuc2FjdGlvbklkUHJlZml4cQB+AAJ4cAAAAAAAAAAHc3IAFGphdmEudXRpbC5Qcm9wZXJ0aWVzORLQenA2PpgCAAFMAAhkZWZhdWx0c3EAfgABeHIAE2phdmEudXRpbC5IYXNodGFibGUTuw8lIUrkuAMAAkYACmxvYWRGYWN0b3JJAAl0aHJlc2hvbGR4cD9AAAAAAAACdwgAAAADAAAAAHhwdAAIbGVnYWN5LTd0AAZsZWdhY3k=";
        KafkaSinkState restored =
                new DefaultSerializer<KafkaSinkState>()
                        .deserialize(java.util.Base64.getDecoder().decode(legacy));
        Assertions.assertEquals("legacy-7", restored.getTransactionId());
        Assertions.assertEquals("legacy", restored.getTransactionIdPrefix());
        Assertions.assertEquals(7, restored.getCheckpointId());
        Assertions.assertTrue(restored.getKafkaProperties().isEmpty());
        Assertions.assertNull(restored.getPendingCanalUpdate());
        KafkaProduceSender<byte[], byte[]> sender = sender("EXACTLY_ONCE");
        KafkaSinkWriter writer =
                writer(config("EXACTLY_ONCE"), Collections.singletonList(restored), sender);
        verify(sender).abortTransaction(8);
        verify(sender).beginTransaction("legacy-8");
        writer.close();
    }

    @Test
    void disabledOptionKeepsDeleteInsertAndOldStateConstructor() throws Exception {
        Map<String, Object> config = config("NON");
        config.put("merge_update_event", false);
        KafkaProduceSender<byte[], byte[]> sender = sender("NON");
        KafkaSinkState legacy = new KafkaSinkState(null, "prefix", 1, new Properties());
        Assertions.assertNull(legacy.getPendingCanalUpdate());
        KafkaSinkWriter writer = writer(config, Collections.singletonList(legacy), sender);
        writer.write(row(RowKind.UPDATE_BEFORE, 1, "1", "orders"));
        writer.write(row(RowKind.UPDATE_AFTER, 1, "2", "orders"));
        ArgumentCaptor<ProducerRecord> records = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(sender, times(2)).send(records.capture());
        Assertions.assertEquals(
                "DELETE", payload(records.getAllValues().get(0)).get("type").asText());
        Assertions.assertEquals(
                "INSERT", payload(records.getAllValues().get(1)).get("type").asText());
        Assertions.assertTrue(writer.snapshotState(2).isEmpty());
        writer.close();
    }

    @Test
    void changingKeysRoutesOrTablesRetainsDeleteAndInsert() throws Exception {
        for (int variant = 0; variant < 4; variant++) {
            KafkaProduceSender<byte[], byte[]> sender = sender("NON");
            KafkaSinkWriter writer = writer(config("NON"), Collections.emptyList(), sender);
            SeaTunnelRow before = row(RowKind.UPDATE_BEFORE, 1, "1", "old");
            if (variant == 3) {
                before.setTableId("db.first_schema.orders");
            }
            writer.write(before);
            SeaTunnelRow after =
                    row(
                            RowKind.UPDATE_AFTER,
                            variant == 0 ? 2 : 1,
                            "2",
                            variant == 1 ? "new" : "old");
            if (variant == 2) {
                after.setTableId("db.other");
            }
            if (variant == 3) {
                after.setTableId("db.second_schema.orders");
            }
            writer.write(after);
            ArgumentCaptor<ProducerRecord> records = ArgumentCaptor.forClass(ProducerRecord.class);
            verify(sender, times(2)).send(records.capture());
            Assertions.assertEquals("old", records.getAllValues().get(0).topic());
            Assertions.assertEquals(
                    "DELETE", payload(records.getAllValues().get(0)).get("type").asText());
            Assertions.assertEquals(
                    "INSERT", payload(records.getAllValues().get(1)).get("type").asText());
            writer.close();
        }
    }

    @Test
    void interleavedKeysAndUnmatchedAfterNeverInventOldImages() throws Exception {
        KafkaProduceSender<byte[], byte[]> sender = sender("NON");
        KafkaSinkWriter writer = writer(config("NON"), Collections.emptyList(), sender);
        writer.write(row(RowKind.UPDATE_BEFORE, 1, "1", "orders"));
        writer.write(row(RowKind.UPDATE_BEFORE, 2, "2", "orders"));
        writer.write(row(RowKind.UPDATE_AFTER, 1, "3", "orders"));
        writer.write(row(RowKind.UPDATE_AFTER, 2, "4", "orders"));
        ArgumentCaptor<ProducerRecord> records = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(sender, times(4)).send(records.capture());
        String[] types = {"DELETE", "DELETE", "INSERT", "INSERT"};
        for (int i = 0; i < types.length; i++) {
            Assertions.assertEquals(
                    types[i], payload(records.getAllValues().get(i)).get("type").asText());
        }
        writer.close();
    }

    @Test
    void finishRejectsPendingBeforeCommitButCloseOnlyReleasesTransport() throws Exception {
        KafkaProduceSender<byte[], byte[]> sender = sender("NON");
        KafkaSinkWriter writer = writer(config("NON"), Collections.emptyList(), sender);
        writer.write(row(RowKind.UPDATE_BEFORE, 1, "1", "orders"));
        Assertions.assertThrows(IllegalStateException.class, writer::finish);
        verify(sender, never()).prepareCommit();
        Assertions.assertDoesNotThrow(writer::close);
        verify(sender).close();
        verify(sender, never()).send(any());
    }

    @Test
    void savepointClosePreservesPendingStateForRestore() throws Exception {
        KafkaProduceSender<byte[], byte[]> sender = sender("NON");
        KafkaSinkWriter writer = writer(config("NON"), Collections.emptyList(), sender);
        writer.write(row(RowKind.UPDATE_BEFORE, 1, "1", "orders"));
        writer.prepareCommit();
        List<KafkaSinkState> state = writer.snapshotState(7L);
        Assertions.assertDoesNotThrow(writer::close);
        KafkaProduceSender<byte[], byte[]> restoredSender = sender("NON");
        KafkaSinkWriter restored = writer(config("NON"), state, restoredSender);
        restored.write(row(RowKind.UPDATE_AFTER, 1, "2", "orders"));
        restored.finish();
        restored.finish();
        restored.prepareCommit();
        verify(restoredSender).send(any());
        restored.close();
    }

    @Test
    void restoreCannotSilentlyDisableOrRescalePendingState() {
        KafkaSinkWriter first = writer(config("NON"), Collections.emptyList(), sender("NON"));
        first.write(row(RowKind.UPDATE_BEFORE, 1, "1", "orders"));
        List<KafkaSinkState> state = first.snapshotState(1);
        Map<String, Object> disabled = config("NON");
        disabled.put("merge_update_event", false);
        Assertions.assertThrows(
                IllegalArgumentException.class, () -> writer(disabled, state, sender("NON")));
        SinkWriter.Context rescaled = mock(SinkWriter.Context.class);
        when(rescaled.getNumberOfParallelSubtasks()).thenReturn(2);
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () ->
                        new KafkaSinkWriter(
                                rescaled,
                                TYPE,
                                ReadonlyConfig.fromMap(config("NON")),
                                state,
                                sender("NON")));
    }

    @Test
    void mergeRequiresIdentityFieldsAndCanalFormatBeforeOpeningTransport() {
        Map<String, Object> config = config("NON");
        config.remove("partition_key_fields");
        Assertions.assertThrows(
                KafkaSinkSerializer.LocalValidationException.class,
                () -> KafkaSinkSerializer.create(ReadonlyConfig.fromMap(config), TYPE));
        config.put("partition_key_fields", Collections.singletonList("id"));
        config.put("format", "json");
        Assertions.assertThrows(
                KafkaSinkSerializer.LocalValidationException.class,
                () -> KafkaSinkSerializer.create(ReadonlyConfig.fromMap(config), TYPE));
    }

    @Test
    void mergeRejectsContentPartitioningAndNullIdentity() {
        Map<String, Object> config = config("NON");
        config.put("assign_partitions", Collections.singletonList("orders"));
        Assertions.assertThrows(
                KafkaSinkSerializer.LocalValidationException.class,
                () -> KafkaSinkSerializer.create(ReadonlyConfig.fromMap(config), TYPE));
        config.remove("assign_partitions");
        for (Map<String, String> properties :
                java.util.Arrays.asList(
                        Collections.singletonMap("partitioner.class", "custom.Partitioner"),
                        Collections.singletonMap("partitioner.ignore.keys", "true"))) {
            config.put("kafka.config", properties);
            Assertions.assertThrows(
                    KafkaSinkSerializer.LocalValidationException.class,
                    () -> KafkaSinkSerializer.create(ReadonlyConfig.fromMap(config), TYPE));
        }
        KafkaProduceSender<byte[], byte[]> sender = sender("NON");
        KafkaSinkWriter writer = writer(config("NON"), Collections.emptyList(), sender);
        SeaTunnelRow row = row(RowKind.UPDATE_BEFORE, 1, "1", "orders");
        row.setField(0, null);
        Assertions.assertThrows(IllegalArgumentException.class, () -> writer.write(row));
        verify(sender, never()).send(any());
        writer.close();
    }

    @Test
    void keysStayStableAndProjectedValuesKeepMetadataAndHeaders() throws Exception {
        Map<String, Object> config = config("NON");
        config.put("kafka_headers_fields", Collections.singletonList("route"));
        config.put("kafka_message_value_fields", java.util.Arrays.asList("id", "amount"));
        KafkaProduceSender<byte[], byte[]> sender = sender("NON");
        KafkaSinkWriter writer = writer(config, Collections.emptyList(), sender);
        writer.write(row(RowKind.INSERT, 1, "1", "orders"));
        SeaTunnelRow before = row(RowKind.UPDATE_BEFORE, 1, "1", "orders");
        before.getOptions().put(EVENT_TIME.getName(), 123L);
        writer.write(before);
        SeaTunnelRow after = row(RowKind.UPDATE_AFTER, 1, "2", "orders");
        after.getOptions().put(EVENT_TIME.getName(), 456L);
        writer.write(after);
        writer.write(row(RowKind.DELETE, 1, "2", "orders"));
        ArgumentCaptor<ProducerRecord> records = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(sender, times(3)).send(records.capture());
        ProducerRecord insert = records.getAllValues().get(0);
        ProducerRecord update = records.getAllValues().get(1);
        ProducerRecord delete = records.getAllValues().get(2);
        Assertions.assertArrayEquals((byte[]) insert.key(), (byte[]) update.key());
        Assertions.assertArrayEquals((byte[]) insert.key(), (byte[]) delete.key());
        Assertions.assertEquals(456L, payload(update).get("ts").asLong());
        Assertions.assertFalse(payload(update).get("data").get(0).has("route"));
        Assertions.assertEquals(
                "orders",
                new String(
                        update.headers().lastHeader("route").value(),
                        java.nio.charset.StandardCharsets.UTF_8));
        writer.close();
    }

    @Test
    void absentMetadataDoesNotLeakFromPreviousRecord() throws Exception {
        Map<String, Object> config = config("NON");
        config.put("merge_update_event", false);
        KafkaProduceSender<byte[], byte[]> sender = sender("NON");
        KafkaSinkWriter writer = writer(config, Collections.emptyList(), sender);
        SeaTunnelRow first = row(RowKind.INSERT, 1, "1", "orders");
        first.getOptions().put(EVENT_TIME.getName(), 123L);
        writer.write(first);
        SeaTunnelRow second = row(RowKind.INSERT, 2, "2", "orders");
        second.setTableId("");
        writer.write(second);
        ArgumentCaptor<ProducerRecord> records = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(sender, times(2)).send(records.capture());
        JsonNode value = payload(records.getAllValues().get(1));
        Assertions.assertTrue(value.get("database").isNull());
        Assertions.assertTrue(value.get("table").isNull());
        Assertions.assertTrue(value.get("ts").isNull());
        writer.close();
    }

    @ParameterizedTest
    @ValueSource(strings = {"100.0", "3.0", "0.0000001", "1234567890123456.123456789012345678"})
    void mergingPreservesDecimalWireText(String amount) {
        KafkaProduceSender<byte[], byte[]> sender = sender("NON");
        KafkaSinkWriter writer = writer(config("NON"), Collections.emptyList(), sender);
        writer.write(row(RowKind.INSERT, 1, amount, "orders"));
        writer.write(row(RowKind.UPDATE_BEFORE, 1, amount, "orders"));
        writer.write(row(RowKind.UPDATE_AFTER, 1, amount, "orders"));
        ArgumentCaptor<ProducerRecord> records = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(sender, times(2)).send(records.capture());
        String numericField = "\"amount\":" + amount;
        for (ProducerRecord record : records.getAllValues()) {
            String value =
                    new String((byte[]) record.value(), java.nio.charset.StandardCharsets.UTF_8);
            Assertions.assertTrue(value.contains(numericField), value);
        }
        writer.close();
    }

    @Test
    void mergePreservesAllNumericTokensIncludingNestedValues() {
        String data =
                "[{\"id\":1,\"numbers\":[100.0,3.0,1.0E-7,-0.0,9223372036854775808],"
                        + "\"nested\":{\"amount\":1234567890123456.123456789012345678}}]";
        String before = "{\"old\":null,\"data\":" + data + ",\"type\":\"DELETE\"}";
        String after = "{\"old\":null,\"data\":" + data + ",\"type\":\"INSERT\"}";
        KafkaCanalUpdateBuffer buffer = new KafkaCanalUpdateBuffer(0, 1);
        List<ProducerRecord<byte[], byte[]>> sent = new ArrayList<>();
        buffer.write(
                RowKind.UPDATE_BEFORE,
                "db.orders",
                new ProducerRecord<>(
                        "orders",
                        new byte[] {1},
                        before.getBytes(java.nio.charset.StandardCharsets.UTF_8)),
                sent::add);
        buffer.write(
                RowKind.UPDATE_AFTER,
                "db.orders",
                new ProducerRecord<>(
                        "orders",
                        new byte[] {1},
                        after.getBytes(java.nio.charset.StandardCharsets.UTF_8)),
                sent::add);
        Assertions.assertEquals(1, sent.size());
        Assertions.assertEquals(
                "{\"old\":" + data + ",\"data\":" + data + ",\"type\":\"UPDATE\"}",
                new String(sent.get(0).value(), java.nio.charset.StandardCharsets.UTF_8));
        buffer.checkComplete();
    }

    @ParameterizedTest
    @ValueSource(strings = {"write", "prepare", "snapshot", "abort"})
    void failureCleanupDoesNotReplaceTheOriginalError(String operation) throws Exception {
        KafkaProduceSender<byte[], byte[]> sender = sender("EXACTLY_ONCE");
        KafkaSinkWriter writer = writer(config("EXACTLY_ONCE"), Collections.emptyList(), sender);
        writer.write(row(RowKind.UPDATE_BEFORE, 1, "1", "orders"));
        IllegalStateException original = new IllegalStateException("original transport failure");
        org.junit.jupiter.api.function.Executable action;
        switch (operation) {
            case "write":
                doThrow(original).when(sender).send(any());
                action = () -> writer.write(row(RowKind.UPDATE_AFTER, 1, "2", "orders"));
                break;
            case "prepare":
                doThrow(original).when(sender).prepareCommit();
                action = writer::prepareCommit;
                break;
            case "snapshot":
                doThrow(original).when(sender).snapshotState(1L);
                action = () -> writer.snapshotState(1L);
                break;
            default:
                doThrow(original).when(sender).abortTransaction();
                action = writer::abortPrepare;
        }
        Assertions.assertSame(
                original, Assertions.assertThrows(IllegalStateException.class, action));
        Assertions.assertDoesNotThrow(writer::close);
        verify(sender).close();
    }

    private JsonNode payload(ProducerRecord record) throws Exception {
        Assertions.assertNotNull(
                record.value(), "A buffered BEFORE must never become a Kafka tombstone");
        return mapper.readTree((byte[]) record.value());
    }
}
