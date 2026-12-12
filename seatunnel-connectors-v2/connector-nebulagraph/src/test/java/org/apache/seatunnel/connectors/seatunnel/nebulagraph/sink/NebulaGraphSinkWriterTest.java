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

package org.apache.seatunnel.connectors.seatunnel.nebulagraph.sink;

import org.apache.seatunnel.api.common.JobContext;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.DecimalType;
import org.apache.seatunnel.api.table.type.RowKind;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.common.constants.JobMode;
import org.apache.seatunnel.connectors.seatunnel.common.sink.AbstractSinkWriter;
import org.apache.seatunnel.connectors.seatunnel.nebulagraph.client.NebulaGraphClient;
import org.apache.seatunnel.connectors.seatunnel.nebulagraph.config.NebulaGraphSinkConfig;
import org.apache.seatunnel.connectors.seatunnel.nebulagraph.exception.NebulaGraphConnectorException;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.ObjectInputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class NebulaGraphSinkWriterTest {

    private static final SeaTunnelRowType ROW_TYPE =
            new SeaTunnelRowType(
                    new String[] {"id", "name", "age"},
                    new SeaTunnelDataType<?>[] {
                        BasicType.STRING_TYPE, BasicType.STRING_TYPE, BasicType.INT_TYPE
                    });
    private static final SeaTunnelRowType EDGE_ROW_TYPE =
            new SeaTunnelRowType(
                    new String[] {"source_id", "destination_id", "edge_rank", "strength"},
                    new SeaTunnelDataType<?>[] {
                        BasicType.STRING_TYPE,
                        BasicType.STRING_TYPE,
                        BasicType.LONG_TYPE,
                        BasicType.INT_TYPE
                    });

    @Test
    void restoresReleasedVertexSinkAndWritesItsConfiguredProperties() throws Exception {
        try (InputStream resource =
                getClass()
                        .getResourceAsStream(
                                "/serialization/nebulagraph-3.1.0-vertex-sink.base64")) {
            assertNotNull(resource);
            String fixture = new String(resource.readAllBytes(), StandardCharsets.US_ASCII);
            String[] parts = fixture.split("-----BEGIN BASE64-----", 2);
            assertEquals(2, parts.length);
            byte[] bytes = Base64.getMimeDecoder().decode(parts[1]);
            try (ObjectInputStream input = new ObjectInputStream(new ByteArrayInputStream(bytes))) {
                NebulaGraphSink sink = (NebulaGraphSink) input.readObject();
                NebulaGraphSinkConfig config = (NebulaGraphSinkConfig) input.readObject();
                sink.setJobContext(new JobContext().setJobMode(JobMode.STREAMING));
                assertFalse(config.writesEdges());
                assertEquals("test", config.getSpace());
                assertEquals(3, config.getBatchSize());

                RecordingClient client = new RecordingClient();
                NebulaGraphSinkWriter writer =
                        new NebulaGraphSinkWriter(
                                config,
                                sink.getWriteCatalogTable().get().getSeaTunnelRowType(),
                                client);
                writer.write(new SeaTunnelRow(new Object[] {"p1", 31}));
                writer.prepareCommit();
                writer.close();
                assertEquals(1, client.statements.size());
                assertTrue(
                        client.statements
                                .get(0)
                                .startsWith("INSERT VERTEX IF NOT EXISTS `person`"));
                assertEquals(Collections.singletonMap("value_0_0", 31L), client.parameters.get(0));
            }
        }
    }

    @Test
    void flushesAtBatchBoundaryAndCheckpoint() throws Exception {
        RecordingClient client = new RecordingClient();
        NebulaGraphSinkConfig config = config(Collections.singletonMap("batch_size", 2));
        NebulaGraphSinkWriter writer = new NebulaGraphSinkWriter(config, ROW_TYPE, client);

        writer.write(row("p1", "Alice", 31));
        assertEquals(0, client.statements.size());
        writer.write(row("p2", "Bob", 29));
        assertEquals(1, client.statements.size());

        writer.write(row("p3", "Carol", 42));
        writer.prepareCommit();
        assertEquals(2, client.statements.size());
        assertEquals(42L, client.parameters.get(1).get("value_0_1"));
        writer.close();
    }

    @Test
    void rejectsNullVertexIdsBeforeWriting() throws Exception {
        RecordingClient client = new RecordingClient();
        NebulaGraphSinkWriter writer =
                new NebulaGraphSinkWriter(config(Collections.emptyMap()), ROW_TYPE, client);

        assertThrows(
                NebulaGraphConnectorException.class, () -> writer.write(row(null, "Alice", 31)));
        assertEquals(0, client.statements.size());
        writer.close();
    }

    @Test
    void insertModeRejectsChangelogRows() throws Exception {
        RecordingClient client = new RecordingClient();
        NebulaGraphSinkWriter writer =
                new NebulaGraphSinkWriter(config(Collections.emptyMap()), ROW_TYPE, client);
        SeaTunnelRow update = row("p1", "Alice", 32);
        update.setRowKind(RowKind.UPDATE_AFTER);

        IOException exception = assertThrows(IOException.class, () -> writer.write(update));
        assertTrue(exception.getMessage().contains("UPDATE_AFTER"));
        writer.close();
    }

    @Test
    void updateModeIgnoresBeforeImageAndWritesAfterImage() throws Exception {
        Map<String, Object> options = new HashMap<>();
        options.put("write_mode", "UPDATE");
        options.put("batch_size", 1);
        RecordingClient client = new RecordingClient();
        NebulaGraphSinkWriter writer = new NebulaGraphSinkWriter(config(options), ROW_TYPE, client);
        SeaTunnelRow before = row("p1", "Alice", 31);
        before.setRowKind(RowKind.UPDATE_BEFORE);
        SeaTunnelRow after = row("p1", "Alice", 32);
        after.setRowKind(RowKind.UPDATE_AFTER);

        writer.write(before);
        writer.write(after);

        assertEquals(1, client.statements.size());
        assertTrue(client.statements.get(0).startsWith("UPDATE VERTEX"));
        assertEquals(32L, client.parameters.get(0).get("value_0_1"));
        writer.close();
    }

    @Test
    void failedBatchIsNotRetriedDuringClose() throws Exception {
        RecordingClient client = new RecordingClient();
        client.failure = new IOException("connection reset");
        NebulaGraphSinkWriter writer =
                new NebulaGraphSinkWriter(
                        config(Collections.singletonMap("batch_size", 1)), ROW_TYPE, client);

        assertThrows(IOException.class, () -> writer.write(row("p1", "Alice", 31)));
        writer.close();

        assertEquals(1, client.executeCount);
        assertEquals(1, client.closeCount);
    }

    @Test
    void rejectsUnsupportedPropertyTypeBeforeClientUse() {
        SeaTunnelRowType decimalRowType =
                new SeaTunnelRowType(
                        new String[] {"id", "amount"},
                        new SeaTunnelDataType<?>[] {BasicType.STRING_TYPE, new DecimalType(10, 2)});
        RecordingClient client = new RecordingClient();

        assertThrows(
                NebulaGraphConnectorException.class,
                () ->
                        new NebulaGraphSinkWriter(
                                config(Collections.emptyMap()), decimalRowType, client));
        assertEquals(0, client.executeCount);
    }

    @Test
    void writesBothEndpointsAndRanksAndExcludesKeyFieldsFromDefaultProperties() throws Exception {
        RecordingClient client = new RecordingClient();
        NebulaGraphSinkWriter writer =
                new NebulaGraphSinkWriter(
                        edgeConfig(Collections.singletonMap("rank_field", "edge_rank")),
                        EDGE_ROW_TYPE,
                        client);
        writer.write(new SeaTunnelRow(new Object[] {"left", "right", -4L, 12}));
        writer.write(new SeaTunnelRow(new Object[] {"right", "left", 5L, 22}));
        writer.prepareCommit();
        writer.close();

        assertEquals(
                Collections.singletonList(
                        "INSERT EDGE `follows` (`strength`) VALUES "
                                + "\"left\"->\"right\"@-4:($value_0_0),"
                                + "\"right\"->\"left\"@5:($value_1_0)"),
                client.statements);
        assertEquals(12L, client.parameters.get(0).get("value_0_0"));
        assertEquals(22L, client.parameters.get(0).get("value_1_0"));
    }

    @Test
    void defaultsRankAndUsesConfiguredPropertiesOnClose() throws Exception {
        RecordingClient client = new RecordingClient();
        NebulaGraphSinkWriter writer =
                new NebulaGraphSinkWriter(
                        edgeConfig(
                                Collections.singletonMap(
                                        "write_fields", Collections.singletonList("strength"))),
                        EDGE_ROW_TYPE,
                        client);
        writer.write(new SeaTunnelRow(new Object[] {"left", "right", 4L, 12}));
        writer.close();

        assertEquals(
                Collections.singletonList(
                        "INSERT EDGE `follows` (`strength`) VALUES "
                                + "\"left\"->\"right\"@0:($value_0_0)"),
                client.statements);
        assertEquals(
                Collections.singletonList(Collections.singletonMap("value_0_0", 12L)),
                client.parameters);
    }

    @Test
    void rejectsNullEdgeKeyFieldsAndChangelogRows() throws Exception {
        RecordingClient client = new RecordingClient();
        NebulaGraphSinkWriter writer =
                new NebulaGraphSinkWriter(
                        edgeConfig(Collections.singletonMap("rank_field", "edge_rank")),
                        EDGE_ROW_TYPE,
                        client);

        for (int index = 0; index < 3; index++) {
            Object[] values = {"left", "right", 4L, 12};
            values[index] = null;
            assertThrows(
                    NebulaGraphConnectorException.class,
                    () -> writer.write(new SeaTunnelRow(values)));
        }
        SeaTunnelRow update = new SeaTunnelRow(new Object[] {"left", "right", 4L, 12});
        update.setRowKind(RowKind.UPDATE_AFTER);
        assertThrows(IOException.class, () -> writer.write(update));
        writer.close();
        assertEquals(0, client.executeCount);
    }

    @Test
    void rejectsNonIntegerRankBeforeClientUse() {
        RecordingClient client = new RecordingClient();
        NebulaGraphConnectorException exception =
                assertThrows(
                        NebulaGraphConnectorException.class,
                        () ->
                                new NebulaGraphSinkWriter(
                                        edgeConfig(
                                                Collections.singletonMap(
                                                        "rank_field", "destination_id")),
                                        EDGE_ROW_TYPE,
                                        client));
        assertTrue(exception.getMessage().contains("edge rank field"));
        assertEquals(0, client.executeCount);
    }

    @Test
    void rejectsRankOutsideTheNebulaGraphLiteralRangeBeforeClientUse() throws Exception {
        RecordingClient client = new RecordingClient();
        NebulaGraphSinkWriter writer =
                new NebulaGraphSinkWriter(
                        edgeConfig(Collections.singletonMap("rank_field", "edge_rank")),
                        EDGE_ROW_TYPE,
                        client);

        NebulaGraphConnectorException exception =
                assertThrows(
                        NebulaGraphConnectorException.class,
                        () ->
                                writer.write(
                                        new SeaTunnelRow(
                                                new Object[] {
                                                    "left", "right", Long.MIN_VALUE, 12
                                                })));
        assertTrue(exception.getMessage().contains("-9223372036854775808"));
        writer.close();
        assertEquals(0, client.executeCount);
    }

    @Test
    void failedEdgeBatchClosesClientWithoutReplaying() throws Exception {
        RecordingClient client = new RecordingClient();
        client.failure = new IOException("server rejected batch");
        Map<String, Object> overrides = new HashMap<>();
        overrides.put("batch_size", 1);
        overrides.put("rank_field", "edge_rank");
        NebulaGraphSinkWriter writer =
                new NebulaGraphSinkWriter(edgeConfig(overrides), EDGE_ROW_TYPE, client);

        IOException exception =
                assertThrows(
                        IOException.class,
                        () ->
                                writer.write(
                                        new SeaTunnelRow(new Object[] {"left", "right", 4L, 12})));
        assertTrue(exception.getMessage().contains("1 edges to NebulaGraph edge type 'follows'"));
        assertEquals(1, client.closeCount);
        writer.close();
        assertEquals(1, client.executeCount);
        assertEquals(1, client.closeCount);
    }

    @Test
    void retainsReleasedConcreteWriterDescriptor() throws Exception {
        assertEquals(
                AbstractSinkWriter.class,
                NebulaGraphSink.class
                        .getDeclaredMethod("createWriter", SinkWriter.Context.class)
                        .getReturnType());
        assertTrue(AbstractSinkWriter.class.isAssignableFrom(NebulaGraphSinkWriter.class));
    }

    @Test
    void abortDiscardsPendingRowsAndReleasesTheClientOnce() throws Exception {
        RecordingClient client = new RecordingClient();
        NebulaGraphSinkWriter writer =
                new NebulaGraphSinkWriter(config(Collections.emptyMap()), ROW_TYPE, client);
        NebulaGraphSink.RuntimeSink.Writer jobWriter =
                new NebulaGraphSink.RuntimeSink.Writer(writer);
        jobWriter.write(row("first", "Alice", 30));

        jobWriter.abortPrepare();
        assertEquals(1, client.closeCount);
        assertThrows(IOException.class, () -> jobWriter.write(row("second", "Bob", 31)));
        jobWriter.abortPrepare();
        jobWriter.close();

        assertEquals(0, client.executeCount);
        assertEquals(1, client.closeCount);
    }

    @Test
    void edgeWritesRequireBatchJobMode() {
        JobContext context = new JobContext().setJobMode(JobMode.STREAMING);
        NebulaGraphSink edgeSink = new NebulaGraphSink(edgeConfig(Collections.emptyMap()), null);
        NebulaGraphSink vertexSink = new NebulaGraphSink(config(Collections.emptyMap()), null);
        NebulaGraphConnectorException exception =
                assertThrows(
                        NebulaGraphConnectorException.class, () -> edgeSink.setJobContext(context));
        assertTrue(exception.getMessage().contains("require BATCH mode"));
        vertexSink.setJobContext(context);
        edgeSink.setJobContext(new JobContext().setJobMode(JobMode.BATCH));
    }

    @Test
    void invalidEndpointSyntaxStillClosesClient() throws Exception {
        RecordingClient client = new RecordingClient();
        NebulaGraphSinkWriter writer =
                new NebulaGraphSinkWriter(
                        edgeConfig(
                                Collections.singletonMap(
                                        "write_fields", Collections.singletonList("strength"))),
                        EDGE_ROW_TYPE,
                        client);
        writer.write(new SeaTunnelRow(new Object[] {"left", "bad\u0000", 4L, 12}));
        assertThrows(IOException.class, writer::close);
        assertEquals(0, client.executeCount);
        assertEquals(1, client.closeCount);
        writer.close();
    }

    private static NebulaGraphSinkConfig config(Map<String, Object> overrides) {
        Map<String, Object> values = connectionValues();
        values.put("tag", "person");
        values.put("vid_field", "id");
        values.putAll(overrides);
        return NebulaGraphSinkConfig.of(ReadonlyConfig.fromMap(values));
    }

    private static NebulaGraphSinkConfig edgeConfig(Map<String, Object> overrides) {
        Map<String, Object> values = connectionValues();
        values.put("edge_type", "follows");
        values.put("src_vid_field", "source_id");
        values.put("dst_vid_field", "destination_id");
        values.putAll(overrides);
        return NebulaGraphSinkConfig.of(ReadonlyConfig.fromMap(values));
    }

    private static Map<String, Object> connectionValues() {
        Map<String, Object> values = new HashMap<>();
        values.put("hosts", Arrays.asList("graphd:9669"));
        values.put("username", "root");
        values.put("password", "nebula");
        values.put("space", "test");
        return values;
    }

    private static SeaTunnelRow row(String id, String name, int age) {
        return new SeaTunnelRow(new Object[] {id, name, age});
    }

    private static final class RecordingClient implements NebulaGraphClient {
        private final List<String> statements = new ArrayList<>();
        private final List<Map<String, Object>> parameters = new ArrayList<>();
        private IOException failure;
        private int executeCount;
        private int closeCount;

        @Override
        public void execute(String statement, Map<String, Object> parameters) throws IOException {
            executeCount++;
            if (failure != null) {
                throw failure;
            }
            statements.add(statement);
            this.parameters.add(new HashMap<>(parameters));
        }

        @Override
        public void close() {
            closeCount++;
        }
    }
}
