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
package org.apache.seatunnel.connectors.seatunnel.deepset;

import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.event.EventListener;
import org.apache.seatunnel.api.serialization.Serializer;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

/**
 * Verifies the packaged Deepset writer's recovery and active-call shutdown.
 *
 * <p>The independent Java HTTPS peer observes actual requests from the staged plugin.
 */
public final class DeepsetRecoveryProbe {
    private DeepsetRecoveryProbe() {}

    /**
     * Runs a recovery or close case using the already staged synthetic provider.
     *
     * <p>Only the synthetic fixture receives any authentication.
     */
    public static void main(String[] args) throws Exception {
        Map<String, Object> config = new HashMap<>();
        config.put("endpoint", "https://deepset-fixture.invalid");
        config.put("token", "synthetic-deepset-token+/=");
        config.put("workspace", "test-workspace");
        config.put("file_namespace", "team-documents");
        config.put("trust_certificate", args[0]);

        TableSchema schema =
                TableSchema.builder()
                        .column(column("document_key", BasicType.STRING_TYPE))
                        .column(column("content", BasicType.STRING_TYPE))
                        .column(column("revision", BasicType.LONG_TYPE))
                        .column(column("source_url", BasicType.STRING_TYPE))
                        .column(column("approved", BasicType.BOOLEAN_TYPE))
                        .column(column("tag", BasicType.STRING_TYPE))
                        .build();
        CatalogTable table =
                CatalogTable.of(
                        TableIdentifier.of("Deepset", "test", "documents"),
                        schema,
                        Map.of(),
                        List.of(),
                        "synthetic writer input");
        DeepsetSink sink =
                new DeepsetSink(new DeepsetConfig(ReadonlyConfig.fromMap(config)), table);
        SeaTunnelRow document =
                new SeaTunnelRow(
                        new Object[] {
                            "probe-document",
                            "packaged body",
                            Long.MAX_VALUE,
                            "https://deepset-trap.invalid/private",
                            true,
                            null
                        });
        SinkWriter<SeaTunnelRow, Void, DeepsetState> writer = sink.createWriter(new Context());
        try {
            if ("cancel".equals(args[1])) {
                closeUpload(writer, document, Path.of(args[0]).getParent());
            } else {
                writer.write(document);
                require(
                        writer.prepareCommit().isEmpty(),
                        "checkpoint does not issue a commit call");
                Serializer<DeepsetState> serde = sink.getWriterStateSerializer().orElseThrow();
                byte[] encoded = serde.serialize(writer.snapshotState(1L).get(0));
                String text = new String(encoded, StandardCharsets.ISO_8859_1);
                require(
                        !text.contains("packaged body")
                                && !text.contains("synthetic-deepset-token"),
                        "serialized progress omits credentials and file bodies");
                DeepsetState state = serde.deserialize(encoded);
                require(
                        "b9efb984-2fd0-4c46-b4dc-d3f6738a1629".equals(state.workspaceId),
                        "checkpoint pins the provider workspace UUID");
                SinkWriter<SeaTunnelRow, Void, DeepsetState> restored =
                        sink.restoreWriter(new Context(), List.of(state));
                try {
                    require(
                            state.workspaceId.equals(restored.snapshotState(2L).get(0).workspaceId),
                            "snapshots before the next lookup keep the saved UUID");
                } finally {
                    restored.close();
                }
                config.put("file_namespace", "foreign-collection");
                DeepsetSink wrong =
                        new DeepsetSink(new DeepsetConfig(ReadonlyConfig.fromMap(config)), table);
                try {
                    wrong.restoreWriter(new Context(), List.of(state)).close();
                    throw new AssertionError("changed scope accepted");
                } catch (IllegalArgumentException unavailable) {
                    require(
                            unavailable.getMessage().contains("checkpoint"),
                            "scope mismatch is explicit");
                }
            }
        } finally {
            writer.close();
        }
    }

    private static void closeUpload(
            SinkWriter<SeaTunnelRow, Void, DeepsetState> writer,
            SeaTunnelRow document,
            Path fixture)
            throws Exception {
        ExecutorService task = Executors.newSingleThreadExecutor();
        try {
            Future<String> prepared =
                    task.submit(
                            () -> {
                                try {
                                    writer.write(document);
                                    return "acknowledged";
                                } catch (DeepsetWriteException failure) {
                                    return failure.getMessage();
                                }
                            });
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            Path started = fixture.resolve("packaged-cancel.started");
            while (!Files.exists(started) && System.nanoTime() - deadline < 0) {
                Thread.sleep(10L);
            }
            require(Files.exists(started), "the native upload reached the peer");
            require(!prepared.isDone(), "the accepted upload receipt is still pending");
            writer.close();
            require(
                    prepared.get(8, TimeUnit.SECONDS).contains("upload outcome is uncertain"),
                    "early cancellation cannot claim an upload acknowledgement");
        } finally {
            task.shutdownNow();
        }
    }

    private static PhysicalColumn column(String field, SeaTunnelDataType<?> type) {
        return PhysicalColumn.of(field, type, (Long) null, true, null, "synthetic fixture");
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError(message);
        }
    }

    /**
     * Supplies the minimal single-writer test context.
     *
     * <p>The fixture uses the actual connector's serializer and writer lifecycle.
     */
    private static final class Context implements SinkWriter.Context {
        private static final long serialVersionUID = 1L;

        @Override
        public int getIndexOfSubtask() {
            return 0;
        }

        @Override
        public MetricsContext getMetricsContext() {
            return null;
        }

        @Override
        public EventListener getEventListener() {
            return event -> {};
        }
    }
}
