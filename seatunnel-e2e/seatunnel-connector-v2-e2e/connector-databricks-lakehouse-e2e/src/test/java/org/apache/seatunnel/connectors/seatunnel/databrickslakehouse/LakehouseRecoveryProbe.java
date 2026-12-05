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
package org.apache.seatunnel.connectors.seatunnel.databrickslakehouse;

import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.event.EventListener;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.connectors.seatunnel.databrickslakehouse.LakehouseWrite.Batch;
import org.apache.seatunnel.connectors.seatunnel.databrickslakehouse.LakehouseWrite.State;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Restores actual serialized commit manifests against durable native workspace fixtures.
 *
 * <p>Known SQL IDs, unknown submissions and altered receipts exercise packaged production code.
 */
public final class LakehouseRecoveryProbe {
    private LakehouseRecoveryProbe() {}

    /**
     * Runs a commit and its recovery with independently controlled native API outcomes.
     *
     * <p>The serialized data includes identities and hashes, never source rows or bearer keys.
     */
    public static void main(String[] args) throws Exception {
        String mode = args[1], name = args[3];
        Path directory = Path.of(args[2]);
        Map<String, Object> values = new HashMap<>();
        values.put("workspace", "https://fixture.cloud.databricks.com");
        values.put("token", "synthetic-lakehouse-token+/=");
        values.put("warehouse_id", "warehouse-fixture");
        values.put("table", "demo.sales.events");
        values.put("staging_directory", "/Volumes/demo/sales/incoming");
        values.put("load_id", "probe_" + mode);
        values.put("write_mode", "merge");
        values.put("primary_keys", List.of("tenant", "id"));
        values.put("max_retries", 0);
        values.put("poll_interval_ms", 50);
        values.put("request_timeout_ms", 5000);
        values.put("statement_timeout_ms", 30000);
        values.put("tls_trust_certificate", Files.readString(Path.of(args[0])));
        SeaTunnelRowType type =
                new SeaTunnelRowType(
                        new String[] {"tenant", "id", "body", "nullable"},
                        new SeaTunnelDataType<?>[] {
                            BasicType.STRING_TYPE,
                            BasicType.LONG_TYPE,
                            BasicType.STRING_TYPE,
                            BasicType.STRING_TYPE
                        });
        LakehouseConfig config = new LakehouseConfig(ReadonlyConfig.fromMap(values));
        LakehouseSchema schema = new LakehouseSchema(config, type);
        if (mode.equals("zero")) {
            zero(config, schema, values, type);
            return;
        }
        Batch saved;
        State progress;
        LakehouseWriter writer = new LakehouseWriter(config, schema, new Context(), List.of());
        try {
            writer.write(new SeaTunnelRow(new Object[] {"A", 1L, "synthetic-stage-value", null}));
            saved =
                    roundTrip(
                            writer.prepareCommit()
                                    .orElseThrow(() -> new AssertionError("staged batch missing")));
            progress = roundTrip(writer.snapshotState(1).get(0));
        } finally {
            writer.close();
        }
        require(
                progress.sequence == 1 && progress.beforeKey == null && saved.files.size() == 1,
                "durable writer sequence and staged manifest are retained");
        String encoded =
                new String(serialize(saved), StandardCharsets.ISO_8859_1)
                        + new String(serialize(progress), StandardCharsets.ISO_8859_1);
        require(
                !encoded.contains("synthetic-stage-value")
                        && !encoded.contains("synthetic-lakehouse-token"),
                "engine checkpoint metadata excludes credentials and source bodies");
        boolean firstFailed = false;
        LakehouseCommitter first = new LakehouseCommitter(config, schema);
        first.init();
        try {
            first.commit(List.of(saved));
        } catch (IOException failure) {
            require(
                    List.of("known", "expired", "unknown").contains(mode),
                    "unexpected first-phase failure");
            firstFailed = true;
        } finally {
            first.close();
        }
        require(
                firstFailed == List.of("known", "expired", "unknown").contains(mode),
                "first-phase outcome is exact");
        Files.writeString(directory.resolve("active"), name + "-second");
        boolean rejected = false;
        LakehouseCommitter restored = new LakehouseCommitter(config, schema);
        restored.init();
        try {
            require(
                    restored.restoreCommit(List.of(roundTrip(saved))).isEmpty(),
                    "recovered batch fully acknowledged");
        } catch (IOException failure) {
            if (mode.equals("unknown"))
                require(
                        failure.getMessage().contains("outcome is unknown"),
                        "unknown submit is never replayed");
            else if (mode.equals("expired"))
                require(failure.getMessage().contains("HTTP 404"), "expired status is not success");
            else if (mode.equals("corrupt"))
                require(
                        failure.getMessage().contains("journal differs"),
                        "altered done marker is rejected");
            else throw failure;
            rejected = true;
        } finally {
            restored.close();
        }
        require(
                rejected == List.of("unknown", "expired", "corrupt").contains(mode),
                "restore disposition matches durable evidence");
    }

    private static void zero(
            LakehouseConfig config,
            LakehouseSchema schema,
            Map<String, Object> values,
            SeaTunnelRowType type)
            throws Exception {
        State state;
        LakehouseWriter writer = new LakehouseWriter(config, schema, new Context(), List.of());
        try {
            require(writer.prepareCommit().isEmpty(), "empty checkpoint has no SQL work");
            state = roundTrip(writer.snapshotState(0).get(0));
        } finally {
            writer.close();
        }
        Map<String, Object> changed = new HashMap<>(values);
        changed.put("load_id", "different_load");
        LakehouseConfig other = new LakehouseConfig(ReadonlyConfig.fromMap(changed));
        try {
            LakehouseWriter invalid =
                    new LakehouseWriter(
                            other, new LakehouseSchema(other, type), new Context(), List.of(state));
            invalid.close();
        } catch (IOException failure) {
            require(
                    failure.getMessage().contains("scope"),
                    "changed load cannot reuse writer sequence");
            return;
        }
        throw new AssertionError("foreign writer scope accepted");
    }

    private static byte[] serialize(Object value) throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (ObjectOutputStream out = new ObjectOutputStream(bytes)) {
            out.writeObject(value);
        }
        return bytes.toByteArray();
    }

    @SuppressWarnings("unchecked")
    private static <T> T roundTrip(T value) throws Exception {
        try (ObjectInputStream in =
                new ObjectInputStream(new ByteArrayInputStream(serialize(value)))) {
            return (T) in.readObject();
        }
    }

    private static void require(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
    }

    /**
     * Supplies only stable worker identity to the real writer.
     *
     * <p>Production staging and checkpoint state remain fully observable by the native peer.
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
            return null;
        }
    }
}
