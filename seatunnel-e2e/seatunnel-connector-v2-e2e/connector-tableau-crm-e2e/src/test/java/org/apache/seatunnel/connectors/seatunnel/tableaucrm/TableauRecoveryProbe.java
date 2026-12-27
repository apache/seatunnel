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
package org.apache.seatunnel.connectors.seatunnel.tableaucrm;

import org.apache.seatunnel.api.common.JobContext;
import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.event.EventListener;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.CatalogTableUtil;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.common.constants.JobMode;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Exercises actual staged receipt serialization and provider-owned replay in packaged sink code.
 *
 * <p>The native fixture observes all requests, so teardown and unknown recovery cannot publish
 * data.
 */
public final class TableauRecoveryProbe {
    private static final long JOB = 9911223344556L;
    private static final String META =
            "{\"objects\":[{\"connector\":\"Fixture\",\"fullyQualifiedName\":\"Fixture.Record\",\"label\":\"Fixture\",\"name\":\"Record\",\"fields\":[{\"name\":\"id\",\"fullyQualifiedName\":\"Fixture.Record.id\",\"label\":\"id\",\"type\":\"Text\",\"precision\":32000},{\"name\":\"body\",\"fullyQualifiedName\":\"Fixture.Record.body\",\"label\":\"body\",\"type\":\"Text\",\"precision\":32000},{\"name\":\"nullable\",\"fullyQualifiedName\":\"Fixture.Record.nullable\",\"label\":\"nullable\",\"type\":\"Text\",\"precision\":32000}]}]}";

    private TableauRecoveryProbe() {}

    /**
     * Stages a real upload, restores checkpoint state, or rejects unowned replay.
     *
     * <p>Successful initial file upload is distinct from the later checkpoint commit permission.
     */
    public static void main(String[] args) throws Exception {
        String mode = args[1];
        Map<String, Object> values = options(args[0]);
        SeaTunnelRowType schema = schema("id", "body", "nullable");
        if (mode.equals("bounds")) {
            bounds(values);
            return;
        }
        TableauSink sink = sink(values, schema, JOB);
        SinkWriter<SeaTunnelRow, TableauUpload, TableauState> writer =
                sink.createWriter(new Context());
        if (mode.equals("zero")) {
            try {
                require(writer.prepareCommit(1).isEmpty(), "empty checkpoint has no provider work");
                require(
                        writer.snapshotState(1).get(0).accepted == 0,
                        "empty progress remains zero");
            } finally {
                writer.close();
            }
            return;
        }
        TableauState saved;
        TableauUpload receipt;
        try {
            writer.write(row("synthetic-stage-value"));
            receipt =
                    writer.prepareCommit(7).orElseThrow(() -> new AssertionError("upload missing"));
            require(
                    !receipt.completed && !receipt.parts.isEmpty(),
                    "fully acknowledged parts do not confer commit yet");
            if (mode.equals("completed") || mode.equals("replay") || mode.equals("changed")) {
                require(
                        sink.createCommitter().orElseThrow().commit(List.of(receipt)).isEmpty(),
                        "engine commit confirms processing");
            }
            saved = roundTrip(writer.snapshotState(7).get(0));
        } finally {
            writer.close();
        }
        String encoded = new String(serialize(saved), StandardCharsets.ISO_8859_1);
        require(
                !encoded.contains("synthetic-stage-value")
                        && !encoded.contains("synthetic-tableau-token"),
                "checkpoint contains no source CSV or bearer credential");
        require(
                saved.accepted == 1 && saved.pending != null && !saved.pending.completed,
                "serialized receipt has durable identities and transient completion");
        if (mode.equals("prepared") || mode.equals("completed")) {
            SinkWriter<SeaTunnelRow, TableauUpload, TableauState> restored =
                    sink(values, schema, JOB).restoreWriter(new Context(), List.of(saved));
            try {
                require(
                        restored.prepareCommit(8).isEmpty(),
                        "restore has no uncommitted extra source rows");
            } finally {
                restored.close();
            }
            SinkWriter<SeaTunnelRow, TableauUpload, TableauState> again =
                    sink(values, schema, JOB)
                            .restoreWriter(new Context(), List.of(roundTrip(saved)));
            again.close();
            return;
        }
        if (mode.equals("foreign")) {
            boolean denied = false;
            try {
                sink(values, schema, JOB + 1).restoreWriter(new Context(), List.of(saved)).close();
            } catch (IOException | IllegalArgumentException invalid) {
                denied = true;
            }
            require(denied, "different job cannot adopt an old receipt");
            return;
        }
        boolean rejected = false;
        SinkWriter<SeaTunnelRow, TableauUpload, TableauState> replay =
                sink(values, schema, JOB).createWriter(new Context());
        try {
            replay.write(row(mode.equals("changed") ? "changed-input" : "synthetic-stage-value"));
            TableauUpload rerun = replay.prepareCommit(9).orElseThrow();
            require(
                    mode.equals("replay") && rerun.providerAlreadySubmitted,
                    "only a proven prior submitted owner can replay");
            sink.createCommitter().orElseThrow().commit(List.of(rerun));
        } catch (IOException invalid) {
            require(
                    mode.equals("orphan") || mode.equals("changed"),
                    "unexpected native replay failure");
            rejected = true;
        } finally {
            replay.close();
        }
        require(
                rejected == (mode.equals("orphan") || mode.equals("changed")),
                "unknown or changed data never recreates an upload");
    }

    private static void bounds(Map<String, Object> original) throws Exception {
        Map<String, Object> values = new HashMap<>(original);
        values.remove("metadata_json");
        values.put("operation", "OVERWRITE");
        values.put("expected_rows", 1L);
        TableauSink single = sink(values, schema("id"), JOB);
        SinkWriter<SeaTunnelRow, TableauUpload, TableauState> writer =
                single.createWriter(new Context());
        try {
            writer.write(new SeaTunnelRow(new Object[] {"a".repeat(32000)}));
        } finally {
            writer.close();
        }
        rejectsWrite(single, new SeaTunnelRow(new Object[] {"a".repeat(32001)}), "precision");
        String[] names = new String[13];
        Object[] data = new Object[13];
        for (int i = 0; i < 13; i++) {
            names[i] = "c" + i;
            data[i] = "a".repeat(32000);
        }
        rejectsWrite(sink(values, schema(names), JOB), new SeaTunnelRow(data), "record exceeds");
    }

    private static void rejectsWrite(TableauSink sink, SeaTunnelRow row, String reason)
            throws Exception {
        SinkWriter<SeaTunnelRow, TableauUpload, TableauState> writer =
                sink.createWriter(new Context());
        boolean rejected = false;
        try {
            writer.write(row);
        } catch (IOException failure) {
            require(failure.getMessage().contains(reason), "native size boundary context");
            rejected = true;
        } finally {
            writer.close();
        }
        require(rejected, "native boundary violation must fail before staging");
    }

    private static Map<String, Object> options(String trust) {
        Map<String, Object> values = new HashMap<>();
        values.put("instance_url", "https://fixture.my.salesforce.com");
        values.put("token", "synthetic-tableau-token+/=");
        values.put("dataset_alias", "fixtureDataset");
        values.put("dataset_container", "fixtureApp");
        values.put("metadata_json", META);
        values.put("trust_certificate", trust);
        values.put("part_bytes", 1024);
        values.put("read_attempts", 1);
        return values;
    }

    private static TableauSink sink(Map<String, Object> values, SeaTunnelRowType schema, long job) {
        CatalogTable table =
                CatalogTableUtil.getCatalogTable(
                        "TableauCRM", "fixtureApp", null, "fixtureDataset", schema);
        TableauSink sink =
                new TableauSink(new TableauConfig(ReadonlyConfig.fromMap(values)), table);
        require(
                sink.getWriteCatalogTable().orElseThrow() == table,
                "sink preserves the input catalog table");
        sink.setJobContext(
                new JobContext(job).setJobMode(JobMode.BATCH).setEnableCheckpoint(false));
        return sink;
    }

    private static SeaTunnelRowType schema(String... names) {
        SeaTunnelDataType<?>[] types = new SeaTunnelDataType<?>[names.length];
        Arrays.fill(types, BasicType.STRING_TYPE);
        return new SeaTunnelRowType(names, types);
    }

    private static SeaTunnelRow row(String body) {
        return new SeaTunnelRow(new Object[] {"a", body, null});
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
     * Provides the actual writer with its single ordered subtask identity.
     *
     * <p>All provider access and checkpoint receipt handling remain in packaged production code.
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
