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
package org.apache.seatunnel.connectors.seatunnel.everhour;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;

import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.event.EventListener;
import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceEvent;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.type.RowKind;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Checks serialized 32-of-33 publication against the packaged native record reader.
 *
 * <p>Engine savepoints separately cover committed organization/event discovery, parent, cursor and
 * terminal transitions.
 */
public final class EverhourRecoveryProbe {
    private static final ObjectMapper JSON = new ObjectMapper();

    private EverhourRecoveryProbe() {}

    /**
     * Exercises native content/array recovery against an independent HTTPS event service.
     *
     * <p>The probe loads the packaged reader and compares exact rows and immutable checkpoint
     * copies.
     */
    public static void main(String[] args) throws Exception {
        String mode = args[1],
                resource =
                        mode.equals("project-partial")
                                ? "projects"
                                : mode.equals("task-partial")
                                        ? "tasks"
                                        : mode.equals("time-partial") ? "time" : "clients";
        Map<String, Object> options = new HashMap<>();
        options.put("api_key", "synthetic-everhour-key+/=^#");
        options.put("resources", List.of(resource));
        options.put("start_date", "2024-02-28");
        options.put("end_date", "2024-03-01");
        options.put("tls_trust_certificate", Files.readString(Path.of(args[0])));
        options.put("max_retries", 0);
        EverhourConfig config = new EverhourConfig(ReadonlyConfig.fromMap(options));
        if (mode.equals("zero")) {
            zero(config, options);
            return;
        }
        Rows before = new Rows();
        EverhourSplit saved, assigned = config.newSplit();
        try (EverhourReader reader = opened(config, new Context())) {
            require(reader.snapshotState(0).isEmpty(), "unassigned reader has no progress");
            List<EverhourSplit> assignments = new ArrayList<>();
            assignments.add(assigned);
            reader.addSplits(assignments);
            assignments.clear();
            assigned.row = 31;
            assigned.pageCount = -1;
            assigned.projects.add("mutated");
            EverhourSplit early = reader.snapshotState(0).get(0);
            early.row = 31;
            early.pageCount = -1;
            early.projects.add("mutated");
            require(
                    reader.snapshotState(0).get(0).row == 0
                            && reader.snapshotState(0).get(0).pageCount == 0
                            && reader.snapshotState(0).get(0).projects.isEmpty(),
                    "assignment and snapshot copies isolate discovery and publication");
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (before.values.size() < 32 && System.nanoTime() - until < 0) {
                int prior = before.values.size();
                reader.pollNext(before);
                require(before.values.size() - prior <= 1, "each poll publishes at most one row");
                Thread.sleep(5);
            }
            require(before.values.size() == 32, "exactly one of 33 records remains unpublished");
            for (int i = 0; i < 32; i++) exact(before.values.get(i), i + 1, resource);
            saved = roundTrip(reader.snapshotState(1).get(0));
            require(
                    saved.row == 32
                            && saved.digest != null
                            && saved.pageCount == 0
                            && saved.projects.equals(
                                    resource.equals("tasks") ? List.of("p1") : List.of()),
                    "partial page preserves old committed discovery and first native page");
            reader.notifyCheckpointComplete(1);
        }
        String serialized = new String(serialize(saved), StandardCharsets.ISO_8859_1);
        require(
                !serialized.contains("synthetic-everhour-key")
                        && !serialized.contains("synthetic-response-record")
                        && !serialized.contains("BEGIN CERTIFICATE"),
                "serialized scope excludes key raw records and trust material");
        Rows after = new Rows();
        Context context = new Context();
        boolean rejected = false;
        try (EverhourReader reader = opened(config, context)) {
            reader.addSplits(List.of(saved));
            saved.projects.add("mutated");
            saved.row = 0;
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (!context.done && System.nanoTime() - until < 0) {
                reader.pollNext(after);
                Thread.sleep(5);
            }
            require(!mode.startsWith("changed-"), "changed raw array cannot be accepted");
            require(
                    context.done && after.values.size() == 1,
                    "restore emits one exact suffix row without discovery or invented probe replay");
            exact(after.values.get(0), 33, resource);
            EverhourSplit finished = reader.snapshotState(2).get(0);
            require(
                    finished.resourceIndex == config.scanResources.size()
                            && finished.parentIndex == 0
                            && finished.pageCount == 0
                            && finished.row == 0
                            && finished.digest == null
                            && finished.projects.size()
                                    == (resource.equals("projects")
                                            ? 33
                                            : resource.equals("tasks") ? 1 : 0),
                    "terminal state clears navigation and commits discovered project IDs");
            terminal(config, finished);
        } catch (EverhourException mismatch) {
            require(
                    mode.startsWith("changed-")
                            && mismatch.getMessage()
                                    .contains("checkpoint page changed before replay")
                            && after.values.isEmpty(),
                    "changed emitted unpublished ordered or appended array data rejected before suffix output");
            rejected = true;
        }
        require(rejected == mode.startsWith("changed-"), "exact recovery disposition");
    }

    private static void exact(SeaTunnelRow row, long id, String resource) throws Exception {
        boolean project = resource.equals("projects"), task = resource.equals("tasks");
        String identity = project ? "p" + id : task ? "t" + id : Long.toString(id);
        JsonNode payload = JSON.readTree(row.getField(3).toString());
        require(
                row.getArity() == 4
                        && resource.equals(row.getField(0))
                        && (project
                                ? identity.equals(row.getField(1))
                                : task ? "p1".equals(row.getField(1)) : row.getField(1) == null)
                        && identity.equals(row.getField(2))
                        && ((project || task)
                                ? identity.equals(payload.path("id").textValue())
                                : payload.path("id").isIntegralNumber()
                                        && payload.path("id").longValue() == id)
                        && (!resource.equals("time")
                                || "2024-02-29".equals(payload.path("date").textValue()))
                        && "synthetic-response-record".equals(payload.path("marker").textValue())
                        && row.getRowKind() == RowKind.INSERT
                        && TablePath.DEFAULT.getFullName().equals(row.getTableId()),
                "exact resource project identity full payload date RowKind and table");
    }

    private static void zero(EverhourConfig config, Map<String, Object> options) throws Exception {
        EverhourSplit complete = config.newSplit();
        complete.resourceIndex = config.scanResources.size();
        terminal(config, complete);
        Rows rows = new Rows();
        Context context = new Context();
        try (EverhourReader reader = opened(config, context)) {
            reader.handleNoMoreSplits();
            reader.pollNext(rows);
            require(
                    context.done && rows.values.isEmpty() && reader.snapshotState(0).isEmpty(),
                    "unassigned completed reader issues no GET");
        }
        try (EverhourReader reader = opened(config, new Context())) {
            reader.cancel();
            reader.open();
            reader.addSplits(List.of(config.newSplit()));
            reader.pollNext(rows);
            require(rows.values.isEmpty(), "pre-canceled reader remains quiescent");
        }
        Context idle =
                new Context() {
                    @Override
                    public int getIndexOfSubtask() {
                        return 1;
                    }
                };
        try (EverhourReader reader = opened(config, idle)) {
            reader.handleNoMoreSplits();
            reader.pollNext(rows);
            require(
                    idle.done && rows.values.isEmpty(),
                    "idle reader finishes without a transport worker");
        }
        for (String key : List.of("api_key", "resources", "page_size", "start_date", "end_date")) {
            Map<String, Object> changed = new HashMap<>(options);
            changed.put(
                    key,
                    key.equals("resources")
                            ? List.of("users")
                            : key.equals("page_size")
                                    ? 40
                                    : key.equals("start_date")
                                            ? "2024-02-27"
                                            : key.equals("end_date")
                                                    ? "2024-03-02"
                                                    : "different-account-key");
            EverhourConfig other = new EverhourConfig(ReadonlyConfig.fromMap(changed));
            boolean rejected = false;
            try (EverhourReader reader = opened(other, new Context())) {
                try {
                    reader.addSplits(List.of(config.newSplit()));
                } catch (IllegalArgumentException invalid) {
                    rejected = invalid.getMessage().contains("checkpoint");
                }
            }
            require(
                    rejected,
                    "changed key resource page limit or explicit window rejects before credentials travel");
        }
        for (int kind = 0; kind < 13; kind++) {
            EverhourSplit bad = config.newSplit();
            if (kind == 0) bad.resourceIndex = -1;
            if (kind == 1) bad.resourceIndex = config.scanResources.size() + 1;
            if (kind == 2) bad.row = 1;
            if (kind == 3) bad.digest = "d".repeat(43);
            if (kind == 4) {
                bad.resourceIndex = config.scanResources.size();
                bad.parentIndex = 1;
            }
            if (kind == 5) bad.row = config.maxRows;
            if (kind == 6) bad.pageCount = 1;
            if (kind == 7) bad.pageCount = -1;
            if (kind == 8) bad.projects.add("../unsafe");
            if (kind == 9) {
                bad.projects.add("p1");
                bad.projects.add("p1");
            }
            if (kind == 10) bad.parentIndex = 1;
            if (kind == 11) bad.projects.add(".");
            if (kind == 12) bad.projects.add("path\\escape");
            boolean rejected = false;
            try (EverhourReader reader = opened(config, new Context())) {
                try {
                    reader.addSplits(List.of(bad));
                } catch (IllegalArgumentException invalid) {
                    rejected = true;
                }
            }
            require(
                    rejected,
                    "malformed page publication project ownership or terminal checkpoint rejects before HTTP");
        }
    }

    private static void terminal(EverhourConfig config, EverhourSplit split) throws Exception {
        Rows rows = new Rows();
        Context context = new Context();
        try (EverhourReader reader = opened(config, context)) {
            reader.addSplits(List.of(roundTrip(split)));
            reader.pollNext(rows);
            require(
                    context.done && rows.values.isEmpty(),
                    "terminal restore makes zero HTTPS calls");
        }
    }

    private static EverhourReader opened(EverhourConfig config, Context context) {
        EverhourReader reader = new EverhourReader(config, context);
        reader.open();
        return reader;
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
        if (!condition) {
            throw new AssertionError(message);
        }
    }

    /**
     * Collects native rows under the same publication lock as an engine task.
     *
     * <p>The probe observes the packaged reader rather than duplicating its page algorithm.
     */
    private static final class Rows implements Collector<SeaTunnelRow> {
        private final Object lock = new Object();
        private final List<SeaTunnelRow> values = new ArrayList<>();

        @Override
        public void collect(SeaTunnelRow row) {
            values.add(row);
        }

        @Override
        public Object getCheckpointLock() {
            return lock;
        }
    }

    /**
     * Records bounded completion from the real packaged reader without mocking its state.
     *
     * <p>The probe supplies no metrics service or enumerator-side behavior.
     */
    private static class Context implements SourceReader.Context {
        private boolean done;

        @Override
        public int getIndexOfSubtask() {
            return 0;
        }

        @Override
        public Boundedness getBoundedness() {
            return Boundedness.BOUNDED;
        }

        @Override
        public void signalNoMoreElement() {
            done = true;
        }

        @Override
        public void sendSplitRequest() {}

        @Override
        public void sendSourceEventToEnumerator(SourceEvent event) {}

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
