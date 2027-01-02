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
package org.apache.seatunnel.connectors.seatunnel.ezofficeinventory;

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
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Verifies partial native directory/history replay and immutable frozen-window checkpoints.
 *
 * <p>The real packaged reader handles publication; independent TLS fixtures supply the wire data.
 */
public final class EZOfficeInventoryRecoveryProbe {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final Instant UPPER = Instant.parse("2024-03-01T00:00:00Z");

    private EZOfficeInventoryRecoveryProbe() {}

    /**
     * Exercises exact four-of-five prefix recovery and fail-closed changed-response handling.
     *
     * <p>Actual engine savepoints separately cover discovery, parent and native page boundaries.
     */
    public static void main(String[] args) throws Exception {
        String mode = args[1];
        boolean history = mode.equals("history");
        Map<String, Object> options = new HashMap<>();
        options.put("api_key", "synthetic-ezofficeinventory-key+/=^#");
        options.put("subdomain", "synthetic");
        options.put("start_date", "2024-02-29T00:00:00Z");
        options.put("end_date", UPPER.toString());
        options.put("resources", List.of(history ? "inventory_histories" : "members"));
        options.put("tls_trust_certificate", Files.readString(Path.of(args[0])));
        options.put("max_retries", 0);
        if (mode.equals("frozen-upper")) options.remove("end_date");
        EZOfficeInventoryConfig config =
                new EZOfficeInventoryConfig(ReadonlyConfig.fromMap(options));
        if (mode.equals("zero")) {
            zero(config, options);
            return;
        }
        Rows before = new Rows();
        EZOfficeInventorySplit saved, assigned = config.newSplit(UPPER);
        try (EZOfficeInventoryReader reader = opened(config, new Context())) {
            require(reader.snapshotState(0).isEmpty(), "unassigned progress is empty");
            List<EZOfficeInventorySplit> assignment = new ArrayList<>();
            assignment.add(assigned);
            reader.addSplits(assignment);
            assignment.clear();
            assigned.row = 3;
            assigned.parents.put("invalid", new ArrayList<>(List.of("mutated")));
            EZOfficeInventorySplit early = reader.snapshotState(0).get(0);
            early.row = 3;
            early.parents.put("invalid", new ArrayList<>(List.of("mutated")));
            require(
                    reader.snapshotState(0).get(0).row == 0
                            && reader.snapshotState(0).get(0).parents.isEmpty(),
                    "assignment and snapshot maps are isolated");
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (before.values.size() < 4 && System.nanoTime() - until < 0) {
                int prior = before.values.size();
                reader.pollNext(before);
                require(before.values.size() - prior <= 1, "each poll publishes at most one row");
                Thread.sleep(5);
            }
            require(before.values.size() == 4, "exactly four rows published from five-record page");
            for (int i = 0; i < 4; i++) exact(before.values.get(i), i + 1, history);
            saved = roundTrip(reader.snapshotState(1).get(0));
            require(
                    assigned.splitId().equals(saved.splitId()),
                    "the single split ID survives recovery");
            require(
                    saved.row == 4
                            && saved.digest != null
                            && saved.pageCount == 0
                            && saved.upper.equals(UPPER)
                            && saved.parents.equals(
                                    history ? Map.of("inventories", List.of("7")) : Map.of()),
                    "pending page and committed parent/window survive serialization");
            reader.notifyCheckpointComplete(1);
        }
        String serialized = new String(serialize(saved), StandardCharsets.ISO_8859_1);
        require(
                !serialized.contains("synthetic-ezofficeinventory-key")
                        && !serialized.contains("synthetic-response-record")
                        && !serialized.contains("BEGIN CERTIFICATE"),
                "checkpoint excludes key records and certificates");
        if (mode.equals("frozen-upper")) {
            EZOfficeInventorySplit fresh = config.newSplit(Instant.parse("2026-01-01T00:00:00Z"));
            require(
                    !fresh.upper.equals(saved.upper)
                            && fresh.upper.equals(Instant.parse("2026-01-01T00:00:00Z")),
                    "fresh scan advances while serialized upper remains frozen");
        }
        Rows after = new Rows();
        Context context = new Context();
        boolean rejected = false;
        try (EZOfficeInventoryReader reader = opened(config, context)) {
            reader.addSplits(List.of(saved));
            saved.row = 0;
            saved.parents.values().forEach(list -> list.add("999"));
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (!context.done && System.nanoTime() - until < 0) {
                reader.pollNext(after);
                Thread.sleep(5);
            }
            require(!mode.startsWith("changed-"), "changed complete response cannot be accepted");
            require(
                    context.done && after.values.size() == 1,
                    "only the exact unpublished suffix is emitted");
            exact(after.values.get(0), 5, history);
            EZOfficeInventorySplit terminal = reader.snapshotState(2).get(0);
            require(
                    terminal.resourceIndex == config.scanResources.size()
                            && terminal.row == 0
                            && terminal.digest == null
                            && terminal.parentIndex == 0
                            && terminal.pageCount == 0,
                    "terminal navigation resets");
            terminal(config, terminal);
        } catch (EZOfficeInventoryException changed) {
            require(
                    mode.startsWith("changed-")
                            && changed.getMessage()
                                    .contains("checkpoint page changed before replay")
                            && after.values.isEmpty(),
                    "changed prefix suffix order or length fails before suffix publication");
            rejected = true;
        }
        require(rejected == mode.startsWith("changed-"), "exact changed-response disposition");
    }

    private static void exact(SeaTunnelRow row, int id, boolean history) throws Exception {
        JsonNode raw = JSON.readTree(row.getField(3).toString());
        require(
                row.getArity() == 4
                        && (history ? "inventory_histories" : "members").equals(row.getField(0))
                        && (history ? "7".equals(row.getField(1)) : row.getField(1) == null)
                        && (history
                                ? row.getField(2) == null
                                : Integer.toString(id).equals(row.getField(2)))
                        && (history
                                ? raw.path("entry").intValue() == id
                                        && "2024-02-29 12:00:00"
                                                .equals(raw.path("updated_at").textValue())
                                : raw.path("id").intValue() == id)
                        && "synthetic-response-record".equals(raw.path("marker").textValue())
                        && row.getRowKind() == RowKind.INSERT
                        && TablePath.DEFAULT.getFullName().equals(row.getTableId()),
                "exact resource sequence identity full record RowKind and table");
    }

    private static void zero(EZOfficeInventoryConfig config, Map<String, Object> options)
            throws Exception {
        EZOfficeInventorySplit done = config.newSplit(UPPER);
        done.resourceIndex = config.scanResources.size();
        terminal(config, done);
        Rows rows = new Rows();
        Context empty = new Context();
        try (EZOfficeInventoryReader reader = opened(config, empty)) {
            reader.handleNoMoreSplits();
            reader.pollNext(rows);
            require(
                    empty.done && rows.values.isEmpty() && reader.snapshotState(0).isEmpty(),
                    "unassigned bounded reader stays quiescent");
        }
        try (EZOfficeInventoryReader reader = opened(config, new Context())) {
            reader.cancel();
            reader.open();
            reader.addSplits(List.of(config.newSplit(UPPER)));
            reader.pollNext(rows);
            require(rows.values.isEmpty(), "pre-canceled reader performs no GET");
        }
        Context idle =
                new Context() {
                    @Override
                    public int getIndexOfSubtask() {
                        return 1;
                    }
                };
        try (EZOfficeInventoryReader reader = opened(config, idle)) {
            reader.handleNoMoreSplits();
            reader.pollNext(rows);
            require(idle.done && rows.values.isEmpty(), "idle reader finishes without network");
        }
        for (String key :
                List.of(
                        "api_key",
                        "subdomain",
                        "resources",
                        "start_date",
                        "end_date",
                        "history_timezone")) {
            Map<String, Object> changed = new HashMap<>(options);
            changed.put(
                    key,
                    key.equals("resources")
                            ? List.of("assets")
                            : key.equals("subdomain")
                                    ? "another"
                                    : key.equals("start_date")
                                            ? "2024-02-28T00:00:00Z"
                                            : key.equals("end_date")
                                                    ? "2024-03-02T00:00:00Z"
                                                    : key.equals("history_timezone")
                                                            ? "America/New_York"
                                                            : "another-key");
            reject(
                    new EZOfficeInventoryConfig(ReadonlyConfig.fromMap(changed)),
                    config.newSplit(UPPER));
        }
        for (int kind = 0; kind < 12; kind++) {
            EZOfficeInventorySplit bad = config.newSplit(UPPER);
            if (kind == 0) bad.resourceIndex = -1;
            if (kind == 1) bad.resourceIndex = config.scanResources.size() + 1;
            if (kind == 2) bad.pageCount = -1;
            if (kind == 3) bad.pageCount = config.maxPages;
            if (kind == 4) bad.row = 1;
            if (kind == 5) bad.digest = "d".repeat(43);
            if (kind == 6) bad.parentIndex = 1;
            if (kind == 7) {
                bad.row = 25;
                bad.digest = "d".repeat(43);
            }
            if (kind == 8) bad.parents.put("inventories", new ArrayList<>(List.of("7")));
            if (kind == 9) {
                bad.resourceIndex = config.scanResources.size();
                bad.pageCount = 1;
            }
            if (kind == 10) bad = new EZOfficeInventorySplit(bad.scope, null);
            if (kind == 11) bad = new EZOfficeInventorySplit(bad.scope, bad.upper.plusSeconds(1));
            reject(config, bad);
        }
    }

    private static void reject(EZOfficeInventoryConfig config, EZOfficeInventorySplit bad)
            throws Exception {
        boolean rejected = false;
        try (EZOfficeInventoryReader reader = opened(config, new Context())) {
            try {
                reader.addSplits(List.of(bad));
            } catch (IllegalArgumentException invalid) {
                rejected = true;
            }
        }
        require(
                rejected,
                "changed scope or malformed checkpoint rejects before authenticated HTTP");
    }

    private static void terminal(EZOfficeInventoryConfig config, EZOfficeInventorySplit split)
            throws Exception {
        Rows rows = new Rows();
        Context context = new Context();
        try (EZOfficeInventoryReader reader = opened(config, context)) {
            reader.addSplits(List.of(roundTrip(split)));
            reader.pollNext(rows);
            require(
                    context.done && rows.values.isEmpty(),
                    "terminal restore makes zero GET requests");
        }
    }

    private static EZOfficeInventoryReader opened(EZOfficeInventoryConfig config, Context context) {
        EZOfficeInventoryReader reader = new EZOfficeInventoryReader(config, context);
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
