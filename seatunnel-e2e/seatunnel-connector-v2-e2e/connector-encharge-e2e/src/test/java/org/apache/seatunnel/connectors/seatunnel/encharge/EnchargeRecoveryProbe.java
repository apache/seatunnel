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
package org.apache.seatunnel.connectors.seatunnel.encharge;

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
 * <p>Engine savepoints separately cover committed segment discovery, parent, offset and terminal
 * transitions.
 */
public final class EnchargeRecoveryProbe {
    private static final ObjectMapper JSON = new ObjectMapper();

    private EnchargeRecoveryProbe() {}

    /**
     * Exercises native list-page recovery against an independent HTTPS export service.
     *
     * <p>The probe loads the packaged reader and compares exact rows and immutable checkpoint
     * copies.
     */
    public static void main(String[] args) throws Exception {
        String mode = args[1];
        Map<String, Object> options = new HashMap<>();
        options.put("api_key", "synthetic-encharge-key+/=^#");
        options.put(
                "resources",
                List.of(
                        mode.equals("segment-partial")
                                ? "segments"
                                : mode.equals("member-partial") ? "segment_people" : "people"));
        options.put("tls_trust_certificate", Files.readString(Path.of(args[0])));
        options.put("page_size", 33);
        options.put("max_retries", 0);
        EnchargeConfig config = new EnchargeConfig(ReadonlyConfig.fromMap(options));
        if (mode.equals("zero")) {
            zero(config, options);
            return;
        }
        Rows before = new Rows();
        EnchargeSplit saved, assigned = config.newSplit();
        try (EnchargeReader reader = opened(config, new Context())) {
            require(reader.snapshotState(0).isEmpty(), "unassigned source has no progress");
            List<EnchargeSplit> assignments = new ArrayList<>();
            assignments.add(assigned);
            reader.addSplits(assignments);
            assignments.clear();
            assigned.offset = -1;
            assigned.row = 31;
            assigned.segments.add("999");
            EnchargeSplit early = reader.snapshotState(0).get(0);
            early.offset = -1;
            early.row = 31;
            early.segments.add("999");
            require(
                    reader.snapshotState(0).get(0).offset == 0
                            && reader.snapshotState(0).get(0).row == 0
                            && reader.snapshotState(0).get(0).segments.isEmpty(),
                    "assignment and snapshot mutations cannot corrupt internal state");
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (before.values.size() < 32 && System.nanoTime() - until < 0) {
                reader.pollNext(before);
                Thread.sleep(5);
            }
            require(
                    before.values.size() == 32,
                    "only the thirty-third matching native row remains unpublished");
            for (int i = 0; i < 32; i++) exact(before.values.get(i), i + 1, mode);
            saved = roundTrip(reader.snapshotState(1).get(0));
            require(
                    saved.row == 32
                            && saved.digest != null
                            && saved.offset == 0
                            && saved.pageCount == 0
                            && saved.resourceIndex == (mode.equals("member-partial") ? 1 : 0)
                            && saved.segments.size() == (mode.equals("member-partial") ? 1 : 0),
                    "partial checkpoint saves original page cursor fingerprint and account scope");
            reader.notifyCheckpointComplete(1);
        }
        String serialized = new String(serialize(saved), StandardCharsets.ISO_8859_1);
        require(
                !serialized.contains("synthetic-encharge-key")
                        && !serialized.contains("synthetic-response-record")
                        && !serialized.contains("BEGIN CERTIFICATE")
                        && !serialized.contains("/v1/"),
                "checkpoint excludes the API key raw records and trust material");
        Rows after = new Rows();
        Context context = new Context();
        boolean rejected = false;
        try (EnchargeReader reader = opened(config, context)) {
            reader.addSplits(List.of(saved));
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (!context.done && System.nanoTime() - until < 0) {
                reader.pollNext(after);
                Thread.sleep(5);
            }
            require(!mode.startsWith("changed-"), "changed complete page cannot be accepted");
            require(
                    context.done && after.values.size() == 1,
                    "restore emits exactly one unpublished row and completes the native cursor");
            exact(after.values.get(0), 33, mode);
            EnchargeSplit finished = reader.snapshotState(2).get(0);
            require(
                    finished.resourceIndex == config.scanResources.size()
                            && finished.offset == 0
                            && finished.row == 0
                            && finished.digest == null
                            && finished.pageCount == 0
                            && finished.segments.size()
                                    == (mode.equals("segment-partial")
                                            ? 33
                                            : mode.equals("member-partial") ? 1 : 0),
                    "terminal state drops page-local progress and keeps the exact account scope");
            terminal(config, finished);
        } catch (EnchargeException mismatch) {
            require(mode.startsWith("changed-"), "unexpected recovery failure");
            require(
                    mismatch.getMessage().contains("checkpoint page changed before replay")
                            && after.values.isEmpty(),
                    "changed emitted unpublished or continuation envelope rejected before suffix");
            rejected = true;
        }
        require(rejected == (mode.startsWith("changed-")), "exact recovery disposition");
    }

    private static void exact(SeaTunnelRow row, long id, String mode) throws Exception {
        boolean segment = mode.equals("segment-partial"), member = mode.equals("member-partial");
        String resource = segment ? "segments" : member ? "segment_people" : "people",
                identity = segment ? Long.toString(id) : "person-" + id;
        JsonNode payload = JSON.readTree(row.getField(3).toString());
        require(
                row.getArity() == 4
                        && resource.equals(row.getField(0))
                        && identity.equals(row.getField(1))
                        && (segment
                                ? identity.equals(row.getField(2))
                                : member ? "1".equals(row.getField(2)) : row.getField(2) == null)
                        && (segment
                                ? payload.path("id").isNumber()
                                        && payload.path("id")
                                                        .decimalValue()
                                                        .compareTo(java.math.BigDecimal.valueOf(id))
                                                == 0
                                : identity.equals(payload.path("id").textValue()))
                        && "synthetic-response-record".equals(payload.path("marker").textValue())
                        && row.getRowKind() == RowKind.INSERT
                        && TablePath.DEFAULT.getFullName().equals(row.getTableId()),
                "exact resource native identity segment context full payload RowKind and table");
    }

    private static void zero(EnchargeConfig config, Map<String, Object> options) throws Exception {
        EnchargeSplit complete = config.newSplit();
        complete.resourceIndex = config.scanResources.size();
        terminal(config, complete);
        Rows rows = new Rows();
        Context context = new Context();
        try (EnchargeReader reader = opened(config, context)) {
            reader.handleNoMoreSplits();
            reader.pollNext(rows);
            require(
                    context.done && rows.values.isEmpty() && reader.snapshotState(0).isEmpty(),
                    "unassigned completed reader issues no GET");
        }
        try (EnchargeReader reader = opened(config, new Context())) {
            reader.cancel();
            reader.open();
            reader.addSplits(List.of(config.newSplit()));
            reader.pollNext(rows);
            require(rows.values.isEmpty(), "pre-canceled reader remains quiescent");
        }
        for (String key : List.of("api_key", "resources", "page_size", "account_view")) {
            Map<String, Object> changed = new HashMap<>(options);
            changed.put(
                    key,
                    key.equals("resources")
                            ? List.of("schemas")
                            : key.equals("page_size")
                                    ? 40
                                    : key.equals("account_view") ? "legacy" : "other-account-key");
            EnchargeConfig other = new EnchargeConfig(ReadonlyConfig.fromMap(changed));
            boolean rejected = false;
            try (EnchargeReader reader = opened(other, new Context())) {
                try {
                    reader.addSplits(List.of(config.newSplit()));
                } catch (IllegalArgumentException bad) {
                    rejected = bad.getMessage().contains("checkpoint");
                }
            }
            require(
                    rejected,
                    "changed account resources view or page size fails before API-key delivery");
        }
        for (int kind = 0; kind < 13; kind++) {
            EnchargeSplit bad = config.newSplit();
            if (kind == 0) bad.offset = -1;
            if (kind == 1) bad.row = 1;
            if (kind == 2) bad.digest = "d".repeat(43);
            if (kind == 3) bad.pageCount = -1;
            if (kind == 4) {
                bad.resourceIndex = config.scanResources.size();
                bad.offset = 1;
            }
            if (kind == 5) bad.resourceIndex = config.scanResources.size() + 1;
            if (kind == 6) bad.offset = 1;
            if (kind == 7) {
                bad.row = config.pageSize;
                bad.digest = "d".repeat(43);
            }
            if (kind == 8) bad.parentIndex = 1;
            if (kind == 9) bad.segments.add("1e999999999");
            if (kind == 10) {
                bad.segments.add("1");
                bad.segments.add("1");
            }
            if (kind == 11) bad.segments.add("-0");
            if (kind == 12) bad.segments.add("1.00");
            boolean rejected = false;
            try (EnchargeReader reader = opened(config, new Context())) {
                try {
                    reader.addSplits(List.of(bad));
                } catch (IllegalArgumentException invalid) {
                    rejected = true;
                }
            }
            require(
                    rejected,
                    "malformed offset parent publication segment or terminal checkpoint fails before HTTP");
        }
    }

    private static void terminal(EnchargeConfig config, EnchargeSplit split) throws Exception {
        Rows rows = new Rows();
        Context context = new Context();
        try (EnchargeReader reader = opened(config, context)) {
            reader.addSplits(List.of(roundTrip(split)));
            reader.pollNext(rows);
            require(
                    context.done && rows.values.isEmpty(),
                    "terminal restore makes zero HTTPS calls");
        }
    }

    private static EnchargeReader opened(EnchargeConfig config, Context context) {
        EnchargeReader reader = new EnchargeReader(config, context);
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
    private static final class Context implements SourceReader.Context {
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
