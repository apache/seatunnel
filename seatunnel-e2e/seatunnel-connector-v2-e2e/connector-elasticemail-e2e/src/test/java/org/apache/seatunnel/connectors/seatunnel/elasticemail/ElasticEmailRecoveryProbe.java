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
package org.apache.seatunnel.connectors.seatunnel.elasticemail;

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
 * Checks serialized 32-of-33 publication against the packaged native event reader.
 *
 * <p>Engine savepoints separately cover committed resource, offset and terminal transitions.
 */
public final class ElasticEmailRecoveryProbe {
    private ElasticEmailRecoveryProbe() {}

    /**
     * Exercises native list-page recovery against an independent HTTPS export service.
     *
     * <p>The probe loads the packaged reader and compares exact rows and immutable checkpoint
     * copies.
     */
    public static void main(String[] args) throws Exception {
        String mode = args[1];
        Map<String, Object> options = new HashMap<>();
        options.put("api_key", "synthetic-elasticemail-key+/=^#");
        options.put("resources", List.of("events"));
        options.put("tls_trust_certificate", Files.readString(Path.of(args[0])));
        options.put("start_date", "2024-02-29T00:00:00Z");
        if (!mode.equals("frozen")) options.put("end_date", "2024-03-01T00:00:00Z");
        options.put("page_size", 34);
        options.put("max_retries", 0);
        ElasticEmailConfig config = new ElasticEmailConfig(ReadonlyConfig.fromMap(options));
        if (mode.equals("zero")) {
            zero(config, options);
            return;
        }
        Rows before = new Rows();
        ElasticEmailSplit saved,
                assigned =
                        config.newSplit(
                                mode.equals("frozen")
                                        ? Instant.parse("2024-03-01T00:00:00Z")
                                        : Instant.now());
        Instant fixed = assigned.end;
        try (ElasticEmailReader reader = opened(config, new Context())) {
            require(reader.snapshotState(0).isEmpty(), "unassigned source has no progress");
            List<ElasticEmailSplit> assignments = new ArrayList<>();
            assignments.add(assigned);
            reader.addSplits(assignments);
            assignments.clear();
            assigned.offset = -1;
            assigned.row = 31;
            ElasticEmailSplit early = reader.snapshotState(0).get(0);
            early.offset = -1;
            early.row = 31;
            require(
                    reader.snapshotState(0).get(0).offset == 0
                            && reader.snapshotState(0).get(0).row == 0,
                    "assignment and snapshot mutations cannot corrupt internal state");
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (before.values.size() < 32 && System.nanoTime() - until < 0) {
                reader.pollNext(before);
                Thread.sleep(5);
            }
            require(
                    before.values.size() == 32,
                    "only the thirty-third matching native row remains unpublished");
            for (int i = 0; i < 32; i++) exact(before.values.get(i), i + 1);
            saved = roundTrip(reader.snapshotState(1).get(0));
            require(
                    saved.row == 32
                            && saved.digest != null
                            && saved.offset == 0
                            && saved.pageCount == 0
                            && saved.resourceIndex == 0
                            && saved.end.equals(fixed),
                    "partial checkpoint saves original page cursor fingerprint and frozen window");
            reader.notifyCheckpointComplete(1);
        }
        String serialized = new String(serialize(saved), StandardCharsets.ISO_8859_1);
        require(
                !serialized.contains("synthetic-elasticemail-key")
                        && !serialized.contains("synthetic-response-record")
                        && !serialized.contains("BEGIN CERTIFICATE"),
                "checkpoint excludes the API key raw records and trust material");
        if (mode.equals("frozen")) {
            Thread.sleep(5);
            ElasticEmailConfig reopened = new ElasticEmailConfig(ReadonlyConfig.fromMap(options));
            require(
                    reopened.newSplit(Instant.now()).end.isAfter(saved.end),
                    "new jobs sample a later upper while restore retains the saved upper");
            config = reopened;
        }
        Rows after = new Rows();
        Context context = new Context();
        boolean rejected = false;
        try (ElasticEmailReader reader = opened(config, context)) {
            reader.addSplits(List.of(saved));
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (!context.done && System.nanoTime() - until < 0) {
                reader.pollNext(after);
                Thread.sleep(5);
            }
            require(
                    !mode.startsWith("changed-") && !mode.equals("filtered-change"),
                    "changed complete page cannot be accepted");
            require(
                    context.done && after.values.size() == 1,
                    "restore emits exactly one unpublished row and completes the native cursor");
            exact(after.values.get(0), 33);
            ElasticEmailSplit finished = reader.snapshotState(2).get(0);
            require(
                    finished.resourceIndex == config.resources.size()
                            && finished.end.equals(saved.end)
                            && finished.offset == 0
                            && finished.row == 0
                            && finished.digest == null
                            && finished.pageCount == 0,
                    "terminal state drops page-local progress and keeps the exact window");
            terminal(config, finished);
        } catch (ElasticEmailException mismatch) {
            require(
                    mode.startsWith("changed-") || mode.equals("filtered-change"),
                    "unexpected recovery failure");
            require(
                    mismatch.getMessage().contains("checkpoint page changed before replay")
                            && after.values.isEmpty(),
                    "changed emitted unpublished or filtered raw page rejected before suffix");
            rejected = true;
        }
        require(
                rejected == (mode.startsWith("changed-") || mode.equals("filtered-change")),
                "exact recovery disposition");
    }

    private static void exact(SeaTunnelRow row, long id) {
        String expected = "event-" + id;
        require(
                row.getArity() == 4
                        && "events".equals(row.getField(0))
                        && row.getField(1) == null
                        && "2024-02-29T00:00:00Z".equals(row.getField(2))
                        && row.getField(3)
                                .toString()
                                .contains("\"TransactionID\":\"" + expected + "\"")
                        && row.getField(3).toString().contains("synthetic-response-record")
                        && row.getRowKind() == RowKind.INSERT
                        && TablePath.DEFAULT.getFullName().equals(row.getTableId()),
                "exact native event has no invented unique id and retains its UTC timestamp payload kind and table");
    }

    private static void zero(ElasticEmailConfig config, Map<String, Object> options)
            throws Exception {
        ElasticEmailSplit complete = config.newSplit(Instant.now());
        complete.resourceIndex = config.resources.size();
        terminal(config, complete);
        Context context = new Context();
        Rows rows = new Rows();
        try (ElasticEmailReader reader = opened(config, context)) {
            reader.handleNoMoreSplits();
            reader.pollNext(rows);
            require(
                    context.done && rows.values.isEmpty() && reader.snapshotState(0).isEmpty(),
                    "unassigned completed reader opens no request");
        }
        try (ElasticEmailReader reader = opened(config, new Context())) {
            reader.cancel();
            reader.open();
            reader.addSplits(List.of(config.newSplit(Instant.now())));
            reader.pollNext(rows);
            require(rows.values.isEmpty(), "canceled before assignment remains quiescent");
        }
        for (String key :
                List.of(
                        "api_key",
                        "resources",
                        "page_size",
                        "start_date",
                        "end_date",
                        "statistics_from",
                        "scope_type")) {
            Map<String, Object> changed = new HashMap<>(options);
            switch (key) {
                case "api_key":
                    changed.put(key, "other-synthetic-key");
                    break;
                case "resources":
                    changed.put(key, List.of("contacts"));
                    break;
                case "page_size":
                    changed.put(key, 35);
                    break;
                case "start_date":
                    changed.put(key, "2024-02-28T00:00:00Z");
                    break;
                case "end_date":
                    changed.put(key, "2024-03-02T00:00:00Z");
                    break;
                case "statistics_from":
                    changed.put(key, "2024-02-28T00:00:00Z");
                    break;
                case "scope_type":
                    changed.put(key, "Global");
                    break;
                default:
                    throw new AssertionError("unexpected test key");
            }
            ElasticEmailConfig other = new ElasticEmailConfig(ReadonlyConfig.fromMap(changed));
            boolean rejected = false;
            try (ElasticEmailReader reader = opened(other, new Context())) {
                try {
                    reader.addSplits(List.of(config.newSplit(Instant.now())));
                } catch (IllegalArgumentException mismatch) {
                    require(mismatch.getMessage().contains("checkpoint"), "scope diagnostic");
                    rejected = true;
                }
            }
            require(
                    rejected,
                    "changed account resources dates template visibility or page scope fails before HTTP");
        }
        for (int kind = 0; kind < 8; kind++) {
            ElasticEmailSplit invalid = config.newSplit(Instant.now());
            if (kind == 0) invalid.offset = -1;
            if (kind == 1) invalid.row = 1;
            if (kind == 2) invalid.digest = "d".repeat(43);
            if (kind == 3) invalid.pageCount = -1;
            if (kind == 4) {
                invalid.resourceIndex = config.resources.size();
                invalid.offset = 1;
            }
            if (kind == 5) invalid.resourceIndex = config.resources.size() + 1;
            if (kind == 6) invalid.offset = 1;
            if (kind == 7) {
                invalid.row = config.pageSize;
                invalid.digest = "d".repeat(43);
            }
            boolean rejected = false;
            try (ElasticEmailReader reader = opened(config, new Context())) {
                try {
                    reader.addSplits(List.of(invalid));
                } catch (IllegalArgumentException bad) {
                    rejected = true;
                }
            }
            require(
                    rejected,
                    "malformed resource offset publication and terminal coordinates fail before HTTP");
        }
        Map<String, Object> empty = new HashMap<>(options);
        empty.put("start_date", "2100-01-01T00:00:00Z");
        empty.remove("end_date");
        ElasticEmailConfig future = new ElasticEmailConfig(ReadonlyConfig.fromMap(empty));
        terminal(future, future.newSplit(Instant.parse("2026-11-28T00:00:00Z")));
        empty.put("resources", List.of("statistics"));
        boolean badReport = false;
        try {
            new ElasticEmailConfig(ReadonlyConfig.fromMap(empty))
                    .newSplit(Instant.parse("2026-11-28T00:00:00Z"));
        } catch (IllegalArgumentException bad) {
            badReport = bad.getMessage().contains("statistics_from");
        }
        require(
                badReport,
                "future report bounds fail instead of fabricating an empty statistics object");
    }

    private static void terminal(ElasticEmailConfig config, ElasticEmailSplit split)
            throws Exception {
        Rows rows = new Rows();
        Context context = new Context();
        try (ElasticEmailReader reader = opened(config, context)) {
            reader.addSplits(List.of(roundTrip(split)));
            reader.pollNext(rows);
            require(
                    context.done && rows.values.isEmpty(),
                    "terminal restore makes zero HTTPS calls");
        }
    }

    private static ElasticEmailReader opened(ElasticEmailConfig config, Context context) {
        ElasticEmailReader reader = new ElasticEmailReader(config, context);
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
