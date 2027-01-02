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
package org.apache.seatunnel.connectors.seatunnel.dingconnect;

import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.event.EventListener;
import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceEvent;
import org.apache.seatunnel.api.source.SourceReader;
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
 * Checks serialized 32-of-33 publication against the packaged native resource reader.
 *
 * <p>Engine savepoints separately cover committed resource, offset and terminal transitions.
 */
public final class DingConnectRecoveryProbe {
    private DingConnectRecoveryProbe() {}

    /**
     * Exercises immutable partial splits against the packaged reader and independent HTTPS peer.
     *
     * <p>No parsing, fingerprint or timestamp algorithm is duplicated in the assertions.
     */
    public static void main(String[] args) throws Exception {
        String mode = args[1];
        boolean promotions = mode.equals("filtered-change") || mode.equals("frozen");
        Map<String, Object> options = new HashMap<>();
        options.put("endpoint", "https://dingconnect-fixture.invalid");
        options.put("token", "synthetic-dingconnect-key+/=");
        options.put("trust_certificate", Files.readString(Path.of(args[0])));
        options.put("resources", List.of(promotions ? "promotions" : "countries"));
        options.put("start_date", "2024-02-29T00:00:00Z");
        if (!mode.equals("frozen")) options.put("end_date", "2024-03-01T00:00:00Z");
        options.put("max_attempts", 1);
        options.put("min_request_interval_ms", 0);
        DingConnectConfig config = new DingConnectConfig(ReadonlyConfig.fromMap(options));
        if (mode.equals("zero")) {
            zero(config, options);
            return;
        }
        Rows before = new Rows();
        DingConnectSplit saved, assigned = DingConnectSplit.first(config);
        List<DingConnectSplit> early;
        try (DingConnectReader reader = opened(config, new Context())) {
            require(reader.snapshotState(0).isEmpty(), "unassigned scan has no provider work");
            List<DingConnectSplit> assignments = new ArrayList<>();
            assignments.add(assigned);
            reader.addSplits(assignments);
            assignments.clear();
            early = reader.snapshotState(0);
            try {
                early.clear();
            } catch (UnsupportedOperationException immutable) {
                /* Immutable snapshots are equally isolated. */
            }
            require(
                    reader.snapshotState(0).size() == 1,
                    "caller mutation cannot clear internal progress");
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (before.values.size() < 32 && System.nanoTime() - until < 0) {
                reader.pollNext(before);
                Thread.sleep(5);
            }
            require(before.values.size() == 32, "one exact thirty-third row remains unpublished");
            for (int i = 0; i < 32; i++) exact(before.values.get(i), i, promotions);
            saved = roundTrip(reader.snapshotState(1).get(0));
            require(
                    saved.published == 32
                            && saved.fingerprint != null
                            && saved.resourceIndex == 0
                            && saved.windowEnd.equals(assigned.windowEnd),
                    "partial publication keeps complete raw fingerprint and original frozen upper");
            reader.notifyCheckpointComplete(1);
        }
        String encoded = new String(serialize(saved), StandardCharsets.ISO_8859_1);
        require(
                !encoded.contains("synthetic-dingconnect-key")
                        && !encoded.contains("synthetic-response-record")
                        && !encoded.contains("BEGIN CERTIFICATE"),
                "checkpoint contains no credential record or certificate");
        if (mode.equals("frozen")) {
            Thread.sleep(5);
            DingConnectConfig reopened = new DingConnectConfig(ReadonlyConfig.fromMap(options));
            require(
                    DingConnectSplit.first(reopened).windowEnd.isAfter(saved.windowEnd),
                    "a new run would sample a later current instant");
            config = reopened;
        }
        Rows after = new Rows();
        Context context = new Context();
        boolean rejected = false;
        try (DingConnectReader reader = opened(config, context)) {
            reader.addSplits(List.of(saved));
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (!context.done && System.nanoTime() - until < 0) {
                reader.pollNext(after);
                Thread.sleep(5);
            }
            require(
                    mode.equals("resume")
                            || mode.equals("reordered-object")
                            || mode.equals("frozen"),
                    "changed raw Items cannot be accepted");
            require(
                    context.done && after.values.size() == 1,
                    "restore emits exactly the unpublished suffix");
            exact(after.values.get(0), 32, promotions);
            DingConnectSplit terminal = reader.snapshotState(2).get(0);
            require(
                    terminal.windowEnd.equals(saved.windowEnd),
                    "original upper survives restore and completion");
            terminal(config, terminal);
        } catch (DingConnectReadException changed) {
            require(
                    mode.startsWith("changed-") || mode.equals("filtered-change"),
                    "unexpected recovery failure");
            require(
                    changed.getMessage().contains("replayed catalog Items have changed")
                            && after.values.isEmpty(),
                    "changed prefix suffix or filtered item rejects before replay");
            rejected = true;
        }
        require(
                rejected == (mode.startsWith("changed-") || mode.equals("filtered-change")),
                "exact replay disposition");
    }

    private static void exact(SeaTunnelRow row, int index, boolean promotions) {
        require(
                row.getArity() == 4
                        && (promotions ? "promotions" : "countries").equals(row.getField(0))
                        && (promotions
                                ? row.getField(1).toString().matches("[0-9a-f]{64}")
                                : ("C" + index).equals(row.getField(1)))
                        && (promotions
                                ? "2024-02-29T00:00:00Z".equals(row.getField(2))
                                : row.getField(2) == null)
                        && row.getField(3)
                                .toString()
                                .contains(
                                        promotions
                                                ? "\"Name\":\"row-" + index + "\""
                                                : "\"CountryIso\":\"C" + index + "\"")
                        && row.getField(3).toString().contains("synthetic-response-record")
                        && row.getRowKind() == RowKind.INSERT
                        && "records".equals(row.getTableId()),
                "exact native schema identity payload RowKind and table");
    }

    private static void zero(DingConnectConfig config, Map<String, Object> options)
            throws Exception {
        terminal(config, DingConnectSplit.first(config).advance());
        Rows rows = new Rows();
        Context context = new Context();
        try (DingConnectReader reader = opened(config, context)) {
            reader.handleNoMoreSplits();
            reader.pollNext(rows);
            require(
                    context.done && rows.values.isEmpty() && reader.snapshotState(0).isEmpty(),
                    "unassigned completion emits no rows and opens no HTTPS");
        }
        try (DingConnectReader reader = opened(config, new Context())) {
            reader.cancel();
            reader.open();
            reader.addSplits(List.of(DingConnectSplit.first(config)));
            reader.pollNext(rows);
            require(rows.values.isEmpty(), "cancel before assignment is sticky");
        }
        for (String key :
                List.of("token", "resources", "start_date", "end_date", "max_response_bytes")) {
            Map<String, Object> changed = new HashMap<>(options);
            changed.put(
                    key,
                    key.equals("resources")
                            ? List.of("currencies")
                            : key.equals("max_response_bytes")
                                    ? 1024
                                    : key.equals("start_date")
                                            ? "2024-02-28T00:00:00Z"
                                            : key.equals("end_date")
                                                    ? "2024-03-02T00:00:00Z"
                                                    : "other-synthetic-key");
            DingConnectConfig other = new DingConnectConfig(ReadonlyConfig.fromMap(changed));
            boolean rejected = false;
            try (DingConnectReader reader = opened(other, new Context())) {
                try {
                    reader.addSplits(List.of(DingConnectSplit.first(config)));
                } catch (IllegalArgumentException mismatch) {
                    require(mismatch.getMessage().contains("checkpoint"), "scope diagnostic");
                    rejected = true;
                }
            }
            require(
                    rejected,
                    "changed credential window resource or decoded limit rejects before HTTPS");
        }
    }

    private static void terminal(DingConnectConfig config, DingConnectSplit state)
            throws Exception {
        Context context = new Context();
        Rows rows = new Rows();
        try (DingConnectReader reader = opened(config, context)) {
            reader.addSplits(List.of(roundTrip(state)));
            reader.pollNext(rows);
            require(
                    context.done && rows.values.isEmpty(),
                    "terminal checkpoint performs zero authenticated requests");
        }
    }

    private static DingConnectReader opened(DingConnectConfig config, Context context) {
        DingConnectReader reader = new DingConnectReader(context, config, "records");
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
