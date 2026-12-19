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
package org.apache.seatunnel.connectors.seatunnel.datascope;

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
public final class DataScopeRecoveryProbe {
    private DataScopeRecoveryProbe() {}

    /**
     * Replays a retained page under its original fingerprint or rejects changed raw input.
     *
     * <p>Expected output uses literal resource identifiers, not production parsing helpers.
     */
    public static void main(String[] args) throws Exception {
        String mode = args[1];
        boolean filtered = mode.equals("filtered-change");
        Map<String, Object> options = new HashMap<>();
        options.put("endpoint", "https://datascope-fixture.invalid");
        options.put("token", "synthetic-datascope-key+/=");
        options.put("trust_certificate", args[0]);
        options.put("resources", List.of(filtered ? "answers" : "locations"));
        options.put("start_date", "2024-02-29");
        options.put("end_date", "2024-03-01");
        options.put("window_days", 1);
        options.put("page_size", 200);
        options.put("max_attempts", 1);
        options.put("min_request_interval_ms", 0);
        DataScopeConfig config = new DataScopeConfig(ReadonlyConfig.fromMap(options));
        if (mode.equals("zero")) {
            zero(config, options);
            return;
        }
        Rows before = new Rows();
        DataScopeSplit saved;
        try (DataScopeReader reader = opened(config, new Context())) {
            require(reader.snapshotState(0).isEmpty(), "unassigned scan has no provider work");
            reader.addSplits(List.of(DataScopeSplit.first(config)));
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (before.values.size() < 32 && System.nanoTime() - until < 0) {
                reader.pollNext(before);
                Thread.sleep(5);
            }
            require(
                    before.values.size() == 32,
                    "bounded publication retains exactly one unpublished suffix");
            for (int i = 0; i < 32; i++) exact(before.values.get(i), i, filtered);
            saved = roundTrip(reader.snapshotState(1).get(0));
            require(
                    saved.published == 32
                            && saved.fingerprint != null
                            && saved.offset == 0
                            && saved.resourceIndex == 0,
                    "partial publication retains its original raw page and native request");
        }
        String encoded = new String(serialize(saved), StandardCharsets.ISO_8859_1);
        require(
                !encoded.contains("synthetic-datascope-key")
                        && !encoded.contains("synthetic-response-record"),
                "checkpoint excludes credential and record body");
        Rows after = new Rows();
        Context context = new Context();
        boolean rejected = false;
        try (DataScopeReader reader = opened(config, context)) {
            reader.addSplits(List.of(saved));
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            // The changed filtered page must be rejected before any retained suffix can publish.
            while (!context.done && System.nanoTime() - until < 0) {
                reader.pollNext(after);
                Thread.sleep(5);
            }
            require(
                    mode.equals("resume") || mode.equals("reordered-object"),
                    "changed raw page cannot be accepted");
            require(
                    context.done && after.values.size() == 1,
                    "recovery emits only the thirty-third record");
            exact(after.values.get(0), 32, false);
            terminal(config, reader.snapshotState(2).get(0));
        } catch (DataScopeReadException failure) {
            require(mode.startsWith("changed-") || filtered, "unexpected replay failure");
            require(
                    failure.getMessage().contains("replayed DataScope page has changed")
                            && after.values.isEmpty(),
                    "changed raw page rejected atomically");
            rejected = true;
        }
        require(rejected == (mode.startsWith("changed-") || filtered), "exact replay disposition");
    }

    private static void exact(SeaTunnelRow row, int index, boolean filtered) {
        require(
                row.getArity() == 4
                        && (filtered ? "answers" : "locations").equals(row.getField(0))
                        && Integer.toString(index + 1).equals(row.getField(1))
                        && (filtered
                                ? "2024-02-29T00:00:00Z".equals(row.getField(2))
                                : row.getField(2) == null)
                        && row.getField(3).toString().contains("synthetic-response-record")
                        && row.getRowKind() == RowKind.INSERT
                        && "records".equals(row.getTableId()),
                "native envelope, exact ID, date, payload and RowKind");
    }

    private static void zero(DataScopeConfig config, Map<String, Object> options) throws Exception {
        terminal(config, DataScopeSplit.first(config).finish(config, null));
        Context context = new Context();
        Rows rows = new Rows();
        try (DataScopeReader reader = opened(config, context)) {
            reader.handleNoMoreSplits();
            reader.pollNext(rows);
            require(
                    context.done && rows.values.isEmpty() && reader.snapshotState(0).isEmpty(),
                    "unassigned completion is zero traffic");
        }
        try (DataScopeReader reader = opened(config, new Context())) {
            reader.cancel();
            reader.open();
            reader.addSplits(List.of(DataScopeSplit.first(config)));
            reader.pollNext(rows);
            require(rows.values.isEmpty(), "close-before-fetch is sticky");
        }
        for (String change :
                List.of("token", "resources", "page_size", "metadata_type", "account_timezone")) {
            Map<String, Object> changed = new HashMap<>(options);
            changed.put(
                    change,
                    change.equals("resources")
                            ? List.of("lists")
                            : change.equals("page_size")
                                    ? 100
                                    : change.equals("account_timezone")
                                            ? "America/New_York"
                                            : "other-synthetic-value");
            DataScopeConfig other = new DataScopeConfig(ReadonlyConfig.fromMap(changed));
            boolean failed = false;
            try (DataScopeReader reader = opened(other, new Context())) {
                try {
                    reader.addSplits(List.of(DataScopeSplit.first(config)));
                } catch (IllegalArgumentException invalid) {
                    require(invalid.getMessage().contains("checkpoint"), "scope diagnostic");
                    failed = true;
                }
            }
            require(failed, "changed output/traversal/credential scope rejected before HTTPS");
        }
    }

    private static void terminal(DataScopeConfig config, DataScopeSplit split) throws Exception {
        Context context = new Context();
        Rows rows = new Rows();
        try (DataScopeReader reader = opened(config, context)) {
            reader.addSplits(List.of(roundTrip(split)));
            reader.pollNext(rows);
            require(
                    context.done && rows.values.isEmpty(),
                    "terminal state performs no authenticated request");
        }
    }

    private static DataScopeReader opened(DataScopeConfig config, Context context) {
        DataScopeReader reader = new DataScopeReader(context, config, "records");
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
