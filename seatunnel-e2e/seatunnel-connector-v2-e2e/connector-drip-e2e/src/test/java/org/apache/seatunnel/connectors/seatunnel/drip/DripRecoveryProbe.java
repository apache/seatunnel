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
package org.apache.seatunnel.connectors.seatunnel.drip;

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
public final class DripRecoveryProbe {
    private DripRecoveryProbe() {}

    /**
     * Exercises the packaged reader with a serializable split and an independent HTTPS peer.
     *
     * <p>The row and lifecycle checks are observable outcomes of real source objects.
     */
    public static void main(String[] args) throws Exception {
        String mode = args[1];
        Map<String, Object> options = new HashMap<>();
        options.put("endpoint", "https://drip-fixture.invalid");
        options.put("token", "synthetic-drip-key+/=");
        options.put("trust_certificate", Files.readString(Path.of(args[0])));
        options.put("max_attempts", 1);
        options.put("min_request_interval_ms", 0);
        options.put("resources", List.of("subscribers"));
        DripConfig config = new DripConfig(ReadonlyConfig.fromMap(options));
        if (mode.equals("zero")) {
            zero(config, options);
            return;
        }
        Rows before = new Rows();
        DripSplit saved;
        try (DripReader reader = opened(config, new Context())) {
            require(reader.snapshotState(0).isEmpty(), "unassigned source has no synthetic split");
            List<DripSplit> assignments = new ArrayList<>();
            assignments.add(DripSplit.first(config));
            reader.addSplits(assignments);
            assignments.clear();
            List<DripSplit> early = reader.snapshotState(0);
            try {
                early.clear();
            } catch (UnsupportedOperationException immutable) {
                // An immutable snapshot is already isolated.
            }
            require(
                    reader.snapshotState(0).size() == 1,
                    "assignment and snapshot do not alias caller state");
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (before.values.size() < 32 && System.nanoTime() - deadline < 0) {
                reader.pollNext(before);
                Thread.sleep(5L);
            }
            require(before.values.size() == 32, "one exact thirty-third row remains unpublished");
            for (int i = 0; i < 32; i++) exact(before.values.get(i), i);
            saved = roundTrip(reader.snapshotState(1).get(0));
            require(
                    saved.position.published == 32
                            && saved.position.fingerprint != null
                            && saved.position.page == 1
                            && saved.requests == 1
                            && saved.accounts.equals(List.of("700001"))
                            && !saved.terminal(config),
                    "exact saved offset, response digest and discovery scope");
            reader.notifyCheckpointComplete(1);
        }
        String serialized = new String(serialize(saved), StandardCharsets.ISO_8859_1);
        require(
                !serialized.contains("synthetic-drip-key")
                        && !serialized.contains("fixture-payload")
                        && !serialized.contains("BEGIN CERTIFICATE"),
                "checkpoint retains no API key, certificate or native item");

        Rows after = new Rows();
        Context restored = new Context();
        boolean expectedFailure = mode.startsWith("changed-") || mode.equals("reordered-array");
        try (DripReader reader = opened(config, restored)) {
            reader.addSplits(List.of(saved));
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20L);
            while (!restored.done && System.nanoTime() - deadline < 0) {
                reader.pollNext(after);
                Thread.sleep(5L);
            }
            require(
                    !expectedFailure && restored.done && after.values.size() == 1,
                    "exactly one validated suffix row");
            exact(after.values.get(0), 32);
            terminal(config, reader.snapshotState(2).get(0));
        } catch (DripReadException failure) {
            require(
                    expectedFailure
                            && failure.getMessage().contains("replayed Drip response has changed")
                            && after.values.isEmpty(),
                    "changed result rejects before suffix publication");
        }
    }

    private static void exact(SeaTunnelRow row, int index) {
        require(
                row.getArity() == 4
                        && "subscribers".equals(row.getField(0))
                        && "700001".equals(row.getField(1))
                        && ("id-" + index).equals(row.getField(2))
                        && row.getField(3).toString().contains("fixture-payload")
                        && row.getRowKind() == RowKind.INSERT
                        && "records".equals(row.getTableId()),
                "exact account-scoped subscriber row and native payload");
    }

    private static void zero(DripConfig config, Map<String, Object> options) throws Exception {
        terminal(config, DripSplit.first(config).advance(config, List.of()));
        Rows rows = new Rows();
        Context context = new Context();
        try (DripReader reader = opened(config, context)) {
            reader.handleNoMoreSplits();
            reader.pollNext(rows);
            require(
                    context.done && rows.values.isEmpty() && reader.snapshotState(0).isEmpty(),
                    "unassigned terminal opens no HTTPS");
        }
        try (DripReader reader = new DripReader(new Context(), config, "records")) {
            reader.cancel();
            reader.open();
            reader.addSplits(List.of(DripSplit.first(config)));
            reader.pollNext(rows);
            require(rows.values.isEmpty(), "cancellation before open remains sticky");
        }
        for (Map.Entry<String, Object> change :
                Map.of(
                                "token",
                                "other-synthetic-key",
                                "page_size",
                                17,
                                "endpoint",
                                "https://different.invalid",
                                "max_response_bytes",
                                (Object) 1024)
                        .entrySet()) {
            Map<String, Object> changed = new HashMap<>(options);
            changed.put(change.getKey(), change.getValue());
            DripConfig other = new DripConfig(ReadonlyConfig.fromMap(changed));
            boolean rejected = false;
            try (DripReader reader = opened(other, new Context())) {
                try {
                    reader.addSplits(List.of(DripSplit.first(config)));
                } catch (IllegalArgumentException mismatch) {
                    require(
                            mismatch.getMessage().contains("read scope changed"),
                            "scope diagnostic");
                    rejected = true;
                }
            }
            require(rejected, "scope change is rejected before opening HTTPS");
        }
        DripConfig standard =
                new DripConfig(ReadonlyConfig.fromMap(Map.of("token", "synthetic-drip-key+/=")));
        require(
                standard.target(DripResource.EVENTS, "700001", 2)
                        .toString()
                        .equals(
                                "https://api.getdrip.com/v2/700001/event_actions?page=2&per_page=100"),
                "standard provider origin, route and numeric query");
    }

    private static void terminal(DripConfig config, DripSplit state) throws Exception {
        Context context = new Context();
        Rows rows = new Rows();
        try (DripReader reader = opened(config, context)) {
            reader.addSplits(List.of(roundTrip(state)));
            reader.pollNext(rows);
            require(
                    context.done && rows.values.isEmpty(),
                    "terminal checkpoint performs zero authenticated requests");
        }
    }

    private static DripReader opened(DripConfig config, Context context) {
        DripReader reader = new DripReader(context, config, "records");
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
