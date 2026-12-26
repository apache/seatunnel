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
package org.apache.seatunnel.connectors.seatunnel.easypost;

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
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Checks serialized 32-of-33 publication against the packaged native resource reader.
 *
 * <p>Engine savepoints separately cover committed resource, cursor and terminal transitions.
 */
public final class EasyPostRecoveryProbe {
    private EasyPostRecoveryProbe() {}

    /**
     * Exercises the packaged reader with a serializable split and an independent HTTPS peer.
     *
     * <p>The row and lifecycle checks are observable outcomes of real source objects.
     */
    public static void main(String[] args) throws Exception {
        String mode = args[1];
        boolean webhooks = mode.equals("secret-only");
        String resource = webhooks ? "webhooks" : "batches";
        Map<String, Object> options = new HashMap<>();
        options.put("endpoint", "https://easypost-fixture.invalid");
        options.put("token", "synthetic-easypost-key+/=");
        options.put("trust_certificate", Files.readString(Path.of(args[0])));
        options.put("max_attempts", 1);
        options.put("page_size", 100);
        options.put("min_request_interval_ms", 0);
        options.put("resources", List.of(resource));
        options.put("start_date", "2026-02-01T00:00:00Z");
        if (mode.equals("zero")) {
            zero(new EasyPostSourceOptions(ReadonlyConfig.fromMap(options)), options);
            return;
        }
        options.put("end_date", "2026-02-02T00:00:00Z");
        EasyPostSourceOptions config = new EasyPostSourceOptions(ReadonlyConfig.fromMap(options));
        Rows before = new Rows();
        EasyPostSplit saved;
        try (EasyPostReader reader = opened(config, new Context())) {
            require(reader.snapshotState(0).isEmpty(), "unassigned source has no synthetic split");
            List<EasyPostSplit> assignments = new ArrayList<>();
            assignments.add(EasyPostSplit.first(config));
            reader.addSplits(assignments);
            assignments.clear();
            List<EasyPostSplit> early = reader.snapshotState(0);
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
            for (int i = 0; i < 32; i++) {
                exact(before.values.get(i), i, webhooks);
            }
            saved = roundTrip(reader.snapshotState(1).get(0));
            require(
                    saved.published == 32
                            && saved.fingerprint != null
                            && saved.cursor == null
                            && saved.requests == 0
                            && saved.through.equals(Instant.parse("2026-02-02T00:00:00Z"))
                            && !saved.terminal(config),
                    "exact saved offset, frozen bound and response digest");
            reader.notifyCheckpointComplete(1);
        }
        String serialized = new String(serialize(saved), StandardCharsets.ISO_8859_1);
        require(
                !serialized.contains("synthetic-easypost-key")
                        && !serialized.contains("synthetic-private-response-value")
                        && !serialized.contains("fixture-payload")
                        && !serialized.contains("BEGIN CERTIFICATE"),
                "checkpoint retains no API key, certificate or native item");

        Rows after = new Rows();
        Context restored = new Context();
        boolean expectedFailure = mode.startsWith("changed-") || mode.equals("reordered-array");
        try (EasyPostReader reader = opened(config, restored)) {
            reader.addSplits(List.of(saved));
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20L);
            while (!restored.done && System.nanoTime() - deadline < 0) {
                reader.pollNext(after);
                Thread.sleep(5L);
            }
            require(
                    !expectedFailure && restored.done && after.values.size() == 1,
                    "exactly one validated suffix row");
            exact(after.values.get(0), 32, webhooks);
            terminal(config, reader.snapshotState(2).get(0));
        } catch (EasyPostReadException failure) {
            require(
                    expectedFailure
                            && failure.getMessage().contains("saved EasyPost page changed")
                            && after.values.isEmpty(),
                    "changed result rejects before suffix publication");
        }
    }

    private static void exact(SeaTunnelRow row, int index, boolean webhooks) {
        String payload = row.getField(3).toString();
        require(
                row.getArity() == 4
                        && (webhooks ? "webhooks" : "batches").equals(row.getField(0))
                        && ((webhooks ? "hook_" : "batch_") + index).equals(row.getField(1))
                        && "2026-02-01T00:00:00Z".equals(row.getField(2))
                        && (webhooks
                                ? payload.contains("https://webhook.test:9443")
                                        && !payload.contains("synthetic-private-response-value")
                                        && !payload.contains("different-secret")
                                : payload.contains("fixture-payload"))
                        && row.getRowKind() == RowKind.INSERT
                        && "records".equals(row.getTableId()),
                "exact record identity, offset timestamp and expected payload");
    }

    private static void zero(EasyPostSourceOptions config, Map<String, Object> options)
            throws Exception {
        Instant before = Instant.now();
        EasyPostSplit origin = EasyPostSplit.first(config);
        require(
                !origin.through.isBefore(before) && !origin.through.isAfter(Instant.now()),
                "default upper bound is captured when the split is created");
        EasyPostSplit terminal = roundTrip(origin.advance());
        require(
                terminal.through.equals(origin.through),
                "terminal replay retains frozen upper bound");
        terminal(config, terminal);
        Rows rows = new Rows();
        Context context = new Context();
        try (EasyPostReader reader = opened(config, context)) {
            reader.handleNoMoreSplits();
            reader.pollNext(rows);
            require(
                    context.done && rows.values.isEmpty() && reader.snapshotState(0).isEmpty(),
                    "unassigned terminal opens no HTTPS");
        }
        try (EasyPostReader reader = new EasyPostReader(new Context(), config, "records")) {
            reader.cancel();
            reader.open();
            reader.addSplits(List.of(EasyPostSplit.first(config)));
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
                                "start_date",
                                "2026-01-01T00:00:00Z",
                                "end_date",
                                "2026-02-02T00:00:00Z",
                                "max_response_bytes",
                                (Object) 1024)
                        .entrySet()) {
            Map<String, Object> changed = new HashMap<>(options);
            changed.put(change.getKey(), change.getValue());
            EasyPostSourceOptions other =
                    new EasyPostSourceOptions(ReadonlyConfig.fromMap(changed));
            boolean rejected = false;
            try (EasyPostReader reader = opened(other, new Context())) {
                try {
                    reader.addSplits(List.of(origin));
                } catch (IllegalArgumentException mismatch) {
                    require(
                            mismatch.getMessage().contains("read scope changed"),
                            "scope diagnostic");
                    rejected = true;
                }
            }
            require(rejected, "scope change is rejected before opening HTTPS");
        }
        EasyPostSourceOptions standard =
                new EasyPostSourceOptions(
                        ReadonlyConfig.fromMap(
                                Map.of(
                                        "token",
                                        "synthetic-easypost-key+/=",
                                        "resources",
                                        List.of("addresses"))));
        require(
                standard.target(EasyPostResource.ADDRESSES, "adr_previous")
                        .toString()
                        .equals(
                                "https://api.easypost.com/v2/addresses?page_size=10&before_id=adr_previous"),
                "standard provider origin, route and URL-encoded query");
    }

    private static void terminal(EasyPostSourceOptions config, EasyPostSplit state)
            throws Exception {
        Context context = new Context();
        Rows rows = new Rows();
        try (EasyPostReader reader = opened(config, context)) {
            reader.addSplits(List.of(roundTrip(state)));
            reader.pollNext(rows);
            require(
                    context.done && rows.values.isEmpty(),
                    "terminal checkpoint performs zero authenticated requests");
        }
    }

    private static EasyPostReader opened(EasyPostSourceOptions config, Context context) {
        EasyPostReader reader = new EasyPostReader(context, config, "records");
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
