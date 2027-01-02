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
package org.apache.seatunnel.connectors.seatunnel.dremio;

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
public final class DremioRecoveryProbe {
    private DremioRecoveryProbe() {}

    /**
     * Exercises the packaged reader with a serializable split and an independent HTTPS peer.
     *
     * <p>The row and lifecycle checks are observable outcomes of real source objects.
     */
    public static void main(String[] args) throws Exception {
        String mode = args[1];
        Map<String, Object> options = new HashMap<>();
        options.put("endpoint", "https://dremio-fixture.invalid");
        options.put("token", "synthetic-dremio-key+/=");
        options.put("trust_certificate", Files.readString(Path.of(args[0])));
        options.put("max_attempts", 1);
        DremioConfig config = new DremioConfig(ReadonlyConfig.fromMap(options));
        if (mode.equals("zero")) {
            zero(config, options);
            return;
        }
        Rows before = new Rows();
        DremioSplit saved;
        try (DremioReader reader = opened(config, new Context())) {
            require(reader.snapshotState(0).isEmpty(), "unassigned source has no synthetic split");
            List<DremioSplit> assignments = new ArrayList<>();
            assignments.add(DremioSplit.first(config));
            reader.addSplits(assignments);
            assignments.clear();
            List<DremioSplit> early = reader.snapshotState(0);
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
                    saved.published == 32 && saved.fingerprint != null && !saved.complete,
                    "exact saved offset and fingerprint");
            reader.notifyCheckpointComplete(1);
        }
        String serialized = new String(serialize(saved), StandardCharsets.ISO_8859_1);
        require(
                !serialized.contains("synthetic-dremio-key")
                        && !serialized.contains("synthetic-catalog-payload")
                        && !serialized.contains("BEGIN CERTIFICATE"),
                "checkpoint retains no API key, certificate or catalog entity");

        Rows after = new Rows();
        Context restored = new Context();
        boolean expectedFailure = mode.startsWith("changed-") || mode.equals("reordered-array");
        try (DremioReader reader = opened(config, restored)) {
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
        } catch (DremioReadException failure) {
            require(
                    expectedFailure
                            && failure.getMessage().contains("replayed catalog data has changed")
                            && after.values.isEmpty(),
                    "changed result rejects before suffix publication");
        }
    }

    private static void exact(SeaTunnelRow row, int index) {
        String[] path = (String[]) row.getField(1);
        require(
                row.getArity() == 8
                        && ("id-" + index).equals(row.getField(0))
                        && path.length == 1
                        && ("F" + index).equals(path[0])
                        && "CONTAINER".equals(row.getField(2))
                        && row.getField(3) == null
                        && row.getField(4) == null
                        && row.getField(5) == null
                        && row.getField(6) == null
                        && row.getField(7).toString().contains("synthetic-catalog-payload")
                        && row.getRowKind() == RowKind.INSERT
                        && "catalog".equals(row.getTableId()),
                "exact typed catalog row and native payload");
    }

    private static void zero(DremioConfig config, Map<String, Object> options) throws Exception {
        terminal(config, DremioSplit.first(config).advance());
        Rows rows = new Rows();
        Context context = new Context();
        try (DremioReader reader = opened(config, context)) {
            reader.handleNoMoreSplits();
            reader.pollNext(rows);
            require(
                    context.done && rows.values.isEmpty() && reader.snapshotState(0).isEmpty(),
                    "unassigned terminal opens no HTTPS");
        }
        try (DremioReader reader = new DremioReader(new Context(), config, "catalog")) {
            reader.cancel();
            reader.open();
            reader.addSplits(List.of(DremioSplit.first(config)));
            reader.pollNext(rows);
            require(rows.values.isEmpty(), "cancellation before open remains sticky");
        }
        for (Map.Entry<String, Object> change :
                Map.of(
                                "token", "other-synthetic-key",
                                "auth_scheme", "LEGACY",
                                "endpoint", "https://different.invalid",
                                "max_response_bytes", (Object) 1024)
                        .entrySet()) {
            Map<String, Object> changed = new HashMap<>(options);
            changed.put(change.getKey(), change.getValue());
            DremioConfig other = new DremioConfig(ReadonlyConfig.fromMap(changed));
            boolean rejected = false;
            try (DremioReader reader = opened(other, new Context())) {
                try {
                    reader.addSplits(List.of(DremioSplit.first(config)));
                } catch (IllegalArgumentException mismatch) {
                    require(
                            mismatch.getMessage().contains("read scope changed"),
                            "scope diagnostic");
                    rejected = true;
                }
            }
            require(rejected, "scope change is rejected before opening HTTPS");
        }
        DremioConfig cloud =
                new DremioConfig(
                        ReadonlyConfig.fromMap(
                                Map.of(
                                        "token", "synthetic-dremio-key+/=",
                                        "deployment", "CLOUD",
                                        "project_id", "73fca69a-0385-4781-8320-342a5063e492")));
        require(
                cloud.target()
                        .toString()
                        .equals(
                                "https://api.dremio.cloud/v0/projects/73fca69a-0385-4781-8320-342a5063e492/catalog"),
                "standard Cloud origin needs no custom trusted root");
    }

    private static void terminal(DremioConfig config, DremioSplit state) throws Exception {
        Context context = new Context();
        Rows rows = new Rows();
        try (DremioReader reader = opened(config, context)) {
            reader.addSplits(List.of(roundTrip(state)));
            reader.pollNext(rows);
            require(
                    context.done && rows.values.isEmpty(),
                    "terminal checkpoint performs zero authenticated requests");
        }
    }

    private static DremioReader opened(DremioConfig config, Context context) {
        DremioReader reader = new DremioReader(context, config, "catalog");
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
