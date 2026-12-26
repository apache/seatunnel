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
package org.apache.seatunnel.connectors.seatunnel.convex;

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
 * Exercises precise partial-page serialization against the packaged native connector over HTTPS.
 *
 * <p>Actual engine savepoints complement these exact 32/33 row and RowKind assertions.
 */
public final class ConvexRecoveryProbe {
    private static final long WATERMARK = 9223372036854775700L;

    private ConvexRecoveryProbe() {}

    /**
     * Restores a serialized provider cursor or rejects a changed pinned response.
     *
     * <p>All assertions inspect real reader output; payloads and credentials must stay outside
     * state.
     */
    public static void main(String[] args) throws Exception {
        String mode = args[1];
        Map<String, Object> options = new HashMap<>();
        options.put("deployment_url", "https://synthetic-test.convex.cloud");
        options.put("token", "synthetic-convex-key:secret+/=");
        options.put("trust_certificate", args[0]);
        options.put("max_attempts", 1);
        options.put("min_request_interval_ms", 0);
        if (mode.equals("streaming")) {
            options.put("read_mode", "STREAMING");
            options.put("start_cursor", 0L);
            options.put("max_pages", 2);
            options.put("poll_interval_ms", 500);
            streaming(new ConvexSourceOptions(ReadonlyConfig.fromMap(options)));
            return;
        }
        if (mode.startsWith("delta-")) {
            options.put("read_mode", "SNAPSHOT_AND_DELTAS");
            options.put("start_cursor", 0L);
        }
        ConvexSourceOptions config = new ConvexSourceOptions(ReadonlyConfig.fromMap(options));
        if (mode.equals("zero")) {
            zero(config, options);
            return;
        }
        require(
                new ConvexSource(config)
                                .getProducedCatalogTables()
                                .get(0)
                                .getTableSchema()
                                .indexOf("change_timestamp_ns")
                        == 3,
                "nanosecond timestamp follows the three text identifiers");
        Rows before = new Rows();
        ConvexSplit saved;
        try (ConvexReader reader = opened(config, new Context())) {
            require(reader.snapshotState(0).isEmpty(), "unassigned state is empty");
            reader.addSplits(List.of(ConvexSplit.first(config)));
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (before.values.size() < 32 && System.nanoTime() - until < 0) {
                reader.pollNext(before);
                Thread.sleep(5);
            }
            require(before.values.size() == 32, "32-row chunk is the durable boundary");
            for (int i = 0; i < 32; i++) exact(before.values.get(i), i, mode.startsWith("delta-"));
            saved = roundTrip(reader.snapshotState(1).get(0));
            require(
                    saved.published == 32 && saved.fingerprint != null && saved.tables.size() == 1,
                    "partial response is fingerprinted without buffering documents in state");
            require(
                    mode.startsWith("delta-")
                            ? saved.phase == ConvexSplit.Phase.DELTAS && saved.timestamp == 0
                            : saved.phase == ConvexSplit.Phase.SNAPSHOT
                                    && saved.timestamp == WATERMARK,
                    "snapshot watermark is pinned while the delta input remains exclusive");
        }
        String encoded = new String(serialize(saved), StandardCharsets.ISO_8859_1);
        require(
                !encoded.contains("synthetic-convex-key")
                        && !encoded.contains("synthetic-response-record"),
                "checkpoint contains no credential or native body");
        Rows after = new Rows();
        Context done = new Context();
        boolean rejected = false;
        try (ConvexReader reader = opened(config, done)) {
            reader.addSplits(List.of(saved));
            await(reader, after, done);
            require(
                    mode.endsWith("resume") && after.values.size() == 1,
                    "restore emits exactly the final row");
            exact(after.values.get(0), 32, mode.startsWith("delta-"));
            terminal(config, reader.snapshotState(2).get(0));
        } catch (ConvexReadException failure) {
            require(
                    mode.contains("changed") && failure.getMessage().contains("changed"),
                    "changed replay rejected");
            require(after.values.isEmpty(), "rejected replay never publishes suffix");
            rejected = true;
        }
        require(rejected == mode.contains("changed"), "replay disposition is exact");
    }

    /**
     * Uses both pages of each catch-up before restoring a stream at its exclusive cursor. The peer
     * checks that the restored reader skips discovery and the committed changes.
     */
    private static void streaming(ConvexSourceOptions config) throws Exception {
        Rows rows = new Rows();
        ConvexSplit saved;
        Context context = new Context(Boundedness.UNBOUNDED);
        try (ConvexReader reader = opened(config, context)) {
            reader.addSplits(List.of(ConvexSplit.first(config)));
            saved = roundTrip(caughtUp(reader, rows, context, 2L));
            require(rows.values.size() == 2, "two catch-ups emit one upsert and one delete");
            exact(rows.values.get(0), 0, true);
            exact(rows.values.get(1), 1, true);
        }
        Context restored = new Context(Boundedness.UNBOUNDED);
        try (ConvexReader reader = opened(config, restored)) {
            reader.addSplits(List.of(saved));
            caughtUp(reader, rows, restored, 3L);
            require(rows.values.size() == 3, "restore emits only the later change");
            exact(rows.values.get(2), 2, true);
        }
    }

    private static ConvexSplit caughtUp(
            ConvexReader reader, Rows rows, Context context, long cursor) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (System.nanoTime() - deadline < 0) {
            reader.pollNext(rows);
            ConvexSplit split = reader.snapshotState(1).get(0);
            require(
                    !context.done && split.phase != ConvexSplit.Phase.DONE,
                    "stream ended at catch-up");
            if (split.phase == ConvexSplit.Phase.DELTAS
                    && split.timestamp == cursor
                    && split.pages == 0) {
                return split;
            }
        }
        throw new AssertionError("stream did not reset its page budget at cursor " + cursor);
    }

    private static void exact(SeaTunnelRow row, int index, boolean delta) {
        boolean deleted = delta && index % 2 == 1;
        require(
                row.getArity() == 6
                        && "".equals(row.getField(0))
                        && "items".equals(row.getField(1))
                        && ("doc" + index).equals(row.getField(2))
                        && Long.valueOf(delta ? index + 1 : index).equals(row.getField(3))
                        && (delta ? deleted ? "DELETE" : "UPSERT" : "SNAPSHOT")
                                .equals(row.getField(4))
                        && row.getRowKind()
                                == (delta
                                        ? deleted ? RowKind.DELETE : RowKind.UPDATE_AFTER
                                        : RowKind.INSERT)
                        && row.getField(5).toString().contains("synthetic-response-record")
                        && "fixture".equals(row.getTableId()),
                "all native columns, table scope and RowKind are exact");
    }

    private static void zero(ConvexSourceOptions config, Map<String, Object> options)
            throws Exception {
        terminal(config, ConvexSplit.first(config).discovered(config, List.of()));
        Context idle = new Context();
        try (ConvexReader reader = opened(config, idle)) {
            reader.handleNoMoreSplits();
            reader.pollNext(new Rows());
            require(
                    idle.done && reader.snapshotState(0).isEmpty(),
                    "unassigned completion makes zero requests");
        }
        try (ConvexReader reader = opened(config, new Context())) {
            reader.cancel();
            reader.addSplits(List.of(ConvexSplit.first(config)));
            Rows rows = new Rows();
            reader.pollNext(rows);
            require(rows.values.isEmpty(), "cancellation before fetch is sticky");
        }
        Map<String, Object> changed = new HashMap<>(options);
        changed.put("table_names", List.of("other"));
        ConvexSourceOptions other = new ConvexSourceOptions(ReadonlyConfig.fromMap(changed));
        try (ConvexReader reader = opened(other, new Context())) {
            try {
                reader.addSplits(List.of(ConvexSplit.first(config)));
            } catch (IllegalArgumentException invalid) {
                require(
                        invalid.getMessage().contains("checkpoint"),
                        "scope failure has safe context");
                return;
            }
        }
        throw new AssertionError("changed selection accepted old checkpoint");
    }

    private static void terminal(ConvexSourceOptions config, ConvexSplit split) throws Exception {
        Context done = new Context();
        Rows rows = new Rows();
        try (ConvexReader reader = opened(config, done)) {
            reader.addSplits(List.of(roundTrip(split)));
            reader.pollNext(rows);
            require(
                    done.done && rows.values.isEmpty(),
                    "terminal restore sends no authenticated traffic");
        }
    }

    private static ConvexReader opened(ConvexSourceOptions config, Context context) {
        ConvexReader reader = new ConvexReader(context, config, "fixture");
        reader.open();
        return reader;
    }

    private static void await(ConvexReader reader, Rows rows, Context done) throws Exception {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (!done.done && System.nanoTime() - until < 0) {
            reader.pollNext(rows);
            Thread.sleep(5);
        }
        require(done.done, "bounded catch-up finishes");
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
        private final Boundedness boundedness;
        private boolean done;

        private Context() {
            this(Boundedness.BOUNDED);
        }

        private Context(Boundedness boundedness) {
            this.boundedness = boundedness;
        }

        @Override
        public int getIndexOfSubtask() {
            return 0;
        }

        @Override
        public Boundedness getBoundedness() {
            return boundedness;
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
