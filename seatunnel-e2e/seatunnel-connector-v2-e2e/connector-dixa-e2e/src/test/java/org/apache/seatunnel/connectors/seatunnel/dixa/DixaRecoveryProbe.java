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
package org.apache.seatunnel.connectors.seatunnel.dixa;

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
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Verifies Dixa window resume, raw edge fingerprints and frozen range identity.
 *
 * <p>The companion IT supplies native HTTPS fixtures and real engine savepoints.
 */
public final class DixaRecoveryProbe {
    private static final Instant START = Instant.parse("2024-02-28T00:00:00Z");
    private static final long TIME = START.toEpochMilli();

    private DixaRecoveryProbe() {}

    /**
     * Serializes partially published native windows and verifies resumed row ownership.
     *
     * <p>The independently scripted peer checks exact time bounds and zero-request cases.
     */
    public static void main(String[] args) throws Exception {
        String mode = args[1];
        Map<String, Object> options = new HashMap<>();
        options.put("token", "synthetic-dixa-token+/=");
        options.put("start_date", START.toString());
        options.put("end_date", START.plusMillis(4).toString());
        options.put("batch_size", 1);
        options.put("min_request_interval_ms", 0);
        options.put("max_retries", 0);
        options.put("tls_trust_certificate", args[0]);
        DixaConfig config = new DixaConfig(ReadonlyConfig.fromMap(options));
        if (mode.equals("zero")) {
            zero(config, options);
            return;
        }
        Context firstContext = new Context();
        Rows before = new Rows();
        DixaSplit saved;
        try (DixaReader source = opened(config, firstContext)) {
            require(source.snapshotState(0).isEmpty(), "unassigned snapshot contains no window");
            DixaSplit assigned = config.newSplit(START);
            source.addSplits(List.of(assigned));
            assigned.from = assigned.scanEnd;
            assigned.to = assigned.scanEnd;
            DixaSplit previous = source.snapshotState(0).get(0);
            long limit = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (before.values.size() < 32 && System.nanoTime() - limit < 0) {
                source.pollNext(before);
                Thread.sleep(5);
            }
            require(before.values.size() == 32, "first publish ends at row 32");
            require(
                    previous.row == 0 && previous.from == TIME && previous.to == TIME + 4,
                    "assignment and earlier snapshot are detached from active progress");
            for (int index = 0; index < 32; ++index) {
                exact(before.values.get(index), index + 1);
            }
            saved = roundTrip(source.snapshotState(1).get(0));
            require(
                    saved.row == 32
                            && saved.digest != null
                            && saved.windowsRead == 0
                            && saved.from == TIME
                            && saved.to == TIME + 4
                            && saved.pendingEnds.isEmpty(),
                    "partial snapshot retains exact window and raw digest");
        }
        String checkpoint = new String(serialize(saved), StandardCharsets.ISO_8859_1);
        require(
                !checkpoint.contains("synthetic-dixa-token")
                        && !checkpoint.contains("synthetic-conversation"),
                "state excludes token and record contents");
        Context context = new Context();
        Rows after = new Rows();
        boolean rejected = false;
        try (DixaReader source = opened(config, context)) {
            source.addSplits(List.of(saved));
            long limit = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (!context.done && System.nanoTime() - limit < 0) {
                source.pollNext(after);
                Thread.sleep(5);
            }
            require(
                    mode.equals("resume") && context.done && after.values.size() == 1,
                    "only the final row remains on an unchanged response");
            exact(after.values.get(0), 33);
            terminal(config, source.snapshotState(2).get(0));
        } catch (DixaException failure) {
            require(
                    !mode.equals("resume")
                            && failure.getMessage().contains("checkpoint window changed")
                            && after.values.isEmpty(),
                    "changed or oversized replay fails before publication");
            rejected = true;
        }
        require(rejected != mode.equals("resume"), "expected exact-suffix disposition");
    }

    private static void exact(SeaTunnelRow row, long id) {
        require(
                row.getArity() == 3
                        && Long.valueOf(id).equals(row.getField(0))
                        && Long.valueOf(TIME).equals(row.getField(1))
                        && row.getField(2).toString().contains("synthetic-conversation")
                        && row.getRowKind() == RowKind.INSERT
                        && TablePath.DEFAULT.getFullName().equals(row.getTableId()),
                "exact original conversation id, epoch time, raw record and row kind");
    }

    private static void zero(DixaConfig config, Map<String, Object> options) throws Exception {
        DixaSplit finished = config.newSplit(START);
        finished.from = finished.scanEnd;
        finished.to = finished.scanEnd;
        terminal(config, finished);
        for (int index : List.of(0, 1)) {
            Context context = new Context(index);
            Rows rows = new Rows();
            try (DixaReader source = opened(config, context)) {
                source.handleNoMoreSplits();
                source.pollNext(rows);
                require(
                        context.done && rows.values.isEmpty() && source.snapshotState(0).isEmpty(),
                        "idle or empty assignment finishes without provider traffic");
            }
        }
        try (DixaReader source = new DixaReader(config, new Context())) {
            source.cancel();
            source.open();
            source.addSplits(List.of(config.newSplit(START)));
            Rows rows = new Rows();
            source.pollNext(rows);
            require(rows.values.isEmpty(), "cancel before open is sticky");
        }
        for (String key : List.of("token", "batch_size", "start_date", "end_date")) {
            Map<String, Object> changed = new HashMap<>(options);
            if (key.equals("token")) changed.put(key, "other-synthetic-token");
            else if (key.equals("batch_size")) changed.put(key, 2);
            else if (key.equals("start_date")) changed.put(key, START.plusMillis(1).toString());
            else changed.put(key, START.plusMillis(8).toString());
            DixaConfig other = new DixaConfig(ReadonlyConfig.fromMap(changed));
            try (DixaReader source = opened(other, new Context())) {
                boolean rejected = false;
                try {
                    source.addSplits(List.of(config.newSplit(START)));
                } catch (IllegalArgumentException failure) {
                    require(
                            failure.getMessage().contains("checkpoint"),
                            "changed scope diagnostic");
                    rejected = true;
                }
                require(rejected, "inconsistent token or range cannot restore");
            }
        }
        Map<String, Object> defaultEnd = new HashMap<>(options);
        defaultEnd.remove("end_date");
        DixaConfig unboundedConfig = new DixaConfig(ReadonlyConfig.fromMap(defaultEnd));
        DixaSplit fixed =
                roundTrip(unboundedConfig.newSplit(Instant.parse("2024-03-01T23:59:59.999Z")));
        require(
                fixed.scanEnd == Instant.parse("2024-03-01T00:00:00Z").toEpochMilli(),
                "implicit end freezes UTC midnight");
        DixaSplit later = unboundedConfig.newSplit(Instant.parse("2024-03-02T00:00:00Z"));
        require(later.scanEnd > fixed.scanEnd, "new scan has its own clock");
        fixed.validate(unboundedConfig);
        require(
                fixed.scanEnd == Instant.parse("2024-03-01T00:00:00Z").toEpochMilli(),
                "restored checkpoint retains original end");
        for (String invalid : List.of("2024-02-30", "2024-02-28T00:00:00.0001Z", "")) {
            Map<String, Object> bad = new HashMap<>(options);
            bad.put("start_date", invalid);
            try {
                new DixaConfig(ReadonlyConfig.fromMap(bad));
                throw new AssertionError("invalid window date accepted");
            } catch (IllegalArgumentException expected) {
                require(expected.getMessage().contains("start_date"), "invalid date diagnostic");
            }
        }
    }

    private static void terminal(DixaConfig config, DixaSplit split) throws Exception {
        Context context = new Context();
        Rows rows = new Rows();
        try (DixaReader source = opened(config, context)) {
            source.addSplits(List.of(split));
            source.pollNext(rows);
            require(context.done && rows.values.isEmpty(), "terminal restore has zero requests");
        }
    }

    private static DixaReader opened(DixaConfig config, Context context) {
        DixaReader reader = new DixaReader(config, context);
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
        private final int index;

        Context() {
            this(0);
        }

        Context(int index) {
            this.index = index;
        }

        @Override
        public int getIndexOfSubtask() {
            return index;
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
