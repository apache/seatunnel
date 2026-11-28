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
package org.apache.seatunnel.connectors.seatunnel.cursor;

import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.event.EventListener;
import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceEvent;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.cursor.CursorSource.Split;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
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
 * Checks serialized page positions in the packaged Cursor reader.
 *
 * <p>These supplemental modes exercise exact 32/33 boundaries beside real Zeta savepoints.
 */
public final class CursorRecoveryProbe {
    private static final long FIRST = 1_704_067_200_000L;
    private static final long END = FIRST + 2 * 86_400_000L - 1;

    private CursorRecoveryProbe() {}

    /**
     * Verifies the packaged reader at an exact checkpoint boundary.
     *
     * <p>The saved state contains a frozen query range and digest without credentials or rows.
     */
    public static void main(String[] args) throws Exception {
        Map<String, Object> options = new HashMap<>();
        options.put("token", "crsr_synthetic-team-api-key+/=");
        options.put("resource", "usage_events");
        options.put("start_date", "2024-01-01");
        options.put("end_date", "2024-01-02");
        options.put("tls_trust_certificate", args[0]);
        options.put("max_attempts", 1);
        options.put("page_size", 40);
        options.put("max_pages", 1);
        CursorConfig config = new CursorConfig(ReadonlyConfig.fromMap(options));
        String mode = args[1];
        if ("zero".equals(mode)) {
            zero(config, options);
            return;
        }

        Rows before = new Rows();
        Split saved;
        try (CursorReader reader = opened(config, new Context())) {
            require(reader.snapshotState(0).isEmpty(), "an unassigned reader has no state");
            reader.addSplits(List.of(initial(config)));
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (before.values.size() < 32 && until - System.nanoTime() > 0) {
                reader.pollNext(before);
                Thread.sleep(5L);
            }
            require(before.values.size() == 32, "one poll emits exactly 32 event records");
            for (int i = 0; i < 32; i++) {
                exact(before.values.get(i), i);
            }
            saved = roundTrip(reader.snapshotState(1).get(0));
            require(
                    saved.start == FIRST
                            && saved.end == END
                            && saved.page == 1
                            && saved.requests == 1
                            && saved.offset == 32
                            && saved.digest != null
                            && saved.cycle == null
                            && !saved.finished,
                    "raw offset, frozen query range and digest are saved atomically");
        }
        String bytes = new String(serialize(saved), StandardCharsets.ISO_8859_1);
        require(
                !bytes.contains("crsr_synthetic-team-api-key")
                        && !bytes.contains("synthetic-event"),
                "saved state has no API key or event payload");

        Rows after = new Rows();
        Context done = new Context();
        boolean rejected = false;
        try (CursorReader reader = opened(config, done)) {
            reader.addSplits(List.of(saved));
            await(reader, after, done);
            require(
                    "resume".equals(mode) && after.values.size() == 1,
                    "only the suffix is published");
            exact(after.values.get(0), 32);
            terminal(config, reader.snapshotState(2).get(0));
        } catch (IOException error) {
            require(
                    mode.startsWith("changed")
                            && error.getMessage().contains("changed before replay"),
                    "a changed raw prefix, suffix or order invalidates the checkpoint");
            require(after.values.isEmpty(), "changed replay cannot publish a suffix");
            rejected = true;
        }
        require(rejected == mode.startsWith("changed"), "replay result matches probe mode");
    }

    private static Split initial(CursorConfig config) {
        return new Split(config.scope, END, FIRST, 1, 0, 0, null, null, false);
    }

    private static void exact(SeaTunnelRow row, int index) {
        long time = FIRST + index;
        String data =
                "{\"timestamp\":\""
                        + time
                        + "\",\"seq\":"
                        + index
                        + ",\"tag\":\"synthetic-event\"}";
        require(
                row.getArity() == 5
                        && row.getField(0) == null
                        && row.getField(1) == null
                        && Long.valueOf(time).equals(row.getField(2))
                        && row.getField(3) == null
                        && data.equals(row.getField(4)),
                "native timestamp, raw record and nullable identity are exact");
    }

    private static void zero(CursorConfig config, Map<String, Object> options) throws Exception {
        require(
                config.initialEnd(Instant.ofEpochMilli(END - 100)) == END - 100,
                "frozen job time caps an explicit future day");
        require(
                config.initialEnd(Instant.ofEpochMilli(END + 100)) == END,
                "explicit UTC day is inclusive");
        terminal(config, Split.finished(config.scope, END));
        Context idle = new Context();
        try (CursorReader reader = opened(config, idle)) {
            reader.handleNoMoreSplits();
            reader.pollNext(new Rows());
            require(
                    idle.done && reader.snapshotState(0).isEmpty(),
                    "unassigned noMore performs no I/O");
        }
        try (CursorReader reader = new CursorReader(config, new Context(), "fixture")) {
            reader.cancel();
            reader.open();
            reader.addSplits(List.of(initial(config)));
            Rows rows = new Rows();
            reader.pollNext(rows);
            require(rows.values.isEmpty(), "cancel before open is sticky");
        }
        Map<String, Object> changedOptions =
                Map.of(
                        "token",
                        "other-key",
                        "resource",
                        "daily_usage",
                        "page_size",
                        20,
                        "start_date",
                        "2023-12-31",
                        "end_date",
                        "2024-01-03",
                        "previous_watermark_ms",
                        FIRST + 2 * 86_400_000L);
        for (Map.Entry<String, Object> entry : changedOptions.entrySet()) {
            Map<String, Object> altered = new HashMap<>(options);
            altered.put(entry.getKey(), entry.getValue());
            reject(new CursorConfig(ReadonlyConfig.fromMap(altered)), initial(config));
        }
        String hash = "d".repeat(64);
        reject(config, new Split(config.scope, END + 1, FIRST, 1, 0, 0, null, null, false));
        reject(config, new Split(config.scope, END, FIRST + 1, 1, 0, 0, null, null, false));
        reject(config, new Split(config.scope, END, FIRST, 1, 32, 1, "bad", null, false));
        reject(config, new Split(config.scope, END, FIRST, 1, 32, 0, hash, null, false));
        reject(config, new Split(config.scope, END, FIRST, 1, 0, 0, null, 10L, false));
        reject(config, new Split(config.scope, END, FIRST, 1, 0, 0, null, null, true));
    }

    private static void terminal(CursorConfig config, Split split) throws Exception {
        Context done = new Context();
        Rows rows = new Rows();
        try (CursorReader reader = opened(config, done)) {
            reader.addSplits(List.of(roundTrip(split)));
            reader.pollNext(rows);
            require(
                    done.done && rows.values.isEmpty(),
                    "terminal restore has zero traffic and rows");
        }
    }

    private static void reject(CursorConfig config, Split split) {
        try (CursorReader reader = opened(config, new Context())) {
            reader.addSplits(List.of(split));
        } catch (IllegalArgumentException error) {
            require(
                    error.getMessage().contains("checkpoint"),
                    "bad checkpoint explains its scope or position");
            return;
        }
        throw new AssertionError("invalid checkpoint accepted");
    }

    private static CursorReader opened(CursorConfig config, Context context) {
        CursorReader reader = new CursorReader(config, context, "fixture");
        reader.open();
        return reader;
    }

    private static void await(CursorReader reader, Rows rows, Context done) throws Exception {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (!done.done && System.nanoTime() < until) {
            reader.pollNext(rows);
            Thread.sleep(5);
        }
        require(done.done, "bounded scan finishes");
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
     * Collects actual connector rows while providing the same checkpoint lock as an engine task.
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
