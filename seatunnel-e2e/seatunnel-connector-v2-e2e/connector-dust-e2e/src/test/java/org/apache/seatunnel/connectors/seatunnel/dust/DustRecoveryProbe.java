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
package org.apache.seatunnel.connectors.seatunnel.dust;

import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.event.EventListener;
import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceEvent;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.dust.DustSource.Split;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Checks serialized export positions in the packaged Dust reader.
 *
 * <p>These supplemental modes exercise exact 32/33 boundaries beside real Zeta savepoints.
 */
public final class DustRecoveryProbe {

    private static final String DATE = "2024-02-29";
    private static final long FIRST = LocalDate.parse(DATE).toEpochDay();
    private static final long END = LocalDate.parse("2024-03-01").toEpochDay();

    private DustRecoveryProbe() {}

    /**
     * Verifies the packaged reader at an exact checkpoint boundary.
     *
     * <p>The saved state contains a date, row offset and output digest without credentials or rows.
     */
    public static void main(String[] args) throws Exception {
        Map<String, Object> options = new HashMap<>();
        options.put("token", "fixture_key+/=");
        options.put("resource", "agents");
        options.put("workspace_id", "ws1");
        options.put("start_date", DATE);
        options.put("end_date", "2024-03-01");
        options.put("tls_trust_certificate", args[0]);
        options.put("max_attempts", 1);
        options.put("max_rows_per_export", 40);
        options.put("max_days", 2);
        DustConfig config = new DustConfig(ReadonlyConfig.fromMap(options));
        String mode = args[1];
        if ("zero".equals(mode)) {
            zero(config, options);
            return;
        }

        Rows before = new Rows();
        Split saved;
        try (DustReader reader = opened(config, new Context())) {
            require(reader.snapshotState(0).isEmpty(), "an unassigned reader has no state");
            reader.addSplits(List.of(initial(config)));
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (before.values.size() < 32 && until - System.nanoTime() > 0) {
                reader.pollNext(before);
                Thread.sleep(5L);
            }
            require(
                    before.values.size() == 32,
                    "the first raw chunk contains exactly 32 aggregate rows");
            for (int i = 0; i < 32; i++) {
                exact(before.values.get(i), i);
            }
            saved = roundTrip(reader.snapshotState(1).get(0));
            require(
                    saved.end == END
                            && saved.day == FIRST
                            && saved.raw == 32
                            && saved.digest != null
                            && !saved.finished,
                    "export date, raw offset and digest are checkpointed together");
        }
        String bytes = new String(serialize(saved), StandardCharsets.ISO_8859_1);
        require(
                !bytes.contains("probe Ω") && !bytes.contains("fixture_key+/="),
                "saved source state has no provider payload or key");

        Rows after = new Rows();
        Context done = new Context();
        boolean rejected = false;
        try (DustReader reader = opened(config, done)) {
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
                            && error.getMessage().contains("contents or order changed"),
                    "a changed prefix, suffix, length or order invalidates the checkpoint");
            require(after.values.isEmpty(), "changed replay cannot publish a suffix");
            rejected = true;
        }
        require(rejected == mode.startsWith("changed"), "replay result matches probe mode");
    }

    private static Split initial(DustConfig config) {
        return Split.initial(config.scope, END, FIRST);
    }

    private static void exact(SeaTunnelRow row, int index) {
        String id = "agent-" + index;
        String data = "{\"agentId\":\"" + id + "\",\"name\":\"probe Ω\",\"credits\":null}";
        require(
                row.getArity() == 3
                        && id.equals(row.getField(0))
                        && row.getField(1) == null
                        && data.equals(row.getField(2)),
                "exact aggregate ID, null date and JSON match");
    }

    private static void zero(DustConfig config, Map<String, Object> options) throws Exception {
        terminal(config, Split.finished(config.scope, END));
        Context idle = new Context();
        try (DustReader reader = opened(config, idle)) {
            reader.handleNoMoreSplits();
            reader.pollNext(new Rows());
            require(
                    idle.done && reader.snapshotState(0).isEmpty(),
                    "unassigned noMore performs no I/O");
        }
        try (DustReader reader = new DustReader(config, new Context(), "fixture")) {
            reader.cancel();
            reader.open();
            reader.addSplits(List.of(initial(config)));
            Rows rows = new Rows();
            reader.pollNext(rows);
            require(rows.values.isEmpty(), "cancel before open is sticky");
        }
        Instant beforeMidnight = Instant.parse("2024-03-01T23:59:59.999999Z");
        Instant atMidnight = Instant.parse("2024-03-02T00:00:00Z");
        require(config.initialEnd(beforeMidnight) == END, "explicit date has no clock dependency");
        Map<String, Object> implicitOptions = new HashMap<>(options);
        implicitOptions.remove("end_date");
        DustConfig implicit = new DustConfig(ReadonlyConfig.fromMap(implicitOptions));
        require(implicit.initialEnd(beforeMidnight) == FIRST, "yesterday includes the leap date");
        require(implicit.initialEnd(atMidnight) == END, "yesterday rolls over at midnight UTC");
        terminal(implicit, Split.finished(implicit.scope, FIRST));
        Map<String, Object> changedOptions =
                Map.of(
                        "resource",
                        "messages",
                        "token",
                        "another-key",
                        "workspace_id",
                        "ws2",
                        "region",
                        "eu",
                        "start_date",
                        "2024-02-28",
                        "end_date",
                        DATE);
        for (Map.Entry<String, Object> entry : changedOptions.entrySet()) {
            Map<String, Object> altered = new HashMap<>(options);
            altered.put(entry.getKey(), entry.getValue());
            altered.put("max_days", 3);
            reject(new DustConfig(ReadonlyConfig.fromMap(altered)), initial(config));
        }
        String digest = "d".repeat(64);
        reject(config, new Split(config.scope, END, END, 0, null, false));
        reject(config, new Split(config.scope, END, FIRST, 32, "bad", false));
        reject(config, new Split(config.scope, END + 1, FIRST, 0, null, false));
        reject(config, new Split(config.scope, END, FIRST - 1, 0, null, false));
        reject(config, new Split(config.scope, END, FIRST, 1, null, false));
        reject(config, new Split(config.scope, END, FIRST, 40, digest, false));
        reject(config, new Split(config.scope, END, FIRST, 0, null, true));
    }

    private static void terminal(DustConfig config, Split split) throws Exception {
        Context done = new Context();
        Rows rows = new Rows();
        try (DustReader reader = opened(config, done)) {
            reader.addSplits(List.of(roundTrip(split)));
            reader.pollNext(rows);
            require(
                    done.done && rows.values.isEmpty(),
                    "terminal restore has zero traffic and rows");
        }
    }

    private static void reject(DustConfig config, Split split) {
        try (DustReader reader = opened(config, new Context())) {
            reader.addSplits(List.of(split));
        } catch (IllegalArgumentException error) {
            require(
                    error.getMessage().contains("checkpoint"),
                    "bad checkpoint explains its scope or position");
            return;
        }
        throw new AssertionError("invalid checkpoint accepted");
    }

    private static DustReader opened(DustConfig config, Context context) {
        DustReader reader = new DustReader(config, context, "fixture");
        reader.open();
        return reader;
    }

    private static void await(DustReader reader, Rows rows, Context done) throws Exception {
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
     * Collects actual connector rows under the source checkpoint lock.
     *
     * <p>The probe can verify the locked publication prefix before snapshotting.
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
