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
package org.apache.seatunnel.connectors.seatunnel.easypromos;

import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.event.EventListener;
import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceEvent;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.easypromos.EasypromosSource.Position;
import org.apache.seatunnel.connectors.seatunnel.easypromos.EasypromosSource.Split;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Checks serialized promotion and result positions in the packaged Easypromos reader.
 *
 * <p>These supplemental modes exercise exact 32/33 boundaries beside real Zeta savepoints.
 */
public final class EasypromosRecoveryProbe {

    private EasypromosRecoveryProbe() {}

    /**
     * Checks precise child recovery after the first 32 rows of a validated page.
     *
     * <p>The packaged reader must verify its original parent and complete result before emitting
     * the suffix.
     */
    public static void main(String[] args) throws Exception {
        Map<String, Object> options = new HashMap<>();
        options.put("token", "fixture_key+/=");
        options.put("resource", "users");
        options.put("tls_trust_certificate", args[0]);
        options.put("max_attempts", 1);
        options.put("max_pages", 4);
        EasypromosConfig config = new EasypromosConfig(ReadonlyConfig.fromMap(options));
        String mode = args[1];
        if ("zero".equals(mode)) {
            zero(config, options);
            return;
        }

        Rows before = new Rows();
        Split saved;
        try (EasypromosReader reader = opened(config, new Context())) {
            require(reader.snapshotState(0).isEmpty(), "an unassigned reader has no saved state");
            reader.addSplits(List.of(Split.initial(config.scope)));
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (before.values.size() < 32 && until - System.nanoTime() > 0) {
                reader.pollNext(before);
                Thread.sleep(5L);
            }
            require(before.values.size() == 32, "one partial batch contains exactly 32 rows");
            for (int i = 0; i < 32; i++) {
                exact(before.values.get(i), i);
            }
            saved = roundTrip(reader.snapshotState(1).get(0));
            require(
                    saved.pages == 3
                            && saved.root.cursor() == 0
                            && saved.root.offset == 1
                            && saved.root.digest != null
                            && saved.child.cursor() == 0
                            && saved.child.digest != null
                            && saved.child.offset == 32,
                    "saved root child index and row offset are bound to their validated digests");
        }
        String bytes = new String(serialize(saved), StandardCharsets.ISO_8859_1);
        require(
                !bytes.contains("checkpoint payload") && !bytes.contains("fixture_key+/="),
                "checkpoint omits provider rows and access token");

        Rows after = new Rows();
        Context done = new Context();
        boolean rejected = false;
        try (EasypromosReader reader = opened(config, done)) {
            reader.addSplits(List.of(saved));
            await(reader, after, done);
            require(
                    "resume".equals(mode) && after.values.size() == 1,
                    "only the suffix is emitted");
            exact(after.values.get(0), 32);
            Split terminal = reader.snapshotState(2).get(0);
            require(
                    terminal.pages == 4 && terminal.root == null && terminal.child == null,
                    "parent and partial child verification do not charge accepted pages twice");
            terminal(config, terminal);
        } catch (IOException error) {
            require(
                    mode.startsWith("changed")
                            && error.getMessage()
                                    .contains(
                                            mode.startsWith("changed-parent")
                                                    ? "promotion order or cursor changed"
                                                    : "collection contents or cursor changed"),
                    "the correct parent or child replay comparison rejects changes");
            require(after.values.isEmpty(), "a changed replay cannot emit its suffix");
            rejected = true;
        }
        require(rejected == mode.startsWith("changed"), "the replay result matches the scenario");
    }

    private static void exact(SeaTunnelRow row, int index) {
        String id = Integer.toString(1000 + index);
        String data =
                "{\"id\":"
                        + id
                        + ",\"promotion_id\":202,\"email\":null,"
                        + "\"meta_data\":{\"label\":\"checkpoint payload Ω\"}}";
        require(
                row.getArity() == 3
                        && id.equals(row.getField(0))
                        && "202".equals(row.getField(1))
                        && data.equals(row.getField(2)),
                "exact native user, promotion and payload are preserved");
    }

    private static void zero(EasypromosConfig config, Map<String, Object> options)
            throws Exception {
        terminal(config, new Split(config.scope, 1, null, null));
        Context idle = new Context();
        try (EasypromosReader reader = opened(config, idle)) {
            reader.handleNoMoreSplits();
            reader.pollNext(new Rows());
            require(
                    idle.done && reader.snapshotState(0).isEmpty(),
                    "unassigned EOF makes no calls");
        }
        try (EasypromosReader reader = new EasypromosReader(config, new Context(), "fixture")) {
            reader.cancel();
            reader.open();
            reader.addSplits(List.of(Split.initial(config.scope)));
            Rows rows = new Rows();
            reader.pollNext(rows);
            require(rows.values.isEmpty(), "cancel before open is sticky");
        }
        for (Map.Entry<String, Object> entry :
                Map.<String, Object>of("resource", "prizes", "token", "different-key").entrySet()) {
            Map<String, Object> modified = new HashMap<>(options);
            modified.put(entry.getKey(), entry.getValue());
            reject(
                    new EasypromosConfig(ReadonlyConfig.fromMap(modified)),
                    Split.initial(config.scope));
        }
        String digest = "d".repeat(64);
        reject(config, new Split(config.scope, 0, null, null));
        reject(config, new Split(config.scope, 2, Position.first(), Position.first()));
        reject(config, new Split(config.scope, 2, Position.first().at(0, digest), null));
        reject(config, new Split(config.scope, 1, new Position(List.of(0, 7, 7), 0, null), null));
        reject(
                config,
                new Split(
                        config.scope,
                        3,
                        Position.first().at(1, digest),
                        Position.first().at(100, digest)));
        reject(config, new Split(config.scope, 5, Position.first(), null));
    }

    private static void terminal(EasypromosConfig config, Split split) throws Exception {
        Context done = new Context();
        Rows rows = new Rows();
        try (EasypromosReader reader = opened(config, done)) {
            reader.addSplits(List.of(roundTrip(split)));
            reader.pollNext(rows);
            require(
                    done.done && rows.values.isEmpty(),
                    "terminal restore has zero traffic and rows");
        }
    }

    private static void reject(EasypromosConfig config, Split split) {
        try (EasypromosReader reader = opened(config, new Context())) {
            reader.addSplits(List.of(split));
        } catch (IllegalArgumentException error) {
            require(
                    error.getMessage().contains("checkpoint"),
                    "bad checkpoint explains its scope or position");
            return;
        }
        throw new AssertionError("invalid checkpoint accepted");
    }

    private static EasypromosReader opened(EasypromosConfig config, Context context) {
        EasypromosReader reader = new EasypromosReader(config, context, "fixture");
        reader.open();
        return reader;
    }

    private static void await(EasypromosReader reader, Rows rows, Context done) throws Exception {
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
