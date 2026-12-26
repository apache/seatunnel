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
package org.apache.seatunnel.connectors.seatunnel.countercyclical;

import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.event.EventListener;
import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceEvent;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.countercyclical.CountercyclicalSource.Split;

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
 * Checks serialized page positions in the packaged Countercyclical reader.
 *
 * <p>These supplemental modes exercise exact 32/33 boundaries beside real Zeta savepoints.
 */
public final class CountercyclicalRecoveryProbe {
    private CountercyclicalRecoveryProbe() {}

    /**
     * Checks the exact saved raw position and full response digest.
     *
     * <p>The fixture exercises production HTTPS without including a credential or payload in state.
     */
    public static void main(String[] args) throws Exception {
        Map<String, Object> options = new HashMap<>();
        options.put("token", "synthetic-countercyclical-token:secret+/=");
        options.put("resource", "investments");
        options.put("tls_trust_certificate", args[0]);
        options.put("max_attempts", 1);
        options.put("page_size", 40);
        options.put("max_pages", 2);
        CountercyclicalConfig config = new CountercyclicalConfig(ReadonlyConfig.fromMap(options));
        String mode = args[1];
        if (mode.equals("zero")) {
            zero(config, options);
            return;
        }

        Rows before = new Rows();
        Split saved;
        try (CountercyclicalReader reader = opened(config, new Context())) {
            require(reader.snapshotState(0).isEmpty(), "an unassigned reader has no state");
            reader.addSplits(List.of(new Split(config.scope)));
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (before.values.size() < 32 && until - System.nanoTime() > 0) {
                reader.pollNext(before);
                Thread.sleep(5);
            }
            require(before.values.size() == 32, "one poll emits the exact bounded 32-row prefix");
            for (int i = 0; i < 32; i++) {
                exact(before.values.get(i), i + 1);
            }
            saved = roundTrip(reader.snapshotState(1).get(0));
            require(
                    saved.page == 1
                            && saved.rawOffset == 32
                            && saved.digest != null
                            && saved.recent.isEmpty()
                            && saved.previousIds.isEmpty(),
                    "accepted raw offset and full digest are saved together");
        }
        String bytes = new String(serialize(saved), StandardCharsets.ISO_8859_1);
        require(
                !bytes.contains("synthetic-countercyclical-token")
                        && !bytes.contains("synthetic-provider-record")
                        && !bytes.contains("asset-1"),
                "saved state contains no API key or provider data");

        Rows after = new Rows();
        Context done = new Context();
        boolean rejected = false;
        try (CountercyclicalReader reader = opened(config, done)) {
            reader.addSplits(List.of(saved));
            await(reader, after, done);
            require(
                    mode.equals("resume") && after.values.size() == 1,
                    "only one suffix row is published");
            exact(after.values.get(0), 33);
            terminal(config, reader.snapshotState(2).get(0));
        } catch (IOException error) {
            require(
                    mode.startsWith("changed")
                            && error.getMessage().contains("changed before replay"),
                    "changed data or raw order makes its saved offset invalid");
            require(after.values.isEmpty(), "a changed response emits no suffix");
            rejected = true;
        }
        require(rejected == mode.startsWith("changed"), "actual replay disposition matches mode");
    }

    private static void exact(SeaTunnelRow row, int index) {
        require(
                row.getArity() == 2
                        && ("asset-" + index).equals(row.getField(0))
                        && ("{\"id\":\"asset-"
                                        + index
                                        + "\",\"detail\":\"synthetic-provider-record\"}")
                                .equals(row.getField(1)),
                "identity, native payload and order are exact");
    }

    private static void zero(CountercyclicalConfig config, Map<String, Object> options)
            throws Exception {
        terminal(config, new Split(config.scope, 0, 0, null, List.of(), List.of(), true));
        Context idle = new Context();
        try (CountercyclicalReader reader = opened(config, idle)) {
            reader.handleNoMoreSplits();
            reader.pollNext(new Rows());
            require(
                    idle.done && reader.snapshotState(0).isEmpty(),
                    "unassigned noMore produces no requests");
        }
        try (CountercyclicalReader reader =
                new CountercyclicalReader(config, new Context(), "fixture")) {
            reader.cancel();
            reader.open();
            reader.addSplits(List.of(new Split(config.scope)));
            Rows rows = new Rows();
            reader.pollNext(rows);
            require(rows.values.isEmpty(), "cancel before open is sticky");
        }

        Map<String, Object> revisions =
                Map.of("token", "other-key", "resource", "memos", "page_size", 20, "max_pages", 3);
        for (Map.Entry<String, Object> revision : revisions.entrySet()) {
            Map<String, Object> changed = new HashMap<>(options);
            changed.put(revision.getKey(), revision.getValue());
            reject(
                    new CountercyclicalConfig(ReadonlyConfig.fromMap(changed)),
                    new Split(config.scope));
        }
        String digest = "d".repeat(64);
        reject(config, new Split(config.scope, 1, -1, digest, List.of(), List.of(), false));
        reject(config, new Split(config.scope, 1, 32, null, List.of(), List.of(), false));
        reject(config, new Split(config.scope, 1, 32, "bad", List.of(), List.of(), false));
        reject(config, new Split(config.scope, 2, 0, null, List.of(), List.of(), false));
        reject(
                config,
                new Split(
                        config.scope, 2, 0, null, List.of(digest), List.of(digest, digest), false));
        reject(
                config,
                new Split(config.scope, 4, 0, null, List.of(digest), List.of(digest), false));
        reject(config, new Split(config.scope, 1, 0, null, List.of(), List.of(), true));
    }

    private static void terminal(CountercyclicalConfig config, Split split) throws Exception {
        Context done = new Context();
        Rows rows = new Rows();
        try (CountercyclicalReader reader = opened(config, done)) {
            reader.addSplits(List.of(roundTrip(split)));
            reader.pollNext(rows);
            require(
                    done.done && rows.values.isEmpty(),
                    "terminal restore has zero traffic and rows");
        }
    }

    private static void reject(CountercyclicalConfig config, Split split) {
        try (CountercyclicalReader reader = opened(config, new Context())) {
            reader.addSplits(List.of(split));
        } catch (IllegalArgumentException error) {
            require(
                    error.getMessage().contains("checkpoint"),
                    "bad checkpoint explains its scope or position");
            return;
        }
        throw new AssertionError("invalid checkpoint accepted");
    }

    private static CountercyclicalReader opened(CountercyclicalConfig config, Context context) {
        CountercyclicalReader reader = new CountercyclicalReader(config, context, "fixture");
        reader.open();
        return reader;
    }

    private static void await(CountercyclicalReader reader, Rows rows, Context done)
            throws Exception {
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
