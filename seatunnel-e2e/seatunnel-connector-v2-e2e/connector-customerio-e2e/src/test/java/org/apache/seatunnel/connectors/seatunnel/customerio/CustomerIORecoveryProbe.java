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
package org.apache.seatunnel.connectors.seatunnel.customerio;

import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.event.EventListener;
import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceEvent;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.customerio.CustomerIOSource.Position;
import org.apache.seatunnel.connectors.seatunnel.customerio.CustomerIOSource.Split;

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
 * Checks serialized page positions in the packaged CustomerIO reader.
 *
 * <p>These supplemental modes exercise exact 32/33 boundaries beside real Zeta savepoints.
 */
public final class CustomerIORecoveryProbe {
    private static final long FIRST = 1_704_067_200L;
    private static final long END = FIRST + 2 * 86_400L - 1;

    private CustomerIORecoveryProbe() {}

    /**
     * Verifies the packaged reader at an exact checkpoint boundary.
     *
     * <p>The saved state contains a frozen query range and digest without credentials or rows.
     */
    public static void main(String[] args) throws Exception {
        Map<String, Object> options = new HashMap<>();
        options.put("token", "synthetic-app-bearer-key+/=");
        options.put("resource", "segment_memberships");
        options.put("start_date", "2024-01-01T00:00:00Z");
        options.put("end_date", "2024-01-02T23:59:59Z");
        options.put("tls_trust_certificate", args[0]);
        options.put("max_attempts", 1);
        options.put("page_size", 100);
        options.put("max_pages", 2);
        CustomerIOSourceConfig config = new CustomerIOSourceConfig(ReadonlyConfig.fromMap(options));
        String mode = args[1];
        if ("zero".equals(mode)) {
            zero(config, options);
            return;
        }

        Rows before = new Rows();
        Split saved;
        try (CustomerIOReader reader = opened(config, new Context())) {
            require(reader.snapshotState(0).isEmpty(), "an unassigned reader has no state");
            try {
                reader.addSplits(List.of(initial(config), initial(config)));
                throw new AssertionError("multiple report splits must be rejected");
            } catch (IllegalArgumentException expected) {
                require(
                        expected.getMessage().contains("expected one report split"),
                        "split count error");
            }
            reader.addSplits(List.of(initial(config)));
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (before.values.size() < 32 && until - System.nanoTime() > 0) {
                reader.pollNext(before);
                Thread.sleep(5L);
            }
            require(before.values.size() == 32, "one poll emits exactly 32 membership records");
            for (int i = 0; i < 32; i++) {
                exact(before.values.get(i), i);
            }
            saved = roundTrip(reader.snapshotState(1).get(0));
            require(
                    saved.window == 0
                            && saved.inventory.raw == 0
                            && saved.inventory.digest != null
                            && saved.requests == 2
                            && saved.leaf.raw == 32
                            && saved.leaf.digest != null
                            && !saved.finished,
                    "raw offset, frozen query range and digest are saved atomically");
        }
        String bytes = new String(serialize(saved), StandardCharsets.ISO_8859_1);
        require(
                !bytes.contains("synthetic-app-bearer-key") && !bytes.contains("stable"),
                "saved state has no API key or event payload");

        Rows after = new Rows();
        Context done = new Context();
        boolean rejected = false;
        try (CustomerIOReader reader = opened(config, done)) {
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
                            && error.getMessage().contains("contents or continuation changed"),
                    "a changed raw prefix, suffix or order invalidates the checkpoint");
            require(after.values.isEmpty(), "changed replay cannot publish a suffix");
            rejected = true;
        }
        require(rejected == mode.startsWith("changed"), "replay result matches probe mode");
    }

    private static Split initial(CustomerIOSourceConfig config) {
        return new Split(
                config.scope, END, config.first, 0, 0, Position.first(), Position.first(), false);
    }

    private static void exact(SeaTunnelRow row, int index) {
        String data =
                "{\"id\":"
                        + index
                        + ",\"value\":\"stable\",\"updated\":"
                        + (FIRST + index)
                        + ",\"cio_id\":\"u"
                        + index
                        + "\"}";
        require(
                row.getArity() == 4
                        && ("u" + index).equals(row.getField(0))
                        && "4".equals(row.getField(1))
                        && row.getField(2) == null
                        && data.equals(row.getField(3)),
                "native key, parent and raw record are exact");
    }

    private static void zero(CustomerIOSourceConfig config, Map<String, Object> options)
            throws Exception {
        require(
                config.end(Instant.ofEpochSecond(END - 100)) == END - 100,
                "nondated resource freezes the supplied job time");
        terminal(config, Split.finished(config.scope, END));
        verifyCredentialScope(new HashMap<>(options));
        Context idle = new Context();
        try (CustomerIOReader reader = opened(config, idle)) {
            reader.handleNoMoreSplits();
            reader.pollNext(new Rows());
            require(
                    idle.done && reader.snapshotState(0).isEmpty(),
                    "unassigned noMore performs no I/O");
        }
        try (CustomerIOReader reader = new CustomerIOReader(config, new Context(), "fixture")) {
            reader.cancel();
            reader.open();
            reader.addSplits(List.of(initial(config)));
            Rows rows = new Rows();
            reader.pollNext(rows);
            require(rows.values.isEmpty(), "cancel before open is sticky");
        }
        Map<String, Object> changed = Map.of("region", "EU", "page_size", 20, "max_pages", 20);
        for (Map.Entry<String, Object> entry : changed.entrySet()) {
            Map<String, Object> altered = new HashMap<>(options);
            altered.put(entry.getKey(), entry.getValue());
            reject(new CustomerIOSourceConfig(ReadonlyConfig.fromMap(altered)), initial(config));
        }
        Position invalid = new Position(null, 0, 32, "invalid", null, List.of());
        reject(config, new Split(config.scope, END, 0, 1, 0, Position.first(), invalid, false));
        reject(
                config,
                new Split(config.scope, END, 1, 0, 0, Position.first(), Position.first(), false));
        reject(
                config,
                new Split(config.scope, END, 0, 1, 1, Position.first(), Position.first(), false));
    }

    /**
     * At a message window boundary both page digests are empty. The saved scope alone must reject a
     * different workspace key before a request or a terminal completion can occur.
     */
    private static void verifyCredentialScope(Map<String, Object> options) throws Exception {
        options.put("resource", "messages");
        options.put("end_date", "2024-01-31T00:00:00Z");
        CustomerIOSourceConfig original =
                new CustomerIOSourceConfig(ReadonlyConfig.fromMap(options));
        long boundary = FIRST + CustomerIOSourceConfig.WINDOW;
        Split next =
                roundTrip(
                        new Split(
                                original.scope,
                                boundary,
                                boundary,
                                1,
                                0,
                                Position.first(),
                                Position.first(),
                                false));
        Split finished = roundTrip(Split.finished(original.scope, boundary));
        CustomerIOSourceConfig same = new CustomerIOSourceConfig(ReadonlyConfig.fromMap(options));
        try (CustomerIOReader reader = opened(same, new Context())) {
            reader.addSplits(List.of(next));
            require(
                    reader.snapshotState(1).get(0).window == boundary,
                    "the same credential retains the next window");
        }
        terminal(same, finished);
        // The unmerged draft encoded these traversal fields without a credential.
        String unbound =
                CustomerIOJson.hash(
                        "api.customer.io",
                        "messages",
                        "100",
                        "2",
                        Long.toString(FIRST),
                        Long.toString(boundary),
                        "");
        reject(same, roundTrip(Split.finished(unbound, boundary)));
        options.put("token", "different-workspace-key");
        CustomerIOSourceConfig changed =
                new CustomerIOSourceConfig(ReadonlyConfig.fromMap(options));
        reject(changed, next);
        reject(changed, finished);
    }

    private static void terminal(CustomerIOSourceConfig config, Split split) throws Exception {
        Context done = new Context();
        Rows rows = new Rows();
        try (CustomerIOReader reader = opened(config, done)) {
            reader.addSplits(List.of(roundTrip(split)));
            reader.pollNext(rows);
            require(
                    done.done && rows.values.isEmpty(),
                    "terminal restore has zero traffic and rows");
        }
    }

    private static void reject(CustomerIOSourceConfig config, Split split) {
        try (CustomerIOReader reader = opened(config, new Context())) {
            reader.addSplits(List.of(split));
        } catch (IllegalArgumentException error) {
            require(
                    error.getMessage().contains("checkpoint"),
                    "bad checkpoint explains its scope or position");
            return;
        }
        throw new AssertionError("invalid checkpoint accepted");
    }

    private static CustomerIOReader opened(CustomerIOSourceConfig config, Context context) {
        CustomerIOReader reader = new CustomerIOReader(config, context, "fixture");
        reader.open();
        return reader;
    }

    private static void await(CustomerIOReader reader, Rows rows, Context done) throws Exception {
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
