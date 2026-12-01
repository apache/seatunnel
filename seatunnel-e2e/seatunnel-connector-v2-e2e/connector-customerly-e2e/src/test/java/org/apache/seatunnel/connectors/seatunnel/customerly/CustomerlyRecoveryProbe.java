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
package org.apache.seatunnel.connectors.seatunnel.customerly;

import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.event.EventListener;
import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceEvent;
import org.apache.seatunnel.api.source.SourceReader;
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
 * Exercises packaged Customerly restore state independently of engine savepoint setup.
 *
 * <p>The network oracle belongs to the separate HTTPS peer. This probe observes the actual reader
 * and serializes its checkpoint without constructing any nested provider state.
 */
public final class CustomerlyRecoveryProbe {
    private CustomerlyRecoveryProbe() {}

    /**
     * Restores the thirty-third detail or verifies that a changed discovery page is rejected.
     *
     * <p>The fixture supplies all profiles independently of the production source.
     */
    public static void main(String[] args) throws Exception {
        Map<String, Object> supplied = new HashMap<>();
        supplied.put("token", "synthetic-customerly-token+/=");
        supplied.put("endpoint", "https://customerly.test");
        supplied.put("resources", List.of("users"));
        supplied.put("trust_certificate", args[0]);
        supplied.put("max_attempts", 1);
        supplied.put("min_request_interval_ms", 0);
        supplied.put("request_timeout_ms", 20000);
        CustomerlySourceOptions config =
                new CustomerlySourceOptions(ReadonlyConfig.fromMap(supplied));
        if ("zero".equals(args[1])) {
            zero(config, supplied);
            return;
        }
        Rows before = new Rows();
        CustomerlySplit saved;
        try (CustomerlyReader reader = opened(config, new Context())) {
            require(reader.snapshotState(0L).isEmpty(), "unassigned reader has no split");
            reader.addSplits(List.of(CustomerlySplit.first(config)));
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            while (before.values.size() < 32 && System.nanoTime() < deadline) {
                reader.pollNext(before);
                Thread.sleep(5L);
            }
            require(
                    before.values.size() == 32,
                    "committed prefix contains 32 fully hydrated contacts");
            saved = roundTrip(reader.snapshotState(1L).get(0));
            require(
                    saved.resourceIndex == 0
                            && saved.cursor == 0L
                            && saved.detailIndex == 32
                            && saved.requests == 33
                            && saved.pageFingerprint != null,
                    "detail ordinal and logical request budget survive serialization");
        }
        String serialized = new String(serialize(saved), StandardCharsets.ISO_8859_1);
        require(
                !serialized.contains("synthetic-customerly-token")
                        && !serialized.contains("123456789012345678")
                        && !serialized.contains("2024-02-29"),
                "checkpoint stores neither tokens nor provider rows");

        Rows after = new Rows();
        Context done = new Context();
        boolean changed = "changed".equals(args[1]);
        try (CustomerlyReader reader = opened(config, done)) {
            reader.addSplits(List.of(saved));
            await(reader, after, done);
            require(!changed && after.values.size() == 1, "exactly one detail remains");
            SeaTunnelRow row = after.values.get(0);
            require(
                    "users".equals(row.getField(0))
                            && "33".equals(row.getField(1))
                            && "2024-02-29 12:34:57".equals(row.getField(2))
                            && row.getField(3)
                                    .toString()
                                    .contains("123456789012345678.12345678900"),
                    "native suffix, timestamp and precise payload survive recovery");
            CustomerlySplit terminal = reader.snapshotState(2L).get(0);
            require(
                    terminal.requests == 34 && terminal.terminal(config),
                    "list replay does not count a second logical request");
            terminal(config, terminal);
        } catch (CustomerlyReadException invalid) {
            require(
                    changed && invalid.getMessage().contains("replayed contacts page has changed"),
                    "changed worklist fails before detail publication");
            require(after.values.isEmpty(), "changed lists publish no suffix");
            return;
        }
        require(!changed, "changed list must fail");
    }

    private static void zero(CustomerlySourceOptions config, Map<String, Object> supplied)
            throws Exception {
        Context idle = new Context();
        try (CustomerlyReader reader = opened(config, idle)) {
            reader.handleNoMoreSplits();
            Rows rows = new Rows();
            reader.pollNext(rows);
            require(
                    idle.done && rows.values.isEmpty() && reader.snapshotState(0L).isEmpty(),
                    "empty reader completes with no network");
        }
        try (CustomerlyReader reader = new CustomerlyReader(new Context(), config, "contacts")) {
            reader.cancel();
            reader.open();
            reader.addSplits(List.of(CustomerlySplit.first(config)));
            Rows rows = new Rows();
            reader.pollNext(rows);
            require(rows.values.isEmpty(), "cancellation before assignment is sticky");
        }
        Map<String, Object> changes =
                Map.of(
                        "token",
                        "different-secret",
                        "page_size",
                        25,
                        "resources",
                        List.of("leads"),
                        "start_datetime",
                        "2024-01-01 00:00:00",
                        "endpoint",
                        "https://unrelated.invalid");
        for (Map.Entry<String, Object> change : changes.entrySet()) {
            Map<String, Object> options = new HashMap<>(supplied);
            options.put(change.getKey(), change.getValue());
            rejected(
                    new CustomerlySourceOptions(ReadonlyConfig.fromMap(options)),
                    CustomerlySplit.first(config));
        }
    }

    private static void rejected(CustomerlySourceOptions config, CustomerlySplit split)
            throws Exception {
        try (CustomerlyReader reader = opened(config, new Context())) {
            reader.addSplits(List.of(roundTrip(split)));
        } catch (IllegalArgumentException invalid) {
            require(
                    invalid.getMessage().contains("checkpoint"),
                    "scope error identifies checkpoint");
            return;
        }
        throw new AssertionError("incompatible checkpoint accepted");
    }

    private static void terminal(CustomerlySourceOptions config, CustomerlySplit split)
            throws Exception {
        Context context = new Context();
        Rows rows = new Rows();
        try (CustomerlyReader reader = opened(config, context)) {
            reader.addSplits(List.of(roundTrip(split)));
            reader.pollNext(rows);
            require(
                    context.done && rows.values.isEmpty(),
                    "terminal state restores without another provider request");
        }
    }

    private static CustomerlyReader opened(CustomerlySourceOptions config, Context context)
            throws Exception {
        CustomerlyReader reader = new CustomerlyReader(context, config, "contacts");
        reader.open();
        return reader;
    }

    private static void await(CustomerlyReader reader, Rows rows, Context context)
            throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (!context.done && System.nanoTime() < deadline) {
            reader.pollNext(rows);
            Thread.sleep(5);
        }
        require(context.done, "bounded reader completes");
    }

    private static CustomerlySplit roundTrip(CustomerlySplit split) throws Exception {
        try (ObjectInputStream input =
                new ObjectInputStream(new ByteArrayInputStream(serialize(split)))) {
            return (CustomerlySplit) input.readObject();
        }
    }

    private static byte[] serialize(CustomerlySplit split) throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (ObjectOutputStream output = new ObjectOutputStream(bytes)) {
            output.writeObject(split);
        }
        return bytes.toByteArray();
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError(message);
        }
    }

    /**
     * Collects actual rows only while their supplied checkpoint lock is held.
     *
     * <p>The probe neither reimplements pagination nor alters the reader's checkpoint state.
     */
    private static final class Rows implements Collector<SeaTunnelRow> {
        private final Object lock = new Object();
        private final List<SeaTunnelRow> values = new ArrayList<>();

        @Override
        public void collect(SeaTunnelRow row) {
            require(Thread.holdsLock(lock), "rows must be atomic with checkpoint collection");
            values.add(row);
        }

        @Override
        public Object getCheckpointLock() {
            return lock;
        }
    }

    /**
     * Records EOF callbacks from the actual packaged reader.
     *
     * <p>No metrics, source events or assignments are simulated by the completion flag.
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
