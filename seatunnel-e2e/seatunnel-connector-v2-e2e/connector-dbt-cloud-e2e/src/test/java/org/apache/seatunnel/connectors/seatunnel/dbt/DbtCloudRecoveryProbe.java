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
package org.apache.seatunnel.connectors.seatunnel.dbt;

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
 * Exercises serialized dbt Cloud page recovery with the packaged source reader.
 *
 * <p>The independent HTTPS peer provides each page and records the exact native requests.
 */
public final class DbtCloudRecoveryProbe {
    private DbtCloudRecoveryProbe() {}

    /**
     * Verifies the saved 32-row prefix, changed-page rejection and empty reader lifecycle.
     *
     * <p>Credentials and provider payloads stay outside the serialized reader position.
     */
    public static void main(String[] args) throws Exception {
        String mode = args[1];
        Map<String, Object> supplied = new HashMap<>();
        supplied.put("token", "synthetic-dbt-cloud-token+/=");
        supplied.put("endpoint", "https://dbt-cloud-fixture.invalid");
        supplied.put("account_id", "1234567890123456789");
        supplied.put("resources", List.of("runs"));
        supplied.put("trust_certificate", args[0]);
        supplied.put("max_attempts", 1);
        supplied.put("min_request_interval_ms", 0);
        DbtCloudConfig config = new DbtCloudConfig(ReadonlyConfig.fromMap(supplied));
        if (mode.equals("zero")) {
            zero(config, supplied);
            return;
        }
        Rows before = new Rows();
        DbtCloudSplit saved;
        try (DbtCloudReader reader = opened(config, new Context())) {
            require(reader.snapshotState(0L).isEmpty(), "unassigned checkpoint is empty");
            reader.addSplits(List.of(DbtCloudSplit.first(config)));
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (before.values.size() < 32 && System.nanoTime() - deadline < 0) {
                reader.pollNext(before);
                Thread.sleep(5L);
            }
            require(before.values.size() == 32, "one output chunk contains exactly 32 rows");
            for (int i = 0; i < 32; i++) {
                exact(before.values.get(i), i + 1);
            }
            saved = roundTrip(reader.snapshotState(1L).get(0));
            require(
                    saved.published == 32
                            && saved.fingerprint != null
                            && saved.resourceIndex == 0
                            && saved.offset == 0
                            && saved.total == -1
                            && saved.requests == 0,
                    "checkpoint retains logical page and committed row ordinal");
        }
        String encoded = new String(serialize(saved), StandardCharsets.ISO_8859_1);
        require(
                !encoded.contains("synthetic-dbt-cloud-token")
                        && !encoded.contains("fixture")
                        && !encoded.contains("123456789012345678.12345678900"),
                "checkpoint stores neither credentials nor provider records");
        Rows suffix = new Rows();
        Context done = new Context();
        boolean changed = mode.startsWith("changed-");
        try (DbtCloudReader reader = opened(config, done)) {
            reader.addSplits(List.of(saved));
            await(reader, suffix, done);
            require(!changed && suffix.values.size() == 1, "recovery emits only the remaining row");
            exact(suffix.values.get(0), 33);
            DbtCloudSplit terminal = reader.snapshotState(2L).get(0);
            require(
                    terminal.terminal(config) && terminal.requests == 1,
                    "page budget charges once");
            terminal(config, terminal);
        } catch (DbtCloudReadException failure) {
            require(
                    changed && failure.getMessage().contains("replayed dbt Cloud page has changed"),
                    "changed source page is rejected");
            require(suffix.values.isEmpty(), "changed pages emit no suffix");
            return;
        }
        require(!changed, "provider drift must fail before publication");
    }

    private static void exact(SeaTunnelRow row, int expectedId) {
        require(
                "runs".equals(row.getField(0))
                        && Integer.toString(expectedId).equals(row.getField(1))
                        && "1234567890123456789".equals(row.getField(2))
                        && row.getField(3).toString().contains("123456789012345678.12345678900"),
                "native ID, account and exact JSON decimal must agree");
    }

    private static void zero(DbtCloudConfig config, Map<String, Object> supplied) throws Exception {
        Context idle = new Context();
        Rows rows = new Rows();
        try (DbtCloudReader reader = opened(config, idle)) {
            reader.handleNoMoreSplits();
            reader.pollNext(rows);
            require(
                    idle.done && rows.values.isEmpty() && reader.snapshotState(0L).isEmpty(),
                    "an unassigned terminal reader makes no provider request");
        }
        try (DbtCloudReader reader = new DbtCloudReader(new Context(), config, "records")) {
            reader.cancel();
            reader.open();
            reader.addSplits(List.of(DbtCloudSplit.first(config)));
            reader.pollNext(rows);
            require(rows.values.isEmpty(), "cancel before assignment remains sticky");
        }
        Map<String, Object> changes =
                Map.of(
                        "token",
                        "different-synthetic-secret",
                        "page_size",
                        50,
                        "resources",
                        List.of("projects"),
                        "account_id",
                        "1",
                        "endpoint",
                        "https://different.invalid");
        for (Map.Entry<String, Object> change : changes.entrySet()) {
            Map<String, Object> options = new HashMap<>(supplied);
            options.put(change.getKey(), change.getValue());
            rejected(
                    new DbtCloudConfig(ReadonlyConfig.fromMap(options)),
                    DbtCloudSplit.first(config));
        }
    }

    private static void rejected(DbtCloudConfig config, DbtCloudSplit split) throws Exception {
        try (DbtCloudReader reader = opened(config, new Context())) {
            reader.addSplits(List.of(roundTrip(split)));
        } catch (IllegalArgumentException invalid) {
            require(
                    invalid.getMessage().contains("checkpoint"),
                    "scope error identifies checkpoint");
            return;
        }
        throw new AssertionError("incompatible checkpoint accepted");
    }

    private static void terminal(DbtCloudConfig config, DbtCloudSplit split) throws Exception {
        Context context = new Context();
        Rows rows = new Rows();
        try (DbtCloudReader reader = opened(config, context)) {
            reader.addSplits(List.of(roundTrip(split)));
            reader.pollNext(rows);
            require(
                    context.done && rows.values.isEmpty(),
                    "terminal state restores without another provider request");
        }
    }

    private static DbtCloudReader opened(DbtCloudConfig config, Context context) throws Exception {
        DbtCloudReader reader = new DbtCloudReader(context, config, "records");
        reader.open();
        return reader;
    }

    private static void await(DbtCloudReader reader, Rows rows, Context context) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (!context.done && System.nanoTime() < deadline) {
            reader.pollNext(rows);
            Thread.sleep(5);
        }
        require(context.done, "bounded reader completes");
    }

    private static DbtCloudSplit roundTrip(DbtCloudSplit split) throws Exception {
        try (ObjectInputStream input =
                new ObjectInputStream(new ByteArrayInputStream(serialize(split)))) {
            return (DbtCloudSplit) input.readObject();
        }
    }

    private static byte[] serialize(DbtCloudSplit split) throws Exception {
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
