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
package org.apache.seatunnel.connectors.seatunnel.commercetools;

import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.event.EventListener;
import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceEvent;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.commercetools.CommercetoolsSource.Split;
import org.apache.seatunnel.connectors.seatunnel.commercetools.CommercetoolsSource.State;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * Verifies serialized partial pages, frozen query bounds and coordinator recovery in packaged code.
 *
 * <p>Supplemental container modes share the independent peer with actual Zeta savepoint scenarios.
 */
public final class CommercetoolsRecoveryProbe {
    private static final Instant UPPER = Instant.parse("2025-01-31T00:00:00Z");
    private static final Clock INITIAL = Clock.fixed(UPPER, ZoneOffset.UTC);
    private static final Clock LATER =
            Clock.fixed(Instant.parse("2026-11-28T12:00:00Z"), ZoneOffset.UTC);

    private CommercetoolsRecoveryProbe() {}

    /**
     * Reads a 32-row prefix and restores the remaining native row with newly acquired OAuth.
     *
     * <p>No serialized state contains credentials, token values or raw response bodies.
     */
    public static void main(String[] args) throws Exception {
        String mode = args[1];
        Map<String, Object> options = new HashMap<>();
        options.put("region", "europe-west1.gcp");
        options.put("resource", "orders");
        options.put("project_key", "test-project");
        options.put("client_id", "synthetic-client-id");
        options.put("client_secret", "synthetic-client-secret+/=");
        options.put("start_date", "2025-01-01T00:00:00Z");
        options.put("max_attempts", 1);
        options.put("page_size", 50);
        options.put("tls_trust_certificate", args[0]);
        if (!mode.equals("frozen")) options.put("end_date", UPPER.toString());
        CommercetoolsConfig config = new CommercetoolsConfig(ReadonlyConfig.fromMap(options));
        if (mode.equals("zero")) {
            zero(config, options);
            return;
        }
        Rows before = new Rows();
        Split saved;
        try (CommercetoolsReader reader = opened(config, new Context(), INITIAL)) {
            require(reader.snapshotState(0).isEmpty(), "unassigned snapshot is empty");
            reader.addSplits(List.of(new Split(config.scope)));
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (before.values.size() < 32 && System.nanoTime() < deadline) {
                reader.pollNext(before);
                Thread.sleep(5);
            }
            require(
                    before.values.size() == 32,
                    "checkpoint occurs exactly after 32 of 33 raw records");
            for (int i = 0; i < 32; i++) exact(before.values.get(i), i);
            saved = roundTrip(reader.snapshotState(1).get(0));
            require(
                    saved.upper.equals(UPPER)
                            && saved.pages == 1
                            && saved.afterId == null
                            && saved.rawOffset == 32
                            && saved.pageDigest != null
                            && !saved.finished,
                    "pending page has its original cursor and frozen upper bound");
        }
        String encoded = new String(serialize(saved), StandardCharsets.ISO_8859_1);
        require(
                !encoded.contains("synthetic-client-secret")
                        && !encoded.contains("synthetic-commercetools-token")
                        && !encoded.contains("synthetic-response-record"),
                "state excludes secret, bearer and raw body");
        Rows after = new Rows();
        Context done = new Context();
        boolean rejected = false;
        try (CommercetoolsReader reader = opened(config, done, LATER)) {
            reader.addSplits(List.of(saved));
            await(reader, after, done);
            require(
                    !mode.startsWith("changed") && after.values.size() == 1,
                    "exactly one unpublished suffix record survives");
            exact(after.values.get(0), 32);
            terminal(config, reader.snapshotState(2).get(0));
        } catch (IOException error) {
            require(
                    mode.startsWith("changed") && error.getMessage().contains("changed"),
                    "changed replay is rejected for its digest");
            require(after.values.isEmpty(), "invalid replay publishes no suffix");
            rejected = true;
        }
        require(rejected == mode.startsWith("changed"), "replay disposition matches mode");
    }

    private static void exact(SeaTunnelRow row, int i) {
        String id = String.format("id-%03d", i);
        require(
                row.getArity() == 3
                        && id.equals(row.getField(0))
                        && "2025-01-02T03:04:05Z".equals(row.getField(1))
                        && ("{\"id\":\""
                                        + id
                                        + "\",\"lastModifiedAt\":\"2025-01-02T03:04:05Z\",\"description\":\"synthetic-response-record\"}")
                                .equals(row.getField(2)),
                "all three columns and raw row order remain exact");
    }

    private static void zero(CommercetoolsConfig config, Map<String, Object> options)
            throws Exception {
        terminal(config, new Split(config.scope, null, 0, null, 0, null, true));
        Context idle = new Context();
        try (CommercetoolsReader reader = opened(config, idle, INITIAL)) {
            reader.handleNoMoreSplits();
            reader.pollNext(new Rows());
            require(
                    idle.done && reader.snapshotState(0).isEmpty(),
                    "unassigned completion performs no OAuth");
        }
        try (CommercetoolsReader reader =
                new CommercetoolsReader(config, new Context(), "fixture", INITIAL)) {
            reader.cancel();
            reader.open();
            reader.addSplits(List.of(new Split(config.scope)));
            Rows rows = new Rows();
            reader.pollNext(rows);
            require(rows.values.isEmpty(), "cancel before open stays canceled");
        }
        Map<String, Object> future = new HashMap<>(options);
        future.remove("end_date");
        future.put("start_date", "2025-02-01T00:00:00Z");
        CommercetoolsConfig empty = new CommercetoolsConfig(ReadonlyConfig.fromMap(future));
        Context exhausted = new Context();
        try (CommercetoolsReader reader = opened(empty, exhausted, INITIAL)) {
            reader.addSplits(List.of(new Split(empty.scope)));
            Rows rows = new Rows();
            await(reader, rows, exhausted);
            require(rows.values.isEmpty(), "default upper before start makes no requests");
        }
        Map<String, Object> changedValues = new HashMap<>();
        changedValues.put("region", "us-east-2.aws");
        changedValues.put("resource", "customers");
        changedValues.put("project_key", "other-project");
        changedValues.put("client_id", "other-client");
        changedValues.put("client_secret", "other-secret");
        changedValues.put("scope", "manage_project:test-project");
        changedValues.put("start_date", "2024-12-31T00:00:00Z");
        changedValues.put("end_date", "2025-01-30T00:00:00Z");
        changedValues.put("page_size", 49);
        changedValues.put("max_pages", 9);
        for (Map.Entry<String, Object> value : changedValues.entrySet()) {
            Map<String, Object> changed = new HashMap<>(options);
            changed.put(value.getKey(), value.getValue());
            reject(
                    new CommercetoolsConfig(ReadonlyConfig.fromMap(changed)),
                    new Split(config.scope));
        }
        reject(config, new Split(config.scope, UPPER, 1, null, -1, "d".repeat(64), false));
        reject(config, new Split(config.scope, UPPER, 1, null, 51, "d".repeat(64), false));
        reject(config, new Split(config.scope, UPPER, 0, null, 1, "d".repeat(64), false));
        reject(
                config,
                new Split(config.scope, UPPER.minusSeconds(1), 1, null, 0, "d".repeat(64), false));
        reject(config, new Split(config.scope, UPPER, 2, "bad/id", 0, "d".repeat(64), false));
        CommercetoolsSource source = new CommercetoolsSource(config);
        List<Split> assignments = new ArrayList<>();
        Set<Integer> registered = new HashSet<>();
        SourceSplitEnumerator.Context<Split> context = enumeratorContext(registered, assignments);
        State pending;
        try (SourceSplitEnumerator<Split, State> enumerator = source.createEnumerator(context)) {
            enumerator.open();
            enumerator.run();
            require(
                    enumerator.currentUnassignedSplitSize() == 1 && assignments.isEmpty(),
                    "pending coordinator scan remains unassigned");
            pending = roundTrip(enumerator.snapshotState(0));
        }
        registered.add(0);
        try (SourceSplitEnumerator<Split, State> enumerator =
                source.restoreEnumerator(context, pending)) {
            enumerator.open();
            enumerator.run();
            enumerator.registerReader(0);
            require(
                    assignments.size() == 1 && enumerator.currentUnassignedSplitSize() == 0,
                    "restored scan assigns once");
            registered.clear();
            enumerator.addSplitsBack(List.of(assignments.get(0)), 0);
            require(enumerator.currentUnassignedSplitSize() == 1, "returned split stays pending");
            registered.add(0);
            enumerator.registerReader(0);
            require(
                    assignments.size() == 2 && enumerator.currentUnassignedSplitSize() == 0,
                    "returned split reassigns once");
        }
    }

    private static void terminal(CommercetoolsConfig config, Split split) throws Exception {
        Context done = new Context();
        Rows rows = new Rows();
        try (CommercetoolsReader reader = opened(config, done, INITIAL)) {
            reader.addSplits(List.of(roundTrip(split)));
            reader.pollNext(rows);
            require(
                    done.done && rows.values.isEmpty(),
                    "terminal restore is OAuth-free and duplicate-free");
        }
    }

    private static void reject(CommercetoolsConfig config, Split split) {
        try (CommercetoolsReader reader = opened(config, new Context(), INITIAL)) {
            reader.addSplits(List.of(split));
        } catch (IllegalArgumentException error) {
            require(
                    error.getMessage().contains("checkpoint"),
                    "invalid checkpoint explains its scope or position");
            return;
        }
        throw new AssertionError("invalid checkpoint accepted");
    }

    private static CommercetoolsReader opened(
            CommercetoolsConfig config, Context context, Clock clock) {
        CommercetoolsReader reader = new CommercetoolsReader(config, context, "fixture", clock);
        reader.open();
        return reader;
    }

    private static void await(CommercetoolsReader reader, Rows rows, Context done)
            throws Exception {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (!done.done && System.nanoTime() < end) {
            reader.pollNext(rows);
            Thread.sleep(5);
        }
        require(done.done, "bounded traversal finishes");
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

    @SuppressWarnings("unchecked")
    private static SourceSplitEnumerator.Context<Split> enumeratorContext(
            Set<Integer> readers, List<Split> assignments) {
        return (SourceSplitEnumerator.Context<Split>)
                Proxy.newProxyInstance(
                        SourceSplitEnumerator.Context.class.getClassLoader(),
                        new Class<?>[] {SourceSplitEnumerator.Context.class},
                        (proxy, method, args) -> {
                            switch (method.getName()) {
                                case "currentParallelism":
                                    return 1;
                                case "registeredReaders":
                                    return readers;
                                case "assignSplit":
                                    assignments.add((Split) args[1]);
                                    return null;
                                case "signalNoMoreSplits":
                                    return null;
                                default:
                                    throw new AssertionError(
                                            "Unexpected coordinator operation " + method.getName());
                            }
                        });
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
