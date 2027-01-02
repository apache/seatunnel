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
package org.apache.seatunnel.connectors.seatunnel.copper;

import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.event.EventListener;
import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceEvent;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.copper.CopperSource.Cursor;
import org.apache.seatunnel.connectors.seatunnel.copper.CopperSource.Split;
import org.apache.seatunnel.connectors.seatunnel.copper.CopperSource.State;
import org.apache.seatunnel.connectors.seatunnel.copper.CopperSource.Window;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * Checks serialized window and page positions against packaged Copper code.
 *
 * <p>These supplemental modes exercise exact 32/33 boundaries beside real Zeta savepoints.
 */
public final class CopperRecoveryProbe {
    private static final long FIRST = 1_704_067_200L;
    private static final long LAST = FIRST + 15;

    private CopperRecoveryProbe() {}

    /**
     * Validates a saved page suffix or rejects replay differences and uncertain cap exhaustion.
     *
     * <p>Credentials and native payload bodies never enter the serialized traversal split.
     */
    public static void main(String[] args) throws Exception {
        Map<String, Object> options = new HashMap<>();
        options.put("username", "synthetic-owner@example.invalid");
        options.put("token", "synthetic-copper-token:secret+/=");
        options.put("resource", "people");
        options.put("minimum_created_date", FIRST);
        options.put("maximum_created_date", LAST);
        options.put("page_size", "late-cap".equals(args[1]) ? 199 : 40);
        options.put("max_pages", "late-cap".equals(args[1]) ? 1000 : 1);
        options.put("tls_trust_certificate", args[0]);
        options.put("max_attempts", 1);
        CopperConfig config = new CopperConfig(ReadonlyConfig.fromMap(options));
        String mode = args[1];
        if (mode.equals("zero")) {
            zero(config, options);
            return;
        }
        if (mode.equals("late-cap")) {
            capped(config);
            return;
        }
        Rows before = new Rows();
        Split saved;
        try (CopperReader reader = opened(config, new Context())) {
            require(reader.snapshotState(0).isEmpty(), "unassigned split has empty state");
            reader.addSplits(List.of(new Split(config.scope, FIRST, LAST)));
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (before.values.size() < 32 && System.nanoTime() < until) {
                reader.pollNext(before);
                Thread.sleep(5);
            }
            require(before.values.size() == 32, "exactly one 32-row prefix precedes checkpoint");
            for (int i = 0; i < 32; i++) {
                exact(before.values.get(i), i + 1L);
            }
            saved = roundTrip(reader.snapshotState(1).get(0));
            require(
                    saved.acceptedPages == 1
                            && saved.upper == LAST
                            && saved.windows.size() == 1
                            && saved.windows.get(0).first == FIRST
                            && saved.windows.get(0).last == LAST
                            && saved.cursor.page == 1
                            && saved.cursor.rawOffset == 32
                            && saved.cursor.digest != null,
                    "page prefix and its frozen range are atomically saved");
        }
        String encoded = new String(serialize(saved), StandardCharsets.ISO_8859_1);
        require(
                !encoded.contains("synthetic-owner@example.invalid")
                        && !encoded.contains("synthetic-copper-token")
                        && !encoded.contains("synthetic-response-record"),
                "state contains no credentials or provider body");
        Rows after = new Rows();
        Context done = new Context();
        boolean rejected = false;
        try (CopperReader reader = opened(config, done)) {
            reader.addSplits(List.of(saved));
            await(reader, after, done);
            require(
                    mode.equals("resume") && after.values.size() == 1,
                    "only the unpublished suffix is emitted");
            exact(after.values.get(0), 33);
            terminal(config, reader.snapshotState(2).get(0));
        } catch (IOException error) {
            require(
                    mode.startsWith("changed") && error.getMessage().contains("changed"),
                    "a change to any record must fail its saved digest");
            require(after.values.isEmpty(), "invalid replay must publish no suffix");
            rejected = true;
        }
        require(rejected == mode.startsWith("changed"), "replay disposition matches its mode");
    }

    private static void exact(SeaTunnelRow row, long id) {
        require(
                row.getArity() == 3
                        && Long.valueOf(id).equals(row.getField(0))
                        && Long.valueOf(FIRST).equals(row.getField(1))
                        && ("{\"id\":"
                                        + id
                                        + ",\"date_created\":"
                                        + FIRST
                                        + ",\"detail\":\"synthetic-response-record\"}")
                                .equals(row.getField(2)),
                "all three columns and the provider record are exact");
    }

    private static void capped(CopperConfig config) throws Exception {
        Cursor finalPage = new Cursor(503, 0, null, FIRST, "d".repeat(64));
        Split nearlyCapped =
                new Split(config.scope, LAST, 502, List.of(new Window(FIRST, LAST)), finalPage);
        Rows rows = new Rows();
        Context done = new Context();
        try (CopperReader reader = opened(config, done)) {
            reader.addSplits(List.of(roundTrip(nearlyCapped)));
            await(reader, rows, done);
        } catch (IOException error) {
            require(
                    error.getMessage()
                            .contains("100000-record limit before the window could be partitioned"),
                    "a short cap page must not silently end the stream");
            require(rows.values.isEmpty(), "ambiguous final capped page must publish nothing");
            return;
        }
        throw new AssertionError("the reader accepted a provider-capped search");
    }

    private static void zero(CopperConfig config, Map<String, Object> options) throws Exception {
        terminal(config, new Split(config.scope, LAST, 0, List.of(), null));
        Context idle = new Context();
        try (CopperReader reader = opened(config, idle)) {
            reader.handleNoMoreSplits();
            reader.pollNext(new Rows());
            require(
                    idle.done && reader.snapshotState(0).isEmpty(),
                    "unassigned noMore performs no search");
        }
        try (CopperReader reader = new CopperReader(config, new Context(), "fixture")) {
            reader.cancel();
            reader.open();
            reader.addSplits(List.of(new Split(config.scope, FIRST, LAST)));
            Rows rows = new Rows();
            reader.pollNext(rows);
            require(rows.values.isEmpty(), "cancel before open is sticky");
        }
        Map<String, Object> values = new HashMap<>();
        values.put("username", "other-owner@example.invalid");
        values.put("token", "other-token");
        values.put("resource", "projects");
        values.put("minimum_created_date", FIRST + 1);
        values.put("maximum_created_date", LAST + 1);
        values.put("page_size", 199);
        values.put("max_pages", 9);
        for (Map.Entry<String, Object> value : values.entrySet()) {
            Map<String, Object> changed = new HashMap<>(options);
            changed.put(value.getKey(), value.getValue());
            reject(
                    new CopperConfig(ReadonlyConfig.fromMap(changed)),
                    new Split(config.scope, FIRST, LAST));
        }
        String digest = "d".repeat(64);
        List<Window> window = List.of(new Window(FIRST, LAST));
        reject(
                config,
                new Split(config.scope, LAST, 1, window, new Cursor(1, -1, digest, -1, null)));
        reject(config, new Split(config.scope, LAST, 1, window, new Cursor(1, 1, null, -1, null)));
        reject(
                config,
                new Split(config.scope, LAST, 0, window, new Cursor(1, 0, digest, -1, null)));
        reject(config, new Split(config.scope, LAST, 1, window, new Cursor(1, 1, "bad", -1, null)));
        reject(config, new Split(config.scope, LAST, 0, window, null));
        reject(
                config,
                new Split(
                        config.scope,
                        LAST,
                        0,
                        List.of(new Window(FIRST, FIRST), new Window(FIRST + 2, LAST)),
                        new Cursor()));
        reject(
                config,
                new Split(
                        config.scope,
                        LAST + 1,
                        0,
                        List.of(new Window(FIRST, LAST + 1)),
                        new Cursor()));

        Map<String, Object> implicitOptions = new HashMap<>(options);
        implicitOptions.remove("maximum_created_date");
        CopperConfig implicit = new CopperConfig(ReadonlyConfig.fromMap(implicitOptions));
        require(
                implicit.initialUpperBound(Instant.ofEpochSecond(LAST)) == LAST,
                "implicit maximum is the initialization time");

        CopperSource source = new CopperSource(implicit);
        List<Split> assignments = new ArrayList<>();
        Set<Integer> registered = new HashSet<>();
        SourceSplitEnumerator.Context<Split> context = enumeratorContext(registered, assignments);
        State pending;
        try (SourceSplitEnumerator<Split, State> enumerator = source.createEnumerator(context)) {
            enumerator.open();
            enumerator.run();
            require(
                    enumerator.currentUnassignedSplitSize() == 1 && assignments.isEmpty(),
                    "coordinator retains unregistered traversal");
            pending = roundTrip(enumerator.snapshotState(0));
            require(
                    pending.pending.upper >= LAST && pending.pending.windows.get(0).first == FIRST,
                    "unassigned coordinator saves its frozen clock bound");
        }
        registered.add(0);
        try (SourceSplitEnumerator<Split, State> enumerator =
                source.restoreEnumerator(context, pending)) {
            enumerator.open();
            enumerator.run();
            enumerator.registerReader(0);
            require(
                    assignments.size() == 1 && enumerator.currentUnassignedSplitSize() == 0,
                    "restored assignment occurs once");
            require(
                    assignments.get(0).upper == pending.pending.upper,
                    "coordinator restore preserves the bound instead of taking a new clock reading");
            registered.clear();
            enumerator.addSplitsBack(List.of(assignments.get(0)), 0);
            require(
                    enumerator.currentUnassignedSplitSize() == 1,
                    "returned traversal retained before registration");
            registered.add(0);
            enumerator.registerReader(0);
            require(
                    assignments.size() == 2 && enumerator.currentUnassignedSplitSize() == 0,
                    "returned traversal assigned once");
        }
    }

    private static void terminal(CopperConfig config, Split split) throws Exception {
        Context done = new Context();
        Rows rows = new Rows();
        try (CopperReader reader = opened(config, done)) {
            reader.addSplits(List.of(roundTrip(split)));
            reader.pollNext(rows);
            require(
                    done.done && rows.values.isEmpty(),
                    "terminal restore has zero traffic and rows");
        }
    }

    private static void reject(CopperConfig config, Split split) {
        try (CopperReader reader = opened(config, new Context())) {
            reader.addSplits(List.of(split));
        } catch (IllegalArgumentException error) {
            require(
                    error.getMessage().contains("checkpoint"),
                    "bad checkpoint explains its scope or position");
            return;
        }
        throw new AssertionError("invalid checkpoint accepted");
    }

    private static CopperReader opened(CopperConfig config, Context context) {
        CopperReader reader = new CopperReader(config, context, "fixture");
        reader.open();
        return reader;
    }

    private static void await(CopperReader reader, Rows rows, Context done) throws Exception {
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
