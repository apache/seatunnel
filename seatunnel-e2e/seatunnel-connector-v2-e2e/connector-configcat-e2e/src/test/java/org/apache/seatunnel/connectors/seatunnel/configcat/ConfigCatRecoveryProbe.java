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
package org.apache.seatunnel.connectors.seatunnel.configcat;

import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.event.EventListener;
import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceEvent;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.configcat.ConfigCatSource.Position;
import org.apache.seatunnel.connectors.seatunnel.configcat.ConfigCatSource.Split;
import org.apache.seatunnel.connectors.seatunnel.configcat.ConfigCatSource.State;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * Checks serialized child positions and full parent-list replay in packaged ConfigCat code.
 *
 * <p>These supplemental modes exercise exact 32/33 boundaries beside real Zeta savepoints.
 */
public final class ConfigCatRecoveryProbe {
    private static final String PARENT = "00000000-0000-4000-8000-000000000011";

    private ConfigCatRecoveryProbe() {}

    /**
     * Validates a selected suffix or rejects any changed raw parent or child response.
     *
     * <p>Credentials and native payload bodies never enter the serialized traversal split.
     */
    public static void main(String[] args) throws Exception {
        Map<String, Object> options = new HashMap<>();
        options.put("username", "synthetic-configcat-user");
        options.put("password", "synthetic-configcat-password:secret+/=");
        options.put("resource", "tags");
        options.put("tls_trust_certificate", args[0]);
        options.put("max_attempts", 1);
        ConfigCatConfig config = new ConfigCatConfig(ReadonlyConfig.fromMap(options));
        String mode = args[1];
        if (mode.equals("zero")) {
            zero(config, options);
            return;
        }
        Rows before = new Rows();
        Split saved;
        try (ConfigCatReader reader = opened(config, new Context())) {
            require(reader.snapshotState(0).isEmpty(), "unassigned split has empty state");
            reader.addSplits(List.of(new Split(config.scope)));
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (before.values.size() < 32 && System.nanoTime() < until) {
                reader.pollNext(before);
                Thread.sleep(5);
            }
            require(
                    before.values.size() == 32,
                    "exactly32 native child records precede checkpoint");
            for (int i = 0; i < 32; i++) exact(before.values.get(i), i);
            saved = roundTrip(reader.snapshotState(1).get(0));
            require(
                    saved.collections == 2
                            && saved.path.size() == 2
                            && saved.path.get(0).rawOffset == 0
                            && saved.path.get(0).digest != null
                            && saved.path.get(1).rawOffset == 32
                            && saved.path.get(1).digest != null
                            && !saved.finished,
                    "child prefix and accepted parent list are atomically saved");
        }
        String encoded = new String(serialize(saved), StandardCharsets.ISO_8859_1);
        require(
                !encoded.contains("synthetic-configcat-user")
                        && !encoded.contains("synthetic-configcat-password")
                        && !encoded.contains("synthetic-response-record"),
                "state contains no Basic credentials or provider body");
        Rows after = new Rows();
        Context done = new Context();
        boolean rejected = false;
        try (ConfigCatReader reader = opened(config, done)) {
            reader.addSplits(List.of(saved));
            await(reader, after, done);
            require(
                    mode.equals("resume") && after.values.size() == 1,
                    "only the unpublished suffix is emitted");
            exact(after.values.get(0), 32);
            terminal(config, reader.snapshotState(2).get(0));
        } catch (IOException error) {
            require(
                    mode.startsWith("changed") && error.getMessage().contains("changed"),
                    "changed parent or child list must fail its saved digest");
            require(after.values.isEmpty(), "invalid replay must publish no child suffix");
            rejected = true;
        }
        require(rejected == mode.startsWith("changed"), "replay disposition matches its mode");
    }

    private static void exact(SeaTunnelRow row, int i) {
        require(
                row.getArity() == 3
                        && Integer.toString(i).equals(row.getField(0))
                        && PARENT.equals(row.getField(1))
                        && ("{\"tagId\":" + i + ",\"description\":\"synthetic-response-record\"}")
                                .equals(row.getField(2)),
                "all three columns and the original tag are exact");
    }

    private static void zero(ConfigCatConfig config, Map<String, Object> options) throws Exception {
        terminal(config, new Split(config.scope, 0, List.of(), true));
        Context idle = new Context();
        try (ConfigCatReader reader = opened(config, idle)) {
            reader.handleNoMoreSplits();
            reader.pollNext(new Rows());
            require(
                    idle.done && reader.snapshotState(0).isEmpty(),
                    "unassigned noMore performs no GET");
        }
        try (ConfigCatReader reader = new ConfigCatReader(config, new Context(), "fixture")) {
            reader.cancel();
            reader.open();
            reader.addSplits(List.of(new Split(config.scope)));
            Rows rows = new Rows();
            reader.pollNext(rows);
            require(rows.values.isEmpty(), "cancel before open is sticky");
        }
        Map<String, Object> values = new HashMap<>();
        values.put("username", "other-user");
        values.put("password", "other-password");
        values.put("resource", "environments");
        values.put("max_collections", 9);
        for (Map.Entry<String, Object> value : values.entrySet()) {
            Map<String, Object> changed = new HashMap<>(options);
            changed.put(value.getKey(), value.getValue());
            reject(new ConfigCatConfig(ReadonlyConfig.fromMap(changed)), new Split(config.scope));
        }
        String digest = "d".repeat(64);
        reject(config, new Split(config.scope, 1, List.of(new Position(-1, digest)), false));
        reject(config, new Split(config.scope, 1, List.of(new Position(1, null)), false));
        reject(config, new Split(config.scope, 0, List.of(new Position(0, digest)), false));
        reject(config, new Split(config.scope, 100001, List.of(new Position()), false));
        reject(config, new Split(config.scope, 1, List.of(new Position(0, "invalid")), false));
        reject(config, new Split(config.scope, 0, List.of(new Position()), true));
        ConfigCatSource source = new ConfigCatSource(config);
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

    private static void terminal(ConfigCatConfig config, Split split) throws Exception {
        Context done = new Context();
        Rows rows = new Rows();
        try (ConfigCatReader reader = opened(config, done)) {
            reader.addSplits(List.of(roundTrip(split)));
            reader.pollNext(rows);
            require(
                    done.done && rows.values.isEmpty(),
                    "terminal restore has zero traffic and rows");
        }
    }

    private static void reject(ConfigCatConfig config, Split split) {
        try (ConfigCatReader reader = opened(config, new Context())) {
            reader.addSplits(List.of(split));
        } catch (IllegalArgumentException error) {
            require(
                    error.getMessage().contains("checkpoint"),
                    "bad checkpoint explains its scope or position");
            return;
        }
        throw new AssertionError("invalid checkpoint accepted");
    }

    private static ConfigCatReader opened(ConfigCatConfig config, Context context) {
        ConfigCatReader reader = new ConfigCatReader(config, context, "fixture");
        reader.open();
        return reader;
    }

    private static void await(ConfigCatReader reader, Rows rows, Context done) throws Exception {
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
