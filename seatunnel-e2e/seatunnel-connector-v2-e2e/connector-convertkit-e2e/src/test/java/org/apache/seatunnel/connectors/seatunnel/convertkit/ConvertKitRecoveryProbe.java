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
package org.apache.seatunnel.connectors.seatunnel.convertkit;

import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.event.EventListener;
import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceEvent;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * Probes real HTTPS recovery using the connector JAR loaded inside the test container.
 *
 * <p>These supplemental reader checks complement the real Zeta savepoint jobs.
 */
public final class ConvertKitRecoveryProbe {
    private static final String START = "2024-02-29";
    private static final String END = "2024-03-02";

    private ConvertKitRecoveryProbe() {}

    /**
     * Restores a serialized 32-row position or verifies that an idle state remains quiet.
     *
     * <p>The selected mode runs against the owned HTTPS peer in the same container.
     */
    public static void main(String[] args) throws Exception {
        String mode = args[1];
        Map<String, Object> options = new HashMap<>();
        options.put("token", "synthetic-kit-key:+&=/%?");
        options.put("resources", List.of("tag_subscribers"));
        options.put("page_size", 50);
        options.put("request_interval_ms", 0);
        options.put("start_date", START);
        options.put("end_date", END);
        options.put("tls_trust_certificate", Files.readString(Path.of(args[0])));
        options.put("max_retries", 0);
        ConvertKitConfig config = new ConvertKitConfig(ReadonlyConfig.fromMap(options));
        if (mode.equals("zero")) {
            zero(config, options);
            return;
        }

        Rows before = new Rows();
        ConvertKitSplit saved;
        try (ConvertKitReader reader = opened(config, new Context())) {
            require(reader.snapshotState(0L).isEmpty(), "unassigned state must remain empty");
            reader.addSplits(List.of(new ConvertKitSplit(config)));
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (before.values.size() < 32 && System.nanoTime() < deadline) {
                reader.pollNext(before);
                Thread.sleep(5);
            }
            require(before.values.size() == 32, "exactly 32 selected rows must precede checkpoint");
            saved = roundTrip(reader.snapshotState(1L).get(0));
            require(
                    saved.child.row == 32
                            && saved.child.cursor == null
                            && saved.child.page == 0
                            && saved.outer.row == 0
                            && saved.outer.digest != null
                            && saved.acceptedPages == 2
                            && saved.child.digest != null,
                    "page and row savepoint must advance with publication");
        }
        String encoded = new String(serialize(saved), StandardCharsets.ISO_8859_1);
        require(
                !encoded.contains("synthetic-kit-key")
                        && !encoded.contains("stable parent")
                        && !encoded.contains("synthetic-raw-record"),
                "checkpoint must omit the provider records and authorization");

        Rows after = new Rows();
        Context done = new Context();
        boolean rejected = false;
        try (ConvertKitReader reader = opened(config, done)) {
            reader.addSplits(List.of(saved));
            await(reader, after, done);
            require(
                    mode.equals("resume") && after.values.size() == 1,
                    "only one exact suffix is pending");
            SeaTunnelRow row = after.values.get(0);
            require(
                    row.getArity() == 4
                            && "tag_subscribers".equals(row.getField(0))
                            && "33".equals(row.getField(1))
                            && "301".equals(row.getField(2))
                            && "{\"id\":33,\"state\":\"synthetic-raw-record\"}"
                                    .equals(row.getField(3)),
                    "all four association columns must survive replay");
            terminal(config, reader.snapshotState(2L).get(0));
        } catch (ConvertKitException ex) {
            String reason = "changed before replay";
            require(
                    !mode.equals("resume") && ex.getMessage().contains(reason),
                    "changed parent or child data must block replay");
            require(after.values.isEmpty(), "invalid replay must publish no suffix");
            rejected = true;
        }
        require(rejected != mode.equals("resume"), "expected replay disposition must occur");
    }

    private static void zero(ConvertKitConfig config, Map<String, Object> options)
            throws Exception {
        ConvertKitSplit finished = new ConvertKitSplit(config);
        finished.resourceIndex = config.resources.size();
        terminal(config, roundTrip(finished));

        Context idle = new Context();
        try (ConvertKitReader reader = opened(config, idle)) {
            reader.handleNoMoreSplits();
            reader.pollNext(new Rows());
            require(
                    idle.done && reader.snapshotState(0L).isEmpty(),
                    "unassigned EOF must stay quiet");
        }
        try (ConvertKitReader reader = new ConvertKitReader(config, new Context())) {
            reader.cancel();
            reader.open();
            reader.addSplits(List.of(new ConvertKitSplit(config)));
            Rows rows = new Rows();
            reader.pollNext(rows);
            require(rows.values.isEmpty(), "cancel before open remains sticky");
        }
        Map<String, Object> changedValues = new HashMap<>();
        changedValues.put("token", "different-synthetic-token");
        changedValues.put("resources", List.of("tags"));
        changedValues.put("page_size", 100);
        changedValues.put("start_date", "2024-03-01");
        changedValues.put("end_date", "2024-03-10");
        for (Map.Entry<String, Object> field : changedValues.entrySet()) {
            Map<String, Object> changed = new HashMap<>(options);
            changed.put(field.getKey(), field.getValue());
            rejected(
                    new ConvertKitConfig(ReadonlyConfig.fromMap(changed)),
                    new ConvertKitSplit(config));
        }
        ConvertKitSplit invalid = new ConvertKitSplit(config);
        invalid.child.cursor = "unconfirmed-cursor";
        rejected(config, invalid);

        ConvertKitSource source = new ConvertKitSource(ReadonlyConfig.fromMap(options));
        List<ConvertKitSplit> assignments = new ArrayList<>();
        Set<Integer> registered = new HashSet<>();
        SourceSplitEnumerator.Context<ConvertKitSplit> coordinator =
                enumeratorContext(registered, assignments);
        ConvertKitSplit pending;
        try (SourceSplitEnumerator<ConvertKitSplit, ConvertKitSplit> first =
                source.createEnumerator(coordinator)) {
            first.open();
            first.run();
            require(
                    first.currentUnassignedSplitSize() == 1 && assignments.isEmpty(),
                    "unassigned scan retained");
            pending = roundTrip(first.snapshotState(0L));
        }
        registered.add(0);
        try (SourceSplitEnumerator<ConvertKitSplit, ConvertKitSplit> restored =
                source.restoreEnumerator(coordinator, pending)) {
            restored.open();
            restored.run();
            restored.registerReader(0);
            require(
                    assignments.size() == 1 && restored.currentUnassignedSplitSize() == 0,
                    "restored coordinator assigns once");
        }
    }

    private static ConvertKitSplit roundTrip(ConvertKitSplit split) throws Exception {
        try (ObjectInputStream input =
                new ObjectInputStream(new ByteArrayInputStream(serialize(split)))) {
            return (ConvertKitSplit) input.readObject();
        }
    }

    private static void await(ConvertKitReader reader, Rows rows, Context context)
            throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (!context.done && System.nanoTime() < deadline) {
            reader.pollNext(rows);
            Thread.sleep(5);
        }
        require(context.done, "bounded reader must finish");
    }

    @SuppressWarnings("unchecked")
    private static SourceSplitEnumerator.Context<ConvertKitSplit> enumeratorContext(
            Set<Integer> readers, List<ConvertKitSplit> assignments) {
        return (SourceSplitEnumerator.Context<ConvertKitSplit>)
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
                                    assignments.add((ConvertKitSplit) args[1]);
                                    return null;
                                case "signalNoMoreSplits":
                                    return null;
                                default:
                                    throw new AssertionError(
                                            "Unexpected coordinator operation " + method.getName());
                            }
                        });
    }

    private static void terminal(ConvertKitConfig config, ConvertKitSplit split) throws Exception {
        Context done = new Context();
        try (ConvertKitReader reader = opened(config, done);
                ObjectInputStream in =
                        new ObjectInputStream(new ByteArrayInputStream(serialize(split)))) {
            reader.addSplits(List.of((ConvertKitSplit) in.readObject()));
            Rows rows = new Rows();
            reader.pollNext(rows);
            require(done.done && rows.values.isEmpty(), "terminal saved state needs no request");
        }
    }

    private static void rejected(ConvertKitConfig config, ConvertKitSplit split) {
        try (ConvertKitReader reader = opened(config, new Context())) {
            reader.addSplits(List.of(split));
        } catch (ConvertKitException ex) {
            require(
                    ex.getMessage().contains("checkpoint"),
                    "checkpoint error must explain its scope");
            return;
        }
        throw new AssertionError("invalid position was accepted");
    }

    private static ConvertKitReader opened(ConvertKitConfig config, Context context) {
        ConvertKitReader reader = new ConvertKitReader(config, context);
        reader.open();
        return reader;
    }

    private static byte[] serialize(ConvertKitSplit split) throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (ObjectOutputStream out = new ObjectOutputStream(bytes)) {
            out.writeObject(split);
        }
        return bytes.toByteArray();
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
