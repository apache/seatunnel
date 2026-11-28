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
package org.apache.seatunnel.connectors.seatunnel.clickup;

import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.event.EventListener;
import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceEvent;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.clickup.ClickUpSource.Position;
import org.apache.seatunnel.connectors.seatunnel.clickup.ClickUpSource.Split;
import org.apache.seatunnel.connectors.seatunnel.clickup.ClickUpSource.State;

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
 * Exercises packaged ClickUp traversal replay without serializing provider records or credentials.
 *
 * <p>These supplemental container modes accompany real engine savepoint tests against the same
 * independent HTTPS peer.
 */
public final class ClickUpRecoveryProbe {
    private ClickUpRecoveryProbe() {}

    /**
     * Publishes exactly 32 rows, serializes every active ancestor and resumes only the suffix.
     *
     * <p>Mutating either an already published row, an unpublished row or a parent must fail closed.
     */
    public static void main(String[] args) throws Exception {
        Map<String, Object> options = new HashMap<>();
        options.put("api_token", "pk_synthetic-clickup-secret+/=");
        options.put("resource", "task");
        options.put("tls_trust_certificate", args[0]);
        options.put("max_attempts", 1);
        ClickUpConfig config = new ClickUpConfig(ReadonlyConfig.fromMap(options));
        if (args[1].equals("zero")) {
            zero(config, options);
            return;
        }
        Rows before = new Rows();
        Split saved;
        try (ClickUpReader reader = opened(config, new Context())) {
            require(reader.snapshotState(0L).isEmpty(), "unassigned reader has no state");
            reader.addSplits(List.of(new Split(config.scope, config.resource.root())));
            long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (before.values.size() < 32 && System.nanoTime() < end) {
                reader.pollNext(before);
                Thread.sleep(5L);
            }
            require(
                    before.values.size() == 32,
                    "first publishing poll must stop at 32 of 33 native rows");
            saved = roundTrip(reader.snapshotState(1L).get(0));
            Position leaf = saved.path.get(saved.path.size() - 1);
            require(
                    saved.path.size() == 4
                            && saved.pages == 4
                            && leaf.resource == ClickUpResource.TASK
                            && leaf.page == 0
                            && leaf.offset == 32
                            && leaf.digest != null,
                    "every parent and exact raw offset must be saved");
            require(
                    saved.path.get(1).seenLists.size() == 1 && saved.path.get(2).admitted,
                    "Space inventory and active admitted List must survive the checkpoint");
        }
        String encoded = new String(serialize(saved), StandardCharsets.ISO_8859_1);
        require(
                !encoded.contains("pk_synthetic-clickup-secret")
                        && !encoded.contains("synthetic-response-record")
                        && !encoded.contains("description"),
                "checkpoint must omit secret and native JSON payload");
        Rows after = new Rows();
        Context done = new Context();
        boolean rejected = false;
        try (ClickUpReader reader = opened(config, done)) {
            reader.addSplits(List.of(saved));
            await(reader, after, done);
            require(
                    args[1].equals("resume") && after.values.size() == 1,
                    "only one suffix is valid after a matching replay");
            SeaTunnelRow row = after.values.get(0);
            require(
                    row.getArity() == 7
                            && "T32".equals(row.getField(0))
                            && "901".equals(row.getField(1))
                            && "space-one".equals(row.getField(2))
                            && row.getField(3) == null
                            && "direct-list".equals(row.getField(4))
                            && row.getField(5) == null
                            && "{\"id\":\"T32\",\"description\":\"synthetic-response-record\"}"
                                    .equals(row.getField(6)),
                    "all seven columns and native suffix record must match exactly");
            terminal(config, reader.snapshotState(2L).get(0));
        } catch (IOException error) {
            require(
                    args[1].startsWith("changed")
                            && error.getMessage().contains("checkpointed page contents changed"),
                    "changed raw scope must fail its saved fingerprint");
            require(after.values.isEmpty(), "changed replay cannot publish a suffix");
            rejected = true;
        }
        require(
                rejected == args[1].startsWith("changed"),
                "replay disposition must match the independent fixture");
    }

    private static void zero(ClickUpConfig config, Map<String, Object> options) throws Exception {
        terminal(config, new Split(config.scope, 0, List.of(), true));
        Context empty = new Context();
        try (ClickUpReader reader = opened(config, empty)) {
            reader.handleNoMoreSplits();
            reader.pollNext(new Rows());
            require(
                    empty.done && reader.snapshotState(0L).isEmpty(),
                    "unassigned exhausted reader must remain quiet");
        }
        try (ClickUpReader reader = new ClickUpReader(config, new Context(), "task")) {
            reader.cancel();
            reader.open();
            reader.addSplits(List.of(new Split(config.scope, config.resource.root())));
            Rows rows = new Rows();
            reader.pollNext(rows);
            require(rows.values.isEmpty(), "cancel before open is sticky");
        }
        Map<String, Object> fields = new HashMap<>();
        fields.put("api_token", "pk_different-secret");
        fields.put("resource", "user");
        fields.put("include_closed_tasks", true);
        fields.put("max_pages", 999);
        for (Map.Entry<String, Object> field : fields.entrySet()) {
            Map<String, Object> changed = new HashMap<>(options);
            changed.put(field.getKey(), field.getValue());
            rejected(
                    new ClickUpConfig(ReadonlyConfig.fromMap(changed)),
                    new Split(config.scope, config.resource.root()));
        }
        Position invalid =
                new Position(
                        ClickUpResource.TEAM,
                        0,
                        -1,
                        0,
                        null,
                        null,
                        null,
                        List.of(),
                        List.of(),
                        false);
        rejected(config, new Split(config.scope, 0, List.of(invalid), false));
        ClickUpSource source = new ClickUpSource(config);
        List<Split> assignments = new ArrayList<>();
        Set<Integer> registered = new HashSet<>();
        SourceSplitEnumerator.Context<Split> coordinator =
                enumeratorContext(registered, assignments);
        State saved;
        try (SourceSplitEnumerator<Split, State> first = source.createEnumerator(coordinator)) {
            first.open();
            first.run();
            require(
                    first.currentUnassignedSplitSize() == 1 && assignments.isEmpty(),
                    "coordinator retains its pending traversal");
            try (ObjectInputStream input =
                    new ObjectInputStream(
                            new ByteArrayInputStream(serialize(first.snapshotState(0L))))) {
                saved = (State) input.readObject();
            }
        }
        registered.add(0);
        try (SourceSplitEnumerator<Split, State> restored =
                source.restoreEnumerator(coordinator, saved)) {
            restored.open();
            restored.run();
            restored.registerReader(0);
            require(
                    assignments.size() == 1 && restored.currentUnassignedSplitSize() == 0,
                    "restored pending traversal is assigned once");
            restored.addSplitsBack(List.of(assignments.get(0)), 0);
            require(
                    assignments.size() == 2 && restored.currentUnassignedSplitSize() == 0,
                    "returned traversal is reassigned without duplication");
        }
    }

    private static Split roundTrip(Split split) throws Exception {
        try (ObjectInputStream input =
                new ObjectInputStream(new ByteArrayInputStream(serialize(split)))) {
            return (Split) input.readObject();
        }
    }

    private static void await(ClickUpReader reader, Rows rows, Context context) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (!context.done && System.nanoTime() < deadline) {
            reader.pollNext(rows);
            Thread.sleep(5);
        }
        require(context.done, "bounded reader must finish");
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

    private static void terminal(ClickUpConfig config, Split split) throws Exception {
        Context done = new Context();
        try (ClickUpReader reader = opened(config, done);
                ObjectInputStream in =
                        new ObjectInputStream(new ByteArrayInputStream(serialize(split)))) {
            reader.addSplits(List.of((Split) in.readObject()));
            Rows rows = new Rows();
            reader.pollNext(rows);
            require(done.done && rows.values.isEmpty(), "terminal saved state needs no request");
        }
    }

    private static void rejected(ClickUpConfig config, Split split) {
        try (ClickUpReader reader = opened(config, new Context())) {
            reader.addSplits(List.of(split));
        } catch (IllegalArgumentException ex) {
            require(
                    ex.getMessage().contains("checkpoint"),
                    "checkpoint error must explain its scope");
            return;
        }
        throw new AssertionError("invalid position was accepted");
    }

    private static ClickUpReader opened(ClickUpConfig config, Context context) {
        ClickUpReader reader = new ClickUpReader(config, context, "task");
        reader.open();
        return reader;
    }

    private static byte[] serialize(Object split) throws Exception {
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
