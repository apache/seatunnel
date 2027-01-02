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
package org.apache.seatunnel.connectors.seatunnel.closecom;

import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.event.EventListener;
import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceEvent;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.closecom.CloseComSource.Position;
import org.apache.seatunnel.connectors.seatunnel.closecom.CloseComSource.Split;
import org.apache.seatunnel.connectors.seatunnel.closecom.CloseComSource.State;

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
 * Checks exact raw-page recovery and frozen filtering with the actual packaged Close.com reader.
 *
 * <p>These supplemental modes accompany real Zeta savepoints and use the independent TLS peer.
 */
public final class CloseComRecoveryProbe {
    private CloseComRecoveryProbe() {}

    /**
     * Snapshots 32 raw positions, including filtered positions, then verifies exact suffix replay.
     *
     * <p>The native raw digest covers emitted, un-emitted and filtered-out rows alike.
     */
    public static void main(String[] args) throws Exception {
        boolean filtered = args[1].startsWith("filtered");
        Map<String, Object> options = new HashMap<>();
        options.put("api_key", "synthetic-closecom-secret+/=");
        options.put("resource", filtered ? "leads" : "users");
        options.put("tls_trust_certificate", args[0]);
        options.put("max_attempts", 1);
        options.put("page_size", 50);
        if (filtered) {
            options.put("start_date", args[2]);
            options.put("end_date", args[3]);
        }
        CloseComConfig config = new CloseComConfig(ReadonlyConfig.fromMap(options));
        if (args[1].equals("zero")) {
            zero(config, options);
            return;
        }
        Rows before = new Rows();
        Split saved;
        try (CloseComReader reader = opened(config, new Context())) {
            require(reader.snapshotState(0L).isEmpty(), "unassigned reader has no saved page");
            reader.addSplits(List.of(new Split(config.scope)));
            long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            boolean reached = false;
            while (!reached && System.nanoTime() < end) {
                reader.pollNext(before);
                Split position = reader.snapshotState(1L).get(0);
                reached = position.position.rawOffset == 32;
                Thread.sleep(5L);
            }
            require(
                    reached && before.values.size() == (filtered ? 0 : 32),
                    "32 raw rows rather than selected rows must precede checkpoint");
            saved = roundTrip(reader.snapshotState(2L).get(0));
            require(
                    saved.pages == 1
                            && saved.position.skip == 0
                            && saved.position.rawOffset == 32
                            && saved.position.digest != null,
                    "counted page and its exact raw offset must serialize");
            require(
                    filtered ? saved.ceiling.equals(Instant.parse(args[3])) : saved.ceiling == null,
                    "the resolved filter ceiling must freeze with its page");
        }
        String encoded = new String(serialize(saved), StandardCharsets.ISO_8859_1);
        require(
                !encoded.contains("synthetic-closecom-secret")
                        && !encoded.contains("synthetic-response-record")
                        && !encoded.contains("description"),
                "checkpoint omits provider payload and Basic credentials");
        Rows after = new Rows();
        Context done = new Context();
        boolean rejected = false;
        try (CloseComReader reader = opened(config, done)) {
            reader.addSplits(List.of(saved));
            await(reader, after, done);
            require(
                    !args[1].contains("changed") && after.values.size() == 1,
                    "matching replay publishes only its one suffix");
            SeaTunnelRow row = after.values.get(0);
            String time = Instant.parse(args[2]).plusSeconds(3600).toString();
            String payload =
                    "{\"id\":\"R32\""
                            + (filtered ? ",\"date_updated\":\"" + time + "\"" : "")
                            + ",\"description\":\"synthetic-response-record\"}";
            require(
                    row.getArity() == 3
                            && "R32".equals(row.getField(0))
                            && (filtered ? time.equals(row.getField(1)) : row.getField(1) == null)
                            && payload.equals(row.getField(2)),
                    "exact identity, UTC cursor and complete native record must survive");
            terminal(config, reader.snapshotState(3L).get(0));
        } catch (IOException error) {
            require(
                    args[1].contains("changed")
                            && error.getMessage().contains("checkpointed page contents changed"),
                    "changed raw replay must fail its digest");
            require(after.values.isEmpty(), "no selected suffix from changed raw data may escape");
            rejected = true;
        }
        require(rejected == args[1].contains("changed"), "expected replay disposition must occur");
    }

    private static void zero(CloseComConfig config, Map<String, Object> options) throws Exception {
        terminal(config, new Split(config.scope, null, 0, new Position(), true));
        Context empty = new Context();
        try (CloseComReader reader = opened(config, empty)) {
            reader.handleNoMoreSplits();
            reader.pollNext(new Rows());
            require(
                    empty.done && reader.snapshotState(0L).isEmpty(),
                    "unassigned EOF remains quiet");
        }
        try (CloseComReader reader = new CloseComReader(config, new Context(), "users")) {
            reader.cancel();
            reader.open();
            reader.addSplits(List.of(new Split(config.scope)));
            Rows rows = new Rows();
            reader.pollNext(rows);
            require(rows.values.isEmpty(), "cancel before open remains sticky");
        }
        Map<String, Object> fields = new HashMap<>();
        fields.put("api_key", "different-key");
        fields.put("resource", "roles");
        fields.put("page_size", 1);
        fields.put("max_pages", 999);
        for (Map.Entry<String, Object> field : fields.entrySet()) {
            Map<String, Object> changed = new HashMap<>(options);
            changed.put(field.getKey(), field.getValue());
            rejected(new CloseComConfig(ReadonlyConfig.fromMap(changed)), new Split(config.scope));
        }
        rejected(
                config,
                new Split(
                        config.scope,
                        null,
                        0,
                        new Position(0, null, -1, null, null, List.of()),
                        false));
        Map<String, Object> future = new HashMap<>(options);
        future.put("resource", "leads");
        future.put("start_date", Instant.now().plusSeconds(86400).toString());
        CloseComConfig futureConfig = new CloseComConfig(ReadonlyConfig.fromMap(future));
        Context futureDone = new Context();
        Rows futureRows = new Rows();
        try (CloseComReader reader = opened(futureConfig, futureDone)) {
            reader.addSplits(List.of(new Split(futureConfig.scope)));
            reader.pollNext(futureRows);
            reader.pollNext(futureRows);
            require(
                    futureDone.done && futureRows.values.isEmpty(),
                    "a future lower bound yields clean no-request EOF");
        }
        CloseComSource source = new CloseComSource(config);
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
                    "coordinator retains its unassigned page");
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
                    "restored coordinator assigns once");
            restored.addSplitsBack(List.of(assignments.get(0)), 0);
            require(
                    assignments.size() == 2 && restored.currentUnassignedSplitSize() == 0,
                    "returned page is reassigned once");
        }
    }

    private static Split roundTrip(Split split) throws Exception {
        try (ObjectInputStream input =
                new ObjectInputStream(new ByteArrayInputStream(serialize(split)))) {
            return (Split) input.readObject();
        }
    }

    private static void await(CloseComReader reader, Rows rows, Context context) throws Exception {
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

    private static void terminal(CloseComConfig config, Split split) throws Exception {
        Context done = new Context();
        try (CloseComReader reader = opened(config, done);
                ObjectInputStream in =
                        new ObjectInputStream(new ByteArrayInputStream(serialize(split)))) {
            reader.addSplits(List.of((Split) in.readObject()));
            Rows rows = new Rows();
            reader.pollNext(rows);
            require(done.done && rows.values.isEmpty(), "terminal saved state needs no request");
        }
    }

    private static void rejected(CloseComConfig config, Split split) {
        try (CloseComReader reader = opened(config, new Context())) {
            reader.addSplits(List.of(split));
        } catch (IllegalArgumentException ex) {
            require(
                    ex.getMessage().contains("checkpoint"),
                    "checkpoint error must explain its scope");
            return;
        }
        throw new AssertionError("invalid position was accepted");
    }

    private static CloseComReader opened(CloseComConfig config, Context context) {
        CloseComReader reader = new CloseComReader(config, context, config.resource.id);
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
