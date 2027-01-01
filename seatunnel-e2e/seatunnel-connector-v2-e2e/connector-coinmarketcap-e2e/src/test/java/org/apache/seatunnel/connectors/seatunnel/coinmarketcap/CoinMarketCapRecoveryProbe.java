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
package org.apache.seatunnel.connectors.seatunnel.coinmarketcap;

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
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * Verifies serialized tracking replay and pinned parent validation using the packaged Java
 * connector.
 *
 * <p>These supplemental container modes share the independent peer with actual Zeta savepoints.
 */
public final class CoinMarketCapRecoveryProbe {
    private static final Instant CLOCK = Instant.parse("2026-11-27T12:00:00.123456789Z");

    private CoinMarketCapRecoveryProbe() {}

    /**
     * Restores a published child prefix, changed raw parent and child pages, and scoped lifecycle
     * positions.
     *
     * <p>No checkpoint contains the workspace credential or the original provider payload.
     */
    public static void main(String[] args) throws Exception {
        String mode = args[1];
        Map<String, Object> options = new HashMap<>();
        options.put("token", "synthetic-cmc-fixture:+&=/%?");
        options.put("resources", List.of("categories"));
        options.put("tls_trust_certificate", Files.readString(Path.of(args[0])));
        options.put("max_retries", 0);
        options.put("page_size", 50);
        CoinMarketCapConfig config = new CoinMarketCapConfig(ReadonlyConfig.fromMap(options));
        if (mode.equals("zero")) {
            zero(config, options);
            return;
        }

        Rows before = new Rows();
        CoinMarketCapSplit saved;
        try (CoinMarketCapReader reader = opened(config, new Context())) {
            require(reader.snapshotState(0L).isEmpty(), "unassigned state must remain empty");
            reader.addSplits(List.of(config.newSplit(CLOCK)));
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (before.values.size() < 32 && System.nanoTime() < deadline) {
                reader.pollNext(before);
                Thread.sleep(5);
            }
            require(before.values.size() == 32, "exactly 32 selected rows must precede checkpoint");
            saved = roundTrip(reader.snapshotState(1L).get(0));
            require(
                    saved.row == 32
                            && saved.offset == 1
                            && saved.page == 0
                            && saved.acceptedPages == 1
                            && saved.digest != null,
                    "page and row savepoint must advance with publication");
        }
        String encoded = new String(serialize(saved), StandardCharsets.ISO_8859_1);
        require(
                !encoded.contains("synthetic-cmc-fixture")
                        && !encoded.contains("category-1")
                        && !encoded.contains("synthetic-response-record"),
                "checkpoint must omit the provider records and authorization");

        Rows after = new Rows();
        Context done = new Context();
        boolean rejected = false;
        try (CoinMarketCapReader reader = opened(config, done)) {
            reader.addSplits(List.of(saved));
            await(reader, after, done);
            require(
                    mode.equals("resume") && after.values.size() == 1,
                    "only one exact suffix is pending");
            SeaTunnelRow row = after.values.get(0);
            require(
                    row.getArity() == 6
                            && "categories".equals(row.getField(0))
                            && "category-33".equals(row.getField(1))
                            && row.getField(2) == null
                            && "latest".equals(row.getField(3))
                            && row.getField(4) == null
                            && "{\"id\":\"category-33\",\"description\":\"synthetic-response-record\"}"
                                    .equals(row.getField(5)),
                    "all six suffix columns must survive new telemetry");
            terminal(config, reader.snapshotState(2L).get(0));
        } catch (CoinMarketCapResource.Failure ex) {
            String reason = mode.equals("status") ? "status.error_code" : "changed before replay";
            require(
                    !mode.equals("resume") && ex.getMessage().contains(reason),
                    "changed data or failure status must block replay");
            require(after.values.isEmpty(), "invalid replay must publish no suffix");
            rejected = true;
        }
        require(rejected != mode.equals("resume"), "expected replay disposition must occur");
    }

    private static void zero(CoinMarketCapConfig config, Map<String, Object> options)
            throws Exception {
        CoinMarketCapSplit done = config.newSplit(CLOCK);
        done.resourceIndex = config.resources.size();
        terminal(config, done);

        Map<String, Object> historical = new HashMap<>(options);
        historical.put("resources", List.of("quotes"));
        historical.put("data_type", "historical");
        historical.put("symbols", List.of("BTC"));
        CoinMarketCapConfig quoteConfig =
                new CoinMarketCapConfig(ReadonlyConfig.fromMap(historical));
        CoinMarketCapSplit frozen = roundTrip(quoteConfig.newSplit(CLOCK));
        frozen.validate(quoteConfig);
        require(
                Instant.parse("2026-11-27T12:00:00.123Z").equals(frozen.quoteEnd),
                "the default quote end must freeze millisecond precision");
        require(
                quoteConfig.newSplit(CLOCK.plusSeconds(60L)).quoteEnd.isAfter(frozen.quoteEnd),
                "a later clock only changes a new plan");

        Context idle = new Context();
        try (CoinMarketCapReader reader = opened(config, idle)) {
            reader.handleNoMoreSplits();
            reader.pollNext(new Rows());
            require(
                    idle.done && reader.snapshotState(0L).isEmpty(),
                    "unassigned EOF must stay quiet");
        }
        try (CoinMarketCapReader reader = new CoinMarketCapReader(config, new Context())) {
            reader.cancel();
            reader.open();
            reader.addSplits(List.of(config.newSplit(CLOCK)));
            Rows rows = new Rows();
            reader.pollNext(rows);
            require(rows.values.isEmpty(), "cancel before open remains sticky");
        }
        Map<String, Object> changedValues = new HashMap<>();
        changedValues.put("token", "different-synthetic-token");
        changedValues.put("resources", List.of("fiat"));
        changedValues.put("page_size", 25);
        changedValues.put("data_type", "historical");
        for (Map.Entry<String, Object> field : changedValues.entrySet()) {
            Map<String, Object> changed = new HashMap<>(options);
            changed.put(field.getKey(), field.getValue());
            rejected(
                    new CoinMarketCapConfig(ReadonlyConfig.fromMap(changed)),
                    config.newSplit(CLOCK));
        }
        Map<String, Object> changedTime = new HashMap<>(historical);
        changedTime.put("quotes_time_end", "2026-11-27T11:00:00Z");
        rejected(new CoinMarketCapConfig(ReadonlyConfig.fromMap(changedTime)), frozen);
        CoinMarketCapSplit invalid = config.newSplit(CLOCK);
        invalid.offset = 0;
        rejected(config, invalid);

        CoinMarketCapSource source = new CoinMarketCapSource(ReadonlyConfig.fromMap(options));
        List<CoinMarketCapSplit> assignments = new ArrayList<>();
        Set<Integer> registered = new HashSet<>();
        SourceSplitEnumerator.Context<CoinMarketCapSplit> coordinator =
                enumeratorContext(registered, assignments);
        CoinMarketCapSplit pending;
        try (SourceSplitEnumerator<CoinMarketCapSplit, CoinMarketCapSplit> first =
                source.createEnumerator(coordinator)) {
            first.open();
            first.run();
            require(
                    first.currentUnassignedSplitSize() == 1 && assignments.isEmpty(),
                    "unassigned scan retained");
            pending = roundTrip(first.snapshotState(0L));
        }
        registered.add(0);
        try (SourceSplitEnumerator<CoinMarketCapSplit, CoinMarketCapSplit> restored =
                source.restoreEnumerator(coordinator, pending)) {
            restored.open();
            restored.run();
            restored.registerReader(0);
            require(
                    assignments.size() == 1 && restored.currentUnassignedSplitSize() == 0,
                    "restored coordinator assigns once");
        }
    }

    private static CoinMarketCapSplit roundTrip(CoinMarketCapSplit split) throws Exception {
        try (ObjectInputStream input =
                new ObjectInputStream(new ByteArrayInputStream(serialize(split)))) {
            return (CoinMarketCapSplit) input.readObject();
        }
    }

    private static void await(CoinMarketCapReader reader, Rows rows, Context context)
            throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (!context.done && System.nanoTime() < deadline) {
            reader.pollNext(rows);
            Thread.sleep(5);
        }
        require(context.done, "bounded reader must finish");
    }

    @SuppressWarnings("unchecked")
    private static SourceSplitEnumerator.Context<CoinMarketCapSplit> enumeratorContext(
            Set<Integer> readers, List<CoinMarketCapSplit> assignments) {
        return (SourceSplitEnumerator.Context<CoinMarketCapSplit>)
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
                                    assignments.add((CoinMarketCapSplit) args[1]);
                                    return null;
                                case "signalNoMoreSplits":
                                    return null;
                                default:
                                    throw new AssertionError(
                                            "Unexpected coordinator operation " + method.getName());
                            }
                        });
    }

    private static void terminal(CoinMarketCapConfig config, CoinMarketCapSplit split)
            throws Exception {
        Context done = new Context();
        try (CoinMarketCapReader reader = opened(config, done);
                ObjectInputStream in =
                        new ObjectInputStream(new ByteArrayInputStream(serialize(split)))) {
            reader.addSplits(List.of((CoinMarketCapSplit) in.readObject()));
            Rows rows = new Rows();
            reader.pollNext(rows);
            require(done.done && rows.values.isEmpty(), "terminal saved state needs no request");
        }
    }

    private static void rejected(CoinMarketCapConfig config, CoinMarketCapSplit split) {
        try (CoinMarketCapReader reader = opened(config, new Context())) {
            reader.addSplits(List.of(split));
        } catch (CoinMarketCapResource.Failure ex) {
            require(
                    ex.getMessage().contains("checkpoint"),
                    "checkpoint error must explain its scope");
            return;
        }
        throw new AssertionError("invalid position was accepted");
    }

    private static CoinMarketCapReader opened(CoinMarketCapConfig config, Context context) {
        CoinMarketCapReader reader = new CoinMarketCapReader(config, context);
        reader.open();
        return reader;
    }

    private static byte[] serialize(CoinMarketCapSplit split) throws Exception {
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
