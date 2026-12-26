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
package org.apache.seatunnel.connectors.seatunnel.coinapi;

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
public final class CoinApiRecoveryProbe {
    private static final Instant CLOCK = Instant.parse("2026-11-27T12:00:00.123456789Z");

    private CoinApiRecoveryProbe() {}

    /**
     * Restores a published child prefix, changed raw parent and child pages, and scoped lifecycle
     * positions.
     *
     * <p>No checkpoint contains the workspace credential or the original provider payload.
     */
    public static void main(String[] args) throws Exception {
        String mode = args[1];
        boolean filtered = mode.equals("changed-filtered");
        Map<String, Object> options = new HashMap<>();
        options.put("token", "synthetic-market-fixture:+&=/%?");
        options.put("symbol_id", "FIXTURE_SPOT_ASSET_USD");
        options.put("start_date", filtered ? "2024-02-01T00:00:01Z" : "2024-02-01T00:00:00Z");
        options.put("end_date", "2024-02-01T00:00:04Z");
        options.put(
                "resources",
                List.of(filtered ? "ohlcv_historical_data" : "quotes_historical_data"));
        if (filtered) {
            options.put("period", "1SEC");
        }
        options.put("tls_trust_certificate", Files.readString(Path.of(args[0])));
        options.put("max_retries", 0);
        options.put("limit", 50);
        CoinApiConfig config = new CoinApiConfig(ReadonlyConfig.fromMap(options));
        if (mode.equals("zero")) {
            zero(config, options);
            return;
        }

        int prefix = filtered ? 1 : 32;
        Rows before = new Rows();
        CoinApiSplit saved;
        try (CoinApiReader reader = opened(config, new Context())) {
            require(reader.snapshotState(0L).isEmpty(), "unassigned state must remain empty");
            reader.addSplits(List.of(config.newSplit(CLOCK)));
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (before.values.size() < prefix && System.nanoTime() < deadline) {
                reader.pollNext(before);
                Thread.sleep(5);
            }
            require(before.values.size() == prefix, "exact prefix must precede checkpoint");
            saved = roundTrip(reader.snapshotState(1L).get(0));
            require(
                    saved.row == prefix
                            && saved.windowsRead == 1
                            && saved.resourceIndex == 0
                            && saved.digest != null
                            && config.start.equals(saved.current.start)
                            && config.end.equals(saved.current.end)
                            && config.end.equals(saved.upperBound),
                    "row and window savepoint must advance with publication");
        }
        String encoded = new String(serialize(saved), StandardCharsets.ISO_8859_1);
        require(
                !encoded.contains("synthetic-market-fixture")
                        && !encoded.contains("synthetic-response-record")
                        && !encoded.contains("FIXTURE_SPOT_ASSET_USD"),
                "state must omit provider records and credentials");

        Rows after = new Rows();
        Context done = new Context();
        boolean rejected = false;
        try (CoinApiReader reader = opened(config, done)) {
            reader.addSplits(List.of(saved));
            await(reader, after, done);
            require(
                    mode.equals("resume") && after.values.size() == 1,
                    "only one exact suffix is pending");
            SeaTunnelRow row = after.values.get(0);
            require(
                    row.getArity() == 5
                            && "quotes_historical_data".equals(row.getField(0))
                            && row.getField(1) == null
                            && "FIXTURE_SPOT_ASSET_USD".equals(row.getField(2))
                            && "2024-02-01T00:00:00.0000033Z".equals(row.getField(3))
                            && "{\"symbol_id\":\"FIXTURE_SPOT_ASSET_USD\",\"time_exchange\":\"2024-02-01T00:00:00.0000033Z\",\"time_coinapi\":\"2024-02-02T00:00:00.8765432Z\",\"bid_price\":1.200,\"description\":\"synthetic-response-record\"}"
                                    .equals(row.getField(4)),
                    "all five suffix columns must survive");
            terminal(config, reader.snapshotState(2L).get(0));
        } catch (CoinApiResource.Failure ex) {
            require(
                    mode.startsWith("changed") && ex.getMessage().contains("changed before replay"),
                    "changed raw window must fail verification");
            require(after.values.isEmpty(), "invalid replay must publish no suffix");
            rejected = true;
        }
        require(rejected == mode.startsWith("changed"), "expected replay disposition must occur");
    }

    private static void zero(CoinApiConfig config, Map<String, Object> options) throws Exception {
        Map<String, Object> empty = new HashMap<>(options);
        empty.put("end_date", options.get("start_date"));
        CoinApiConfig emptyRange = new CoinApiConfig(ReadonlyConfig.fromMap(empty));
        terminal(emptyRange, emptyRange.newSplit(CLOCK));
        Map<String, Object> dynamic = new HashMap<>(options);
        dynamic.remove("end_date");
        CoinApiConfig dynamicConfig = new CoinApiConfig(ReadonlyConfig.fromMap(dynamic));
        CoinApiSplit original = roundTrip(dynamicConfig.newSplit(CLOCK));
        original.validate(dynamicConfig);
        require(
                Instant.parse("2026-11-27T12:00:00.1234567Z").equals(original.upperBound),
                "the default upper bound must freeze 100ns precision");
        Instant later = CLOCK.plusSeconds(123L);
        require(
                dynamicConfig.newSplit(later).upperBound.isAfter(original.upperBound),
                "a later clock only changes a new plan");

        Context idle = new Context();
        try (CoinApiReader reader = opened(config, idle)) {
            reader.handleNoMoreSplits();
            reader.pollNext(new Rows());
            require(
                    idle.done && reader.snapshotState(0L).isEmpty(),
                    "unassigned EOF must stay quiet");
        }
        try (CoinApiReader reader = new CoinApiReader(config, new Context())) {
            reader.cancel();
            reader.open();
            reader.addSplits(List.of(config.newSplit(CLOCK)));
            Rows rows = new Rows();
            reader.pollNext(rows);
            require(rows.values.isEmpty(), "cancel before open remains sticky");
        }
        Map<String, Object> changedValues = new HashMap<>();
        changedValues.put("token", "different-synthetic-token");
        changedValues.put("resources", List.of("trades_historical_data"));
        changedValues.put("limit", 40);
        changedValues.put("start_date", "2024-02-01T00:00:01Z");
        changedValues.put("end_date", "2024-02-01T00:00:03Z");
        changedValues.put("max_slice_seconds", 1);
        changedValues.put("symbol_id", "DIFFERENT_SYNTHETIC_SYMBOL");
        for (Map.Entry<String, Object> field : changedValues.entrySet()) {
            Map<String, Object> changed = new HashMap<>(options);
            changed.put(field.getKey(), field.getValue());
            rejected(new CoinApiConfig(ReadonlyConfig.fromMap(changed)), config.newSplit(CLOCK));
        }
        CoinApiSplit invalid = config.newSplit(CLOCK);
        invalid.row = -1;
        rejected(config, invalid);
        CoinApiSource source = new CoinApiSource(ReadonlyConfig.fromMap(options));
        List<CoinApiSplit> assignments = new ArrayList<>();
        Set<Integer> registered = new HashSet<>();
        SourceSplitEnumerator.Context<CoinApiSplit> coordinator =
                enumeratorContext(registered, assignments);
        CoinApiSplit pending;
        try (SourceSplitEnumerator<CoinApiSplit, CoinApiSplit> first =
                source.createEnumerator(coordinator)) {
            first.open();
            first.run();
            require(
                    first.currentUnassignedSplitSize() == 1 && assignments.isEmpty(),
                    "unassigned scan retained");
            pending = roundTrip(first.snapshotState(0L));
        }
        registered.add(0);
        try (SourceSplitEnumerator<CoinApiSplit, CoinApiSplit> restored =
                source.restoreEnumerator(coordinator, pending)) {
            restored.open();
            restored.run();
            restored.registerReader(0);
            require(
                    assignments.size() == 1 && restored.currentUnassignedSplitSize() == 0,
                    "restored coordinator assigns once");
        }
    }

    private static CoinApiSplit roundTrip(CoinApiSplit split) throws Exception {
        try (ObjectInputStream input =
                new ObjectInputStream(new ByteArrayInputStream(serialize(split)))) {
            return (CoinApiSplit) input.readObject();
        }
    }

    private static void await(CoinApiReader reader, Rows rows, Context context) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (!context.done && System.nanoTime() < deadline) {
            reader.pollNext(rows);
            Thread.sleep(5);
        }
        require(context.done, "bounded reader must finish");
    }

    @SuppressWarnings("unchecked")
    private static SourceSplitEnumerator.Context<CoinApiSplit> enumeratorContext(
            Set<Integer> readers, List<CoinApiSplit> assignments) {
        return (SourceSplitEnumerator.Context<CoinApiSplit>)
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
                                    assignments.add((CoinApiSplit) args[1]);
                                    return null;
                                case "signalNoMoreSplits":
                                    return null;
                                default:
                                    throw new AssertionError(
                                            "Unexpected coordinator operation " + method.getName());
                            }
                        });
    }

    private static void terminal(CoinApiConfig config, CoinApiSplit split) throws Exception {
        Context done = new Context();
        try (CoinApiReader reader = opened(config, done);
                ObjectInputStream in =
                        new ObjectInputStream(new ByteArrayInputStream(serialize(split)))) {
            reader.addSplits(List.of((CoinApiSplit) in.readObject()));
            Rows rows = new Rows();
            reader.pollNext(rows);
            require(done.done && rows.values.isEmpty(), "terminal saved state needs no request");
        }
    }

    private static void rejected(CoinApiConfig config, CoinApiSplit split) {
        try (CoinApiReader reader = opened(config, new Context())) {
            reader.addSplits(List.of(split));
        } catch (CoinApiResource.Failure ex) {
            require(
                    ex.getMessage().contains("checkpoint"),
                    "checkpoint error must explain its scope");
            return;
        }
        throw new AssertionError("invalid position was accepted");
    }

    private static CoinApiReader opened(CoinApiConfig config, Context context) {
        CoinApiReader reader = new CoinApiReader(config, context);
        reader.open();
        return reader;
    }

    private static byte[] serialize(CoinApiSplit split) throws Exception {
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
