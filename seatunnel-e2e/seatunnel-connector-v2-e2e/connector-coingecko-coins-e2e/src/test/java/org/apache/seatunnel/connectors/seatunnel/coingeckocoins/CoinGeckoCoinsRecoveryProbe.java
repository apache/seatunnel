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
package org.apache.seatunnel.connectors.seatunnel.coingeckocoins;

import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.event.EventListener;
import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceEvent;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.coingeckocoins.CoinGeckoCoinsSource.Split;
import org.apache.seatunnel.connectors.seatunnel.coingeckocoins.CoinGeckoCoinsSource.State;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * Checks whole-date publication, frozen availability and coordinator recovery in packaged code.
 *
 * <p>Clock injection tests the UTC 00:50 boundary without calling a real provider or changing time.
 */
public final class CoinGeckoCoinsRecoveryProbe {
    private static final Clock BEFORE = clock("2026-11-28T00:49:59Z");
    private static final Clock AFTER = clock("2026-11-28T00:50:00Z");

    private CoinGeckoCoinsRecoveryProbe() {}

    /**
     * Runs one container mode against the independent TLS peer using real packaged classes.
     *
     * <p>All transport work remains inside the integration-test container on GitHub CI.
     */
    public static void main(String[] args) throws Exception {
        String mode = args[1];
        Map<String, Object> options = new HashMap<>();
        options.put("resource", "history");
        options.put("coin_id", "bitcoin");
        options.put("start_date", "2026-11-26");
        options.put("max_attempts", 1);
        options.put("tls_trust_certificate", args[0]);
        if (mode.equals("resume")) {
            options.put("api_plan", "pro");
            options.put("access_key", "synthetic-coingecko-secret+/=");
            options.put("start_date", "2024-02-28");
            options.put("end_date", "2024-02-29");
        }
        if (mode.equals("default-empty")) {
            options.put("start_date", "2026-11-27");
        }
        CoinGeckoCoinsConfig config = new CoinGeckoCoinsConfig(ReadonlyConfig.fromMap(options));
        if (mode.equals("zero")) {
            zero(config, options);
            return;
        }
        Clock firstClock =
                mode.equals("clock-before") || mode.equals("default-empty") ? BEFORE : AFTER;
        Context done = new Context();
        Rows before = new Rows();
        Split saved;
        try (CoinGeckoCoinsReader reader = opened(config, done, firstClock)) {
            require(reader.snapshotState(0).isEmpty(), "unassigned reader has no state");
            reader.addSplits(List.of(new Split(config.scope)));
            if (mode.equals("default-empty")) {
                await(reader, before, done);
                require(before.values.isEmpty(), "unavailable omitted end is zero rows");
                terminal(config, reader.snapshotState(1).get(0));
                return;
            }
            long limit = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (before.values.isEmpty() && System.nanoTime() < limit) {
                reader.pollNext(before);
                Thread.sleep(5);
            }
            require(
                    before.values.size() == 1,
                    "one whole root must publish before its progress advances");
            LocalDate first =
                    mode.equals("resume") ? LocalDate.of(2024, 2, 28) : LocalDate.of(2026, 11, 26);
            exact(before.values.get(0), first);
            saved = roundTrip(reader.snapshotState(1).get(0));
            if (mode.equals("clock-before")) {
                require(
                        saved.finished && saved.nextDate == null && saved.endDate == null,
                        "00:49 admits only day before yesterday");
                terminal(config, saved);
                return;
            }
            require(
                    !saved.finished
                            && first.plusDays(1).equals(saved.nextDate)
                            && first.plusDays(1).equals(saved.endDate),
                    "published day advances atomically and end is frozen");
        }
        String bytes = new String(serialize(saved), StandardCharsets.ISO_8859_1);
        require(
                !bytes.contains("synthetic-coingecko-secret") && !bytes.contains("Bitcoin"),
                "checkpoint excludes credential and provider body");
        Context resumed = new Context();
        Rows after = new Rows();
        try (CoinGeckoCoinsReader reader = opened(config, resumed, clock("2026-12-10T12:00:00Z"))) {
            reader.addSplits(List.of(saved));
            await(reader, after, resumed);
            require(
                    after.values.size() == 1,
                    "restored end must not move forward with the wall clock");
            exact(after.values.get(0), saved.nextDate);
            terminal(config, reader.snapshotState(2).get(0));
        }
    }

    private static void exact(SeaTunnelRow row, LocalDate date) {
        require(
                row.getArity() == 4
                        && "bitcoin".equals(row.getField(0))
                        && date.toString().equals(row.getField(1))
                        && row.getField(2) == null
                        && "{\"id\":\"bitcoin\",\"symbol\":\"btc\",\"name\":\"Bitcoin\"}"
                                .equals(row.getField(3)),
                "all four columns and native root remain exact");
    }

    private static void zero(CoinGeckoCoinsConfig config, Map<String, Object> options)
            throws Exception {
        terminal(config, new Split(config.scope, null, null, true));
        Context idle = new Context();
        try (CoinGeckoCoinsReader reader = opened(config, idle, AFTER)) {
            reader.handleNoMoreSplits();
            reader.pollNext(new Rows());
            require(
                    idle.done && reader.snapshotState(0).isEmpty(),
                    "unassigned EOF has no I/O or state");
        }
        try (CoinGeckoCoinsReader reader =
                new CoinGeckoCoinsReader(config, new Context(), "fixture", AFTER)) {
            reader.cancel();
            reader.open();
            reader.addSplits(List.of(new Split(config.scope)));
            Rows rows = new Rows();
            reader.pollNext(rows);
            require(rows.values.isEmpty(), "cancellation before open remains sticky");
        }
        for (String key :
                List.of(
                        "coin_id",
                        "api_plan",
                        "resource",
                        "start_date",
                        "end_date",
                        "max_history_days")) {
            Map<String, Object> changed = new HashMap<>(options);
            switch (key) {
                case "coin_id":
                    changed.put(key, "ethereum");
                    break;
                case "api_plan":
                    changed.put(key, "demo");
                    changed.put("access_key", "different-secret");
                    break;
                case "resource":
                    changed.put(key, "market_chart");
                    changed.put("vs_currency", "usd");
                    break;
                case "start_date":
                    changed.put(key, "2026-11-25");
                    break;
                case "end_date":
                    changed.put(key, "2026-11-26");
                    break;
                default:
                    changed.put(key, 2);
            }
            reject(
                    new CoinGeckoCoinsConfig(ReadonlyConfig.fromMap(changed)),
                    new Split(config.scope));
        }
        reject(config, new Split(config.scope, LocalDate.of(2026, 11, 26), null, false));
        reject(
                config,
                new Split(
                        config.scope,
                        LocalDate.of(2026, 11, 25),
                        LocalDate.of(2026, 11, 26),
                        false));
        reject(
                config,
                new Split(
                        config.scope,
                        LocalDate.of(2026, 11, 27),
                        LocalDate.of(2026, 11, 26),
                        false));
        reject(
                config,
                new Split(
                        config.scope,
                        LocalDate.of(2026, 11, 26),
                        LocalDate.of(2026, 11, 26),
                        true));
        CoinGeckoCoinsSource source = new CoinGeckoCoinsSource(config);
        List<Split> assignments = new ArrayList<>();
        Set<Integer> registered = new HashSet<>();
        SourceSplitEnumerator.Context<Split> context = enumeratorContext(registered, assignments);
        State pending;
        try (SourceSplitEnumerator<Split, State> enumerator = source.createEnumerator(context)) {
            enumerator.open();
            enumerator.run();
            require(
                    enumerator.currentUnassignedSplitSize() == 1 && assignments.isEmpty(),
                    "unregistered scan remains pending");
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
                    "restored coordinator assigns exactly once");
            registered.clear();
            enumerator.addSplitsBack(List.of(assignments.get(0)), 0);
            require(
                    enumerator.currentUnassignedSplitSize() == 1,
                    "returned split is retained until reader registration");
            registered.add(0);
            enumerator.registerReader(0);
            require(
                    assignments.size() == 2 && enumerator.currentUnassignedSplitSize() == 0,
                    "returned traversal reassigns once");
        }
    }

    private static void terminal(CoinGeckoCoinsConfig config, Split split) throws Exception {
        Context done = new Context();
        Rows rows = new Rows();
        try (CoinGeckoCoinsReader reader = opened(config, done, AFTER)) {
            reader.addSplits(List.of(roundTrip(split)));
            reader.pollNext(rows);
            require(
                    done.done && rows.values.isEmpty(),
                    "terminal state has no network or duplicate row");
        }
    }

    private static void reject(CoinGeckoCoinsConfig config, Split split) {
        try (CoinGeckoCoinsReader reader = opened(config, new Context(), AFTER)) {
            reader.addSplits(List.of(split));
        } catch (IllegalArgumentException error) {
            require(
                    error.getMessage().contains("checkpoint"),
                    "scope failure explains invalid checkpoint");
            return;
        }
        throw new AssertionError("invalid checkpoint was accepted");
    }

    private static CoinGeckoCoinsReader opened(
            CoinGeckoCoinsConfig config, Context context, Clock clock) {
        CoinGeckoCoinsReader reader = new CoinGeckoCoinsReader(config, context, "fixture", clock);
        reader.open();
        return reader;
    }

    private static Clock clock(String instant) {
        return Clock.fixed(Instant.parse(instant), ZoneOffset.UTC);
    }

    private static void await(CoinGeckoCoinsReader reader, Rows rows, Context done)
            throws Exception {
        long limit = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (!done.done && System.nanoTime() < limit) {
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
