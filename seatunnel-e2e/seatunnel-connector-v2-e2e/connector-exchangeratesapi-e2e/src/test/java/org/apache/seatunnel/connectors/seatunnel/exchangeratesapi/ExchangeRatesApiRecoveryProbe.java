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
package org.apache.seatunnel.connectors.seatunnel.exchangeratesapi;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;

import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.event.EventListener;
import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceEvent;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.type.RowKind;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

/**
 * Exercises frozen UTC windows and serialized daily/snapshot recovery with the packaged reader.
 *
 * <p>Each quote is published atomically; engine tests separately save in-flight requests.
 */
public final class ExchangeRatesApiRecoveryProbe {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final LocalDate FIRST = LocalDate.of(2024, 2, 29),
            LAST = LocalDate.of(2024, 3, 1),
            TODAY = LocalDate.of(2024, 3, 2);

    private ExchangeRatesApiRecoveryProbe() {}

    /**
     * Loads the real packaged connector and verifies exact quote rows and serialized progress.
     *
     * <p>The independent peer checks every requested path, query and credential header.
     */
    public static void main(String[] args) throws Exception {
        String mode = args[1];
        Map<String, Object> options = new HashMap<>();
        options.put("access_key", "synthetic-exchangeratesapi-key+/=^#");
        options.put("start_date", FIRST.toString());
        options.put("end_date", LAST.toString());
        options.put("tls_trust_certificate", Files.readString(Path.of(args[0])));
        options.put("max_retries", 0);
        if (mode.equals("frozen-upper")) options.remove("end_date");
        if (mode.equals("latest-terminal") || mode.equals("filtered-latest"))
            options.put("mode", "latest");
        if (mode.equals("filtered-latest")) options.put("start_date", LAST.toString());
        if (mode.equals("weekend-skip")) {
            options.put("start_date", LAST.toString());
            options.put("end_date", "2024-03-04");
        }
        ExchangeRatesApiConfig config = new ExchangeRatesApiConfig(ReadonlyConfig.fromMap(options));
        if (mode.equals("zero")) {
            zero(config, options);
            return;
        }
        LocalDate today = mode.equals("weekend-skip") ? LocalDate.of(2024, 3, 5) : TODAY;
        Rows before = new Rows();
        ExchangeRatesApiSplit assigned = config.newSplit(today), saved;
        try (ExchangeRatesApiReader reader = opened(config, new Context())) {
            require(reader.snapshotState(0).isEmpty(), "unassigned state is empty");
            List<ExchangeRatesApiSplit> assignments = new ArrayList<>();
            assignments.add(assigned);
            reader.addSplits(assignments);
            assignments.clear();
            assigned.next = LocalDate.MIN;
            ExchangeRatesApiSplit early = reader.snapshotState(0).get(0);
            early.next = LocalDate.MIN;
            require(
                    reader.snapshotState(0).get(0).next.equals(config.start),
                    "assignment and snapshot copies isolate progress");
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (!reader.snapshotState(0).get(0).done
                    && before.values.isEmpty()
                    && System.nanoTime() - until < 0) {
                reader.pollNext(before);
                Thread.sleep(5);
            }
            if (mode.equals("filtered-latest"))
                require(before.values.isEmpty(), "native quote outside window produces zero rows");
            else {
                require(before.values.size() == 1, "one atomic quote");
                exact(
                        before.values.get(0),
                        config.latest ? null : config.start.toString(),
                        config.start.toString(),
                        1);
            }
            saved = roundTrip(reader.snapshotState(1).get(0));
            reader.notifyCheckpointComplete(1);
            require(
                    saved.today.equals(today) && saved.end.equals(config.expectedEnd(today)),
                    "frozen UTC metadata survives serialization");
            if (!config.latest)
                require(
                        !saved.done && saved.next.equals(config.end == null ? LAST : config.end),
                        "snapshot targets the exact remaining eligible date");
            else require(saved.done, "latest snapshot is terminal even when filtered");
        }
        String serialized = new String(serialize(saved), StandardCharsets.ISO_8859_1);
        require(
                !serialized.contains("synthetic-exchangeratesapi-key")
                        && !serialized.contains("synthetic-response-record")
                        && !serialized.contains("BEGIN CERTIFICATE"),
                "checkpoint excludes key quotes and trust material");
        if (mode.equals("frozen-upper")) {
            ExchangeRatesApiSplit fresh = config.newSplit(LocalDate.of(2026, 1, 1));
            require(
                    fresh.end.equals(LocalDate.of(2025, 12, 31)) && !fresh.end.equals(saved.end),
                    "fresh enumeration advances while restored window remains frozen");
        }
        Rows after = new Rows();
        Context context = new Context();
        ExchangeRatesApiSplit finished;
        try (ExchangeRatesApiReader reader = opened(config, context)) {
            reader.addSplits(List.of(saved));
            saved.next = LocalDate.MIN;
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (!context.done && System.nanoTime() - until < 0) {
                reader.pollNext(after);
                Thread.sleep(5);
            }
            require(context.done, "restored bounded scan completes");
            if (config.latest)
                require(after.values.isEmpty(), "terminal latest scan never refetches");
            else {
                require(after.values.size() == 1, "only uncommitted daily suffix is emitted");
                exact(
                        after.values.get(0),
                        config.expectedEnd(today).toString(),
                        config.expectedEnd(today).toString(),
                        2);
            }
            finished = reader.snapshotState(2).get(0);
            require(
                    finished.done && finished.next.equals(finished.end.plusDays(1)),
                    "canonical terminal progress");
        }
        terminal(config, finished);
    }

    private static void exact(SeaTunnelRow row, String requested, String date, int value)
            throws Exception {
        JsonNode raw = JSON.readTree(row.getField(4).toString());
        require(
                row.getArity() == 5
                        && "exchange_rates".equals(row.getField(0))
                        && Objects.equals(requested, row.getField(1))
                        && date.equals(row.getField(2))
                        && "EUR".equals(row.getField(3))
                        && date.equals(raw.path("date").textValue())
                        && raw.path("rates").path("USD").intValue() == value
                        && "synthetic-response-record".equals(raw.path("marker").textValue())
                        && row.getRowKind() == RowKind.INSERT
                        && TablePath.DEFAULT.getFullName().equals(row.getTableId()),
                "exact native quote date base record RowKind and table");
    }

    private static void zero(ExchangeRatesApiConfig config, Map<String, Object> options)
            throws Exception {
        ExchangeRatesApiSplit complete = config.newSplit(TODAY);
        complete.done = true;
        complete.next = complete.end.plusDays(1);
        terminal(config, complete);
        Rows rows = new Rows();
        Context empty = new Context();
        try (ExchangeRatesApiReader reader = opened(config, empty)) {
            reader.handleNoMoreSplits();
            reader.pollNext(rows);
            require(
                    empty.done && rows.values.isEmpty() && reader.snapshotState(0).isEmpty(),
                    "unassigned completed reader is quiescent");
        }
        try (ExchangeRatesApiReader reader = opened(config, new Context())) {
            reader.cancel();
            reader.open();
            reader.addSplits(List.of(config.newSplit(TODAY)));
            reader.pollNext(rows);
            require(rows.values.isEmpty(), "pre-canceled reader never starts HTTP");
        }
        Context idle =
                new Context() {
                    @Override
                    public int getIndexOfSubtask() {
                        return 1;
                    }
                };
        try (ExchangeRatesApiReader reader = opened(config, idle)) {
            reader.handleNoMoreSplits();
            reader.pollNext(rows);
            require(idle.done && rows.values.isEmpty(), "idle reader completes without HTTP");
        }
        Map<String, Object> weekend = new HashMap<>(options);
        weekend.put("start_date", "2024-03-02");
        weekend.put("end_date", "2024-03-03");
        ExchangeRatesApiConfig weekends =
                new ExchangeRatesApiConfig(ReadonlyConfig.fromMap(weekend));
        terminal(weekends, weekends.newSplit(LocalDate.of(2024, 3, 4)));
        Map<String, Object> future = new HashMap<>(options);
        future.put("start_date", "9999-12-31");
        future.remove("end_date");
        ExchangeRatesApiConfig noHistory =
                new ExchangeRatesApiConfig(ReadonlyConfig.fromMap(future));
        terminal(noHistory, noHistory.newSplit(TODAY));
        for (String key :
                List.of(
                        "access_key",
                        "mode",
                        "base",
                        "symbols",
                        "ignore_weekends",
                        "start_date",
                        "end_date")) {
            Map<String, Object> changed = new HashMap<>(options);
            changed.put(
                    key,
                    key.equals("symbols")
                            ? List.of("USD")
                            : key.equals("ignore_weekends")
                                    ? false
                                    : key.equals("mode")
                                            ? "latest"
                                            : key.equals("base")
                                                    ? "USD"
                                                    : key.equals("start_date")
                                                            ? "2024-02-28"
                                                            : key.equals("end_date")
                                                                    ? "2024-02-29"
                                                                    : "another-key");
            reject(
                    new ExchangeRatesApiConfig(ReadonlyConfig.fromMap(changed)),
                    config.newSplit(TODAY));
        }
        for (int kind = 0; kind < 8; kind++) {
            ExchangeRatesApiSplit good = config.newSplit(TODAY), bad = good.copy();
            if (kind == 0) bad.next = null;
            if (kind == 1) bad.next = config.start.minusDays(1);
            if (kind == 2) bad.next = good.end.plusDays(1);
            if (kind == 3) bad.done = true;
            if (kind == 4) bad = new ExchangeRatesApiSplit(good.scope, null, good.end, good.next);
            if (kind == 5)
                bad =
                        new ExchangeRatesApiSplit(
                                good.scope, good.today, good.end.minusDays(1), good.next);
            if (kind == 6)
                bad = new ExchangeRatesApiSplit("changed", good.today, good.end, good.next);
            if (kind == 7)
                bad =
                        new ExchangeRatesApiSplit(
                                good.scope, good.today.plusDays(1), good.end, good.next);
            reject(config, bad);
        }
    }

    private static void reject(ExchangeRatesApiConfig config, ExchangeRatesApiSplit bad)
            throws Exception {
        boolean rejected = false;
        try (ExchangeRatesApiReader reader = opened(config, new Context())) {
            try {
                reader.addSplits(List.of(bad));
            } catch (IllegalArgumentException invalid) {
                rejected = true;
            }
        }
        require(rejected, "changed scope or malformed progress must fail before HTTP");
    }

    private static void terminal(ExchangeRatesApiConfig config, ExchangeRatesApiSplit split)
            throws Exception {
        Rows rows = new Rows();
        Context context = new Context();
        try (ExchangeRatesApiReader reader = opened(config, context)) {
            reader.addSplits(List.of(roundTrip(split)));
            reader.pollNext(rows);
            require(
                    context.done && rows.values.isEmpty(),
                    "terminal restore performs zero HTTPS calls");
        }
    }

    private static ExchangeRatesApiReader opened(ExchangeRatesApiConfig config, Context context) {
        ExchangeRatesApiReader reader = new ExchangeRatesApiReader(config, context);
        reader.open();
        return reader;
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

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError(message);
        }
    }

    /**
     * Collects native rows under the same publication lock as an engine task.
     *
     * <p>The probe observes the packaged reader rather than duplicating its page algorithm.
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
    private static class Context implements SourceReader.Context {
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
