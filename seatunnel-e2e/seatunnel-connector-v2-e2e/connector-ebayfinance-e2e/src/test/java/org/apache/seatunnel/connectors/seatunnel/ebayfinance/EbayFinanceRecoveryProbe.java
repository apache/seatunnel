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
package org.apache.seatunnel.connectors.seatunnel.ebayfinance;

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
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Checks serialized 32-of-33 publication against the packaged native resource reader.
 *
 * <p>Engine savepoints separately cover committed resource, offset and terminal transitions.
 */
public final class EbayFinanceRecoveryProbe {
    private EbayFinanceRecoveryProbe() {}

    /**
     * Exercises native list-page recovery against an independent HTTPS export service.
     *
     * <p>The probe loads the packaged reader and compares exact rows and immutable checkpoint
     * copies.
     */
    public static void main(String[] args) throws Exception {
        String mode = args[1];
        Map<String, Object> options = new HashMap<>();
        options.put("client_id", "synthetic-ebayfinance-access");
        options.put("refresh_token", "synthetic-refresh+/=^#");
        options.put("client_secret", "synthetic-ebayfinance-secret+/=");
        options.put("tls_trust_certificate", Files.readString(Path.of(args[0])));
        options.put("resources", List.of("transactions"));
        options.put("start_date", "2024-02-29T00:00:00Z");
        if (!mode.equals("frozen")) options.put("end_date", "2024-03-01T00:00:00Z");
        options.put("page_size", 50);
        options.put("max_retries", 0);
        EbayFinanceConfig config = new EbayFinanceConfig(ReadonlyConfig.fromMap(options));
        if (mode.equals("zero")) {
            zero(config, options);
            return;
        }
        Rows before = new Rows();
        EbayFinanceSplit saved,
                assigned =
                        config.newSplit(
                                mode.equals("frozen")
                                        ? Instant.parse("2024-03-01T00:00:00Z")
                                        : Instant.now());
        Instant fixed = assigned.end;
        try (EbayFinanceReader reader = opened(config, new Context())) {
            require(reader.snapshotState(0).isEmpty(), "unassigned source has no progress");
            List<EbayFinanceSplit> assignments = new ArrayList<>();
            assignments.add(assigned);
            reader.addSplits(assignments);
            assignments.clear();
            assigned.resourceIndex = 999;
            assigned.row = 31;
            EbayFinanceSplit early = reader.snapshotState(0).get(0);
            early.resourceIndex = 999;
            early.row = 31;
            require(
                    reader.snapshotState(0).get(0).resourceIndex == 0
                            && reader.snapshotState(0).get(0).row == 0,
                    "assignment and snapshot mutations cannot corrupt internal state");
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (before.values.size() < 32 && System.nanoTime() - until < 0) {
                reader.pollNext(before);
                Thread.sleep(5);
            }
            require(
                    before.values.size() == 32,
                    "only the thirty-third matching native row remains unpublished");
            for (int i = 0; i < 32; i++) exact(before.values.get(i), i + 1);
            saved = roundTrip(reader.snapshotState(1).get(0));
            require(
                    saved.row == 32
                            && saved.digest != null
                            && saved.offset == 0
                            && saved.pageCount == 0
                            && saved.resourceIndex == 0
                            && saved.end.equals(fixed),
                    "partial checkpoint saves original page cursor fingerprint and frozen window");
            reader.notifyCheckpointComplete(1);
        }
        String serialized = new String(serialize(saved), StandardCharsets.ISO_8859_1);
        require(
                !serialized.contains("synthetic-ebayfinance-access")
                        && !serialized.contains("synthetic-ebayfinance-secret")
                        && !serialized.contains("v^1.1#synthetic-ebay-user-token")
                        && !serialized.contains("synthetic-refresh")
                        && !serialized.contains("synthetic-response-record")
                        && !serialized.contains("BEGIN CERTIFICATE"),
                "checkpoint excludes token raw records and trust material");
        if (mode.equals("frozen")) {
            Thread.sleep(5);
            EbayFinanceConfig reopened = new EbayFinanceConfig(ReadonlyConfig.fromMap(options));
            require(
                    reopened.newSplit(Instant.now()).end.isAfter(saved.end),
                    "new jobs sample a later upper while restore retains the saved upper");
            config = reopened;
        }
        Rows after = new Rows();
        Context context = new Context();
        boolean rejected = false;
        try (EbayFinanceReader reader = opened(config, context)) {
            reader.addSplits(List.of(saved));
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (!context.done && System.nanoTime() - until < 0) {
                reader.pollNext(after);
                Thread.sleep(5);
            }
            require(
                    !mode.startsWith("changed-") && !mode.equals("filtered-change"),
                    "changed complete page cannot be accepted");
            require(
                    context.done && after.values.size() == 1,
                    "restore emits exactly one unpublished row and completes the native cursor");
            exact(after.values.get(0), 33);
            EbayFinanceSplit finished = reader.snapshotState(2).get(0);
            require(
                    finished.resourceIndex == config.resources.size()
                            && finished.end.equals(saved.end)
                            && finished.offset == 0
                            && finished.row == 0
                            && finished.digest == null
                            && finished.sliceStart.equals(config.start),
                    "terminal state drops page-local progress and keeps the exact window");
            terminal(config, finished);
        } catch (EbayFinanceException mismatch) {
            require(
                    mode.startsWith("changed-") || mode.equals("filtered-change"),
                    "unexpected recovery failure");
            require(
                    mismatch.getMessage().contains("checkpoint page changed before replay")
                            && after.values.isEmpty(),
                    "changed emitted unpublished or filtered raw page rejected before suffix");
            rejected = true;
        }
        require(
                rejected == (mode.startsWith("changed-") || mode.equals("filtered-change")),
                "exact recovery disposition");
    }

    private static void exact(SeaTunnelRow row, long id) {
        String expectedId = "tx-" + id;
        require(
                row.getArity() == 5
                        && "transactions".equals(row.getField(0))
                        && expectedId.equals(row.getField(1))
                        && "SALE".equals(row.getField(2))
                        && "2024-02-29T00:00:00Z".equals(row.getField(3))
                        && row.getField(4).toString().contains(expectedId)
                        && row.getField(4).toString().contains("synthetic-response-record")
                        && row.getRowKind() == RowKind.INSERT
                        && TablePath.DEFAULT.getFullName().equals(row.getTableId()),
                "exact native transaction identity type UTC time complete record RowKind and table");
    }

    private static void zero(EbayFinanceConfig config, Map<String, Object> options)
            throws Exception {
        EbayFinanceSplit complete = config.newSplit(Instant.now());
        complete.resourceIndex = config.resources.size();
        terminal(config, complete);
        Context context = new Context();
        Rows rows = new Rows();
        try (EbayFinanceReader reader = opened(config, context)) {
            reader.handleNoMoreSplits();
            reader.pollNext(rows);
            require(
                    context.done && rows.values.isEmpty() && reader.snapshotState(0).isEmpty(),
                    "unassigned completed reader opens no request");
        }
        try (EbayFinanceReader reader = opened(config, new Context())) {
            reader.cancel();
            reader.open();
            reader.addSplits(List.of(config.newSplit(Instant.now())));
            reader.pollNext(rows);
            require(rows.values.isEmpty(), "canceled before assignment remains quiescent");
        }
        for (String key :
                List.of(
                        "client_id",
                        "refresh_token",
                        "resources",
                        "page_size",
                        "start_date",
                        "end_date",
                        "environment",
                        "marketplace_id",
                        "window_days")) {
            Map<String, Object> changed = new HashMap<>(options);
            changed.put(
                    key,
                    key.equals("resources")
                            ? List.of("payouts")
                            : key.equals("page_size")
                                    ? 40
                                    : key.equals("window_days")
                                            ? 1
                                            : key.equals("start_date")
                                                    ? "2024-02-28T00:00:00Z"
                                                    : key.equals("end_date")
                                                            ? "2024-03-02T00:00:00Z"
                                                            : key.equals("environment")
                                                                    ? "sandbox"
                                                                    : key.equals("marketplace_id")
                                                                            ? "EBAY_DE"
                                                                            : "other-synthetic-identity");
            EbayFinanceConfig other = new EbayFinanceConfig(ReadonlyConfig.fromMap(changed));
            boolean rejected = false;
            try (EbayFinanceReader reader = opened(other, new Context())) {
                try {
                    reader.addSplits(List.of(config.newSplit(Instant.now())));
                } catch (IllegalArgumentException mismatch) {
                    require(mismatch.getMessage().contains("checkpoint"), "scope diagnostic");
                    rejected = true;
                }
            }
            require(
                    rejected,
                    "changed seller application environment date slice or resource scope fails before a token request");
        }
        EbayFinanceSplit broken = config.newSplit(Instant.now());
        broken.row = 1;
        boolean rejected = false;
        try (EbayFinanceReader reader = opened(config, new Context())) {
            try {
                reader.addSplits(List.of(broken));
            } catch (IllegalArgumentException invalid) {
                rejected = true;
            }
        }
        require(rejected, "partial row without digest is not a valid checkpoint");
        Map<String, Object> rotated = new HashMap<>(options);
        rotated.put("client_secret", "synthetic-rotated-ebayfinance-secret");
        terminal(new EbayFinanceConfig(ReadonlyConfig.fromMap(rotated)), complete);
        for (int kind = 0; kind < 5; kind++) {
            EbayFinanceSplit invalid = config.newSplit(Instant.now());
            if (kind == 0) invalid.offset = -1;
            if (kind == 1) invalid.sliceStart = invalid.sliceStart.plusMillis(1);
            if (kind == 2) invalid.digest = "d".repeat(43);
            if (kind == 3) invalid.pageCount = -1;
            if (kind == 4) invalid.resourceIndex = config.resources.size() + 1;
            boolean invalidRejected = false;
            try (EbayFinanceReader reader = opened(config, new Context())) {
                try {
                    reader.addSplits(List.of(invalid));
                } catch (IllegalArgumentException mismatch) {
                    invalidRejected = true;
                }
            }
            require(
                    invalidRejected,
                    "malformed page and date-slice positions fail before authentication");
        }
        Map<String, Object> empty = new HashMap<>(options);
        empty.put("start_date", "2100-01-01T00:00:00Z");
        empty.remove("end_date");
        EbayFinanceConfig future = new EbayFinanceConfig(ReadonlyConfig.fromMap(empty));
        terminal(future, future.newSplit(Instant.parse("2026-11-28T00:00:00Z")));
    }

    private static void terminal(EbayFinanceConfig config, EbayFinanceSplit split)
            throws Exception {
        Rows rows = new Rows();
        Context context = new Context();
        try (EbayFinanceReader reader = opened(config, context)) {
            reader.addSplits(List.of(roundTrip(split)));
            reader.pollNext(rows);
            require(
                    context.done && rows.values.isEmpty(),
                    "terminal restore makes zero HTTPS calls");
        }
    }

    private static EbayFinanceReader opened(EbayFinanceConfig config, Context context) {
        EbayFinanceReader reader = new EbayFinanceReader(config, context);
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
