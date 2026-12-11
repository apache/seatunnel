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
package org.apache.seatunnel.connectors.seatunnel.facebookpages;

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
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Verifies exact partial Graph output, immutable frozen windows and changed-response rejection.
 *
 * <p>The probe loads production jars; actual engine savepoints independently cover navigation.
 */
public final class FacebookPagesRecoveryProbe {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final Instant UPPER = Instant.parse("2024-03-01T00:00:00Z");

    private FacebookPagesRecoveryProbe() {}

    /**
     * Restores four-of-five publication under the real reader's checkpoint lock.
     *
     * <p>Complete-response fingerprints exclude object-key order while preserving list order.
     */
    public static void main(String[] args) throws Exception {
        String mode = args[1];
        boolean comment = mode.equals("comment"),
                insight = mode.equals("insight"),
                window = mode.equals("frozen-upper");
        String family =
                comment ? "comment" : insight ? "post_insights" : window ? "page_insights" : "post";
        Map<String, Object> options = new HashMap<>();
        options.put("access_token", "synthetic-facebookpages-key+/=^#");
        options.put("page_id", "42");
        options.put("resources", List.of(family));
        options.put("start_date", "2024-02-01T00:00:00Z");
        options.put("end_date", UPPER.toString());
        options.put("post_insights_metrics", List.of("post_clicks"));
        options.put("page_insights_metrics", List.of("page_media_view"));
        options.put("tls_trust_certificate", Files.readString(Path.of(args[0])));
        options.put("max_retries", 0);
        if (window) options.remove("end_date");
        FacebookPagesConfig config = new FacebookPagesConfig(ReadonlyConfig.fromMap(options));
        if (mode.equals("zero")) {
            zero(config, options);
            return;
        }
        Rows before = new Rows();
        FacebookPagesSplit saved, assigned = config.newSplit(UPPER);
        try (FacebookPagesReader reader = opened(config, new Context())) {
            require(reader.snapshotState(0).isEmpty(), "unassigned state is empty");
            List<FacebookPagesSplit> assignment = new ArrayList<>();
            assignment.add(assigned);
            reader.addSplits(assignment);
            assignment.clear();
            assigned.row = 3;
            assigned.parents.put("invalid", new ArrayList<>(List.of("mutated")));
            assigned.navigation.put("after", "mutated");
            FacebookPagesSplit early = reader.snapshotState(0).get(0);
            early.row = 3;
            early.parents.put("invalid", new ArrayList<>(List.of("mutated")));
            early.seen.add("mutated");
            require(
                    reader.snapshotState(0).get(0).row == 0
                            && reader.snapshotState(0).get(0).parents.isEmpty()
                            && reader.snapshotState(0).get(0).navigation.isEmpty()
                            && reader.snapshotState(0).get(0).seen.isEmpty(),
                    "assignment/snapshot maps and navigation are independent");
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (before.values.size() < 4 && System.nanoTime() - until < 0) {
                int prior = before.values.size();
                reader.pollNext(before);
                require(before.values.size() - prior <= 1, "each poll publishes at most one row");
                Thread.sleep(5);
            }
            require(before.values.size() == 4, "exactly four of five nodes published");
            for (int i = 0; i < 4; i++) exact(before.values.get(i), i + 1, family, window);
            saved = roundTrip(reader.snapshotState(1).get(0));
            require(
                    saved.row == 4
                            && saved.digest != null
                            && saved.pageCount == 0
                            && saved.navigation.isEmpty()
                            && saved.seen.isEmpty()
                            && saved.upper.equals(UPPER)
                            && saved.parents.equals(
                                    comment || insight
                                            ? Map.of("post_ids", List.of("42_1"))
                                            : Map.of()),
                    "serialized publication/window retains only committed discovery");
            reader.notifyCheckpointComplete(1);
        }
        String serialized = new String(serialize(saved), StandardCharsets.ISO_8859_1);
        require(
                !serialized.contains("synthetic-facebookpages-key")
                        && !serialized.contains("synthetic-exchanged-page-token")
                        && !serialized.contains("returned-link-secret")
                        && !serialized.contains("synthetic-response-record")
                        && !serialized.contains("BEGIN CERTIFICATE"),
                "serialized progress excludes credentials URLs raw records and trust");
        if (window) {
            FacebookPagesSplit fresh = config.newSplit(Instant.parse("2026-01-01T00:00:00Z"));
            require(
                    fresh.upper.equals(Instant.parse("2026-01-01T00:00:00Z"))
                            && !fresh.upper.equals(saved.upper),
                    "fresh upper advances while restored Page Insights window remains frozen");
        }
        Rows after = new Rows();
        Context context = new Context();
        boolean rejected = false;
        try (FacebookPagesReader reader = opened(config, context)) {
            reader.addSplits(List.of(saved));
            saved.row = 0;
            saved.parents.values().forEach(list -> list.add("mutated"));
            saved.navigation.put("after", "mutated");
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (!context.done && System.nanoTime() - until < 0) {
                reader.pollNext(after);
                Thread.sleep(5);
            }
            require(!mode.startsWith("changed-"), "changed complete response cannot be accepted");
            require(
                    context.done && after.values.size() == 1,
                    "only the exact unpublished suffix is restored");
            exact(after.values.get(0), 5, family, window);
            FacebookPagesSplit terminal = reader.snapshotState(2).get(0);
            require(
                    terminal.resourceIndex == config.scanResources.size()
                            && terminal.row == 0
                            && terminal.digest == null
                            && terminal.pageCount == 0
                            && terminal.parentIndex == 0
                            && terminal.navigation.isEmpty()
                            && terminal.seen.isEmpty(),
                    "terminal navigation is canonical");
            terminal(config, terminal);
        } catch (FacebookPagesException changed) {
            require(
                    mode.startsWith("changed-")
                            && changed.getMessage()
                                    .contains("checkpoint page changed before replay")
                            && after.values.isEmpty(),
                    "changed prefix suffix order or length rejects before suffix output");
            rejected = true;
        }
        require(rejected == mode.startsWith("changed-"), "exact partial replay disposition");
    }

    private static void exact(SeaTunnelRow row, int number, String family, boolean window)
            throws Exception {
        JsonNode raw = JSON.readTree(row.getField(6).toString());
        boolean insight = family.endsWith("insights");
        String id = insight ? "metric/" + number : "record-" + number;
        require(
                row.getArity() == 7
                        && family.equals(row.getField(0))
                        && "42".equals(row.getField(1))
                        && (family.equals("comment") || family.equals("post_insights")
                                ? "42_1".equals(row.getField(2))
                                : row.getField(2) == null)
                        && id.equals(row.getField(3))
                        && (window
                                ? "2024-02-01T00:00:00Z".equals(row.getField(4))
                                        && UPPER.toString().equals(row.getField(5))
                                : row.getField(4) == null && row.getField(5) == null)
                        && id.equals(raw.path("id").textValue())
                        && "synthetic-response-record".equals(raw.path("marker").textValue())
                        && (!insight
                                || raw.path("values").get(0).path("value").intValue() == number)
                        && row.getRowKind() == RowKind.INSERT
                        && TablePath.DEFAULT.getFullName().equals(row.getTableId()),
                "exact native family page parent id window full payload RowKind and table");
    }

    private static void zero(FacebookPagesConfig config, Map<String, Object> options)
            throws Exception {
        FacebookPagesSplit done = config.newSplit(UPPER);
        done.resourceIndex = config.scanResources.size();
        terminal(config, done);
        Rows rows = new Rows();
        Context empty = new Context();
        try (FacebookPagesReader reader = opened(config, empty)) {
            reader.handleNoMoreSplits();
            reader.pollNext(rows);
            require(
                    empty.done && rows.values.isEmpty() && reader.snapshotState(0).isEmpty(),
                    "unassigned bounded reader stays quiescent");
        }
        try (FacebookPagesReader reader = opened(config, new Context())) {
            reader.cancel();
            reader.open();
            reader.addSplits(List.of(config.newSplit(UPPER)));
            reader.pollNext(rows);
            require(rows.values.isEmpty(), "pre-canceled reader performs no Graph request");
        }
        Context idle =
                new Context() {
                    @Override
                    public int getIndexOfSubtask() {
                        return 1;
                    }
                };
        try (FacebookPagesReader reader = opened(config, idle)) {
            reader.handleNoMoreSplits();
            reader.pollNext(rows);
            require(idle.done && rows.values.isEmpty(), "idle reader has no transport work");
        }
        for (String key :
                List.of(
                        "access_token",
                        "page_id",
                        "token_type",
                        "api_version",
                        "resources",
                        "start_date",
                        "end_date",
                        "post_start_date",
                        "page_fields",
                        "post_fields",
                        "post_insights_metrics",
                        "page_size")) {
            Map<String, Object> changed = new HashMap<>(options);
            changed.put(
                    key,
                    key.equals("resources")
                            ? List.of("rating")
                            : key.equals("page_fields") || key.equals("post_fields")
                                    ? List.of("id")
                                    : key.equals("post_insights_metrics")
                                            ? List.of("post_media_view")
                                            : key.equals("page_size")
                                                    ? 20
                                                    : key.equals("page_id")
                                                            ? "43"
                                                            : key.equals("token_type")
                                                                    ? "user"
                                                                    : key.equals("api_version")
                                                                            ? "v27.0"
                                                                            : key.equals(
                                                                                                    "start_date")
                                                                                            || key
                                                                                                    .equals(
                                                                                                            "post_start_date")
                                                                                    ? "2024-01-01T00:00:00Z"
                                                                                    : key.equals(
                                                                                                    "end_date")
                                                                                            ? "2024-03-02T00:00:00Z"
                                                                                            : "another-token");
            reject(
                    new FacebookPagesConfig(ReadonlyConfig.fromMap(changed)),
                    config.newSplit(UPPER));
        }
        for (int kind = 0; kind < 13; kind++) {
            FacebookPagesSplit bad = config.newSplit(UPPER);
            if (kind == 0) bad.resourceIndex = -1;
            if (kind == 1) bad.resourceIndex = config.scanResources.size() + 1;
            if (kind == 2) bad.pageCount = -1;
            if (kind == 3) bad.pageCount = config.maxPages;
            if (kind == 4) bad.row = 1;
            if (kind == 5) bad.digest = "d".repeat(43);
            if (kind == 6) bad.parentIndex = 1;
            if (kind == 7) bad.parents.put("post_ids", new ArrayList<>(List.of("42_1")));
            if (kind == 8) {
                bad.resourceIndex = config.scanResources.size();
                bad.pageCount = 1;
            }
            if (kind == 9) bad.navigation.put("access_token", "must-not-travel");
            if (kind == 10) {
                bad.pageCount = 1;
                bad.navigation.put("after", "A");
            }
            if (kind == 11) bad = new FacebookPagesSplit(bad.scope, null);
            if (kind == 12) bad = new FacebookPagesSplit(bad.scope, bad.upper.plusSeconds(1));
            reject(config, bad);
        }
    }

    private static void reject(FacebookPagesConfig config, FacebookPagesSplit bad)
            throws Exception {
        boolean rejected = false;
        try (FacebookPagesReader reader = opened(config, new Context())) {
            try {
                reader.addSplits(List.of(bad));
            } catch (IllegalArgumentException invalid) {
                rejected = true;
            }
        }
        require(rejected, "changed scope or malformed progress rejects before HTTP");
    }

    private static void terminal(FacebookPagesConfig config, FacebookPagesSplit split)
            throws Exception {
        Rows rows = new Rows();
        Context context = new Context();
        try (FacebookPagesReader reader = opened(config, context)) {
            reader.addSplits(List.of(roundTrip(split)));
            reader.pollNext(rows);
            require(
                    context.done && rows.values.isEmpty(),
                    "terminal restore sends no Graph request");
        }
    }

    private static FacebookPagesReader opened(FacebookPagesConfig config, Context context) {
        FacebookPagesReader reader = new FacebookPagesReader(config, context);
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
