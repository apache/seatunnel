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
package org.apache.seatunnel.connectors.seatunnel.eventbrite;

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
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Checks serialized 32-of-33 publication against the packaged native record reader.
 *
 * <p>Engine savepoints separately cover committed organization/event discovery, parent, cursor and
 * terminal transitions.
 */
public final class EventbriteRecoveryProbe {
    private static final ObjectMapper JSON = new ObjectMapper();

    private EventbriteRecoveryProbe() {}

    /**
     * Exercises native list-page recovery against an independent HTTPS event service.
     *
     * <p>The probe loads the packaged reader and compares exact rows and immutable checkpoint
     * copies.
     */
    public static void main(String[] args) throws Exception {
        String mode = args[1],
                resource =
                        mode.equals("organization-partial")
                                ? "organizations"
                                : mode.equals("attendee-partial") ? "attendees" : "events";
        Map<String, Object> options = new HashMap<>();
        options.put("private_token", "synthetic-eventbrite-key+/=^#");
        options.put("resources", List.of(resource));
        options.put("start_date", "2024-02-29T00:00:00Z");
        if (!mode.equals("frozen-window")) options.put("end_date", "2024-03-01T00:00:00Z");
        options.put("tls_trust_certificate", Files.readString(Path.of(args[0])));
        options.put("page_size", 50);
        options.put("max_retries", 0);
        EventbriteConfig config = new EventbriteConfig(ReadonlyConfig.fromMap(options));
        if (mode.equals("zero")) {
            zero(config, options);
            return;
        }
        Rows before = new Rows();
        EventbriteSplit saved,
                assigned = config.newSplit(java.time.Instant.parse("2024-03-01T00:00:00Z"));
        try (EventbriteReader reader = opened(config, new Context())) {
            require(reader.snapshotState(0).isEmpty(), "unassigned reader has no progress");
            List<EventbriteSplit> assignments = new ArrayList<>();
            assignments.add(assigned);
            reader.addSplits(assignments);
            assignments.clear();
            assigned.row = 31;
            assigned.organizations.add("bad");
            assigned.events.add("bad/event");
            assigned.seen.add("bad");
            EventbriteSplit early = reader.snapshotState(0).get(0);
            require(assigned.splitId().equals(early.splitId()), "snapshot retains the split ID");
            early.row = 31;
            early.organizations.add("bad");
            early.events.add("bad/event");
            early.seen.add("bad");
            require(
                    reader.snapshotState(0).get(0).row == 0
                            && reader.snapshotState(0).get(0).organizations.isEmpty()
                            && reader.snapshotState(0).get(0).events.isEmpty()
                            && reader.snapshotState(0).get(0).seen.isEmpty(),
                    "assignment and snapshot deep copies isolate all discovery/history collections");
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (before.values.size() < 32 && System.nanoTime() - until < 0) {
                reader.pollNext(before);
                Thread.sleep(5);
            }
            require(
                    before.values.size() == 32,
                    "exactly one of 33 eligible rows remains unpublished");
            for (int i = 0; i < 32; i++) exact(before.values.get(i), i + 1, resource);
            saved = roundTrip(reader.snapshotState(1).get(0));
            require(
                    saved.row == 32
                            && saved.digest != null
                            && saved.cursor == null
                            && saved.pageCount == 0
                            && saved.seen.isEmpty()
                            && saved.organizations.size()
                                    == (resource.equals("organizations") ? 0 : 1)
                            && saved.events.size() == (resource.equals("attendees") ? 1 : 0)
                            && saved.end.equals(java.time.Instant.parse("2024-03-01T00:00:00Z")),
                    "partial state freezes bounds and leaves discovery uncommitted until the full selected page is published");
            reader.notifyCheckpointComplete(1);
        }
        String serialized = new String(serialize(saved), StandardCharsets.ISO_8859_1);
        require(
                !serialized.contains("synthetic-eventbrite-key")
                        && !serialized.contains("synthetic-response-record")
                        && !serialized.contains("BEGIN CERTIFICATE"),
                "state excludes credentials raw records and trust material");
        if (mode.equals("frozen-window"))
            require(
                    config.newSplit(java.time.Instant.parse("2026-01-01T00:00:00Z"))
                            .end
                            .isAfter(saved.end),
                    "fresh scan has later upper bound while restored split keeps original bound");
        Rows after = new Rows();
        Context context = new Context();
        boolean rejected = false;
        try (EventbriteReader reader = opened(config, context)) {
            reader.addSplits(List.of(saved));
            saved.organizations.add("mutated");
            saved.events.add("mutated/event");
            saved.seen.add("mutated");
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (!context.done && System.nanoTime() - until < 0) {
                reader.pollNext(after);
                Thread.sleep(5);
            }
            require(!mode.startsWith("changed-"), "changed whole raw page cannot be accepted");
            require(
                    context.done && after.values.size() == 1,
                    "restore emits exactly one eligible unpublished row and completes without discovery replay");
            exact(after.values.get(0), 33, resource);
            EventbriteSplit finished = reader.snapshotState(2).get(0);
            require(
                    finished.resourceIndex == config.scanResources.size()
                            && finished.parentIndex == 0
                            && finished.pageCount == 0
                            && finished.row == 0
                            && finished.digest == null
                            && finished.cursor == null
                            && finished.seen.isEmpty()
                            && finished.organizations.size()
                                    == (resource.equals("organizations") ? 34 : 1)
                            && finished.events.size()
                                    == (resource.equals("events")
                                            ? 34
                                            : resource.equals("attendees") ? 1 : 0),
                    "terminal state clears page cursor/history and keeps full unfiltered discovery including excluded raw parents");
            terminal(config, finished);
        } catch (EventbriteException mismatch) {
            require(
                    mode.startsWith("changed-")
                            && mismatch.getMessage()
                                    .contains("checkpoint page changed before replay")
                            && after.values.isEmpty(),
                    "changed prefix suffix excluded record or pagination fails before suffix publication");
            rejected = true;
        }
        require(rejected == mode.startsWith("changed-"), "exact recovery disposition");
    }

    private static void exact(SeaTunnelRow row, long id, String resource) throws Exception {
        String identity = "r" + id;
        JsonNode payload = JSON.readTree(row.getField(5).toString());
        require(
                row.getArity() == 6
                        && resource.equals(row.getField(0))
                        && (resource.equals("organizations")
                                ? identity.equals(row.getField(1))
                                : "o".equals(row.getField(1)))
                        && (resource.equals("organizations")
                                ? row.getField(2) == null
                                : resource.equals("events")
                                        ? identity.equals(row.getField(2))
                                        : "e".equals(row.getField(2)))
                        && identity.equals(row.getField(3))
                        && "2024-02-29T00:00:00Z".equals(row.getField(4))
                        && identity.equals(payload.path("id").textValue())
                        && "synthetic-response-record".equals(payload.path("marker").textValue())
                        && row.getRowKind() == RowKind.INSERT
                        && TablePath.DEFAULT.getFullName().equals(row.getTableId()),
                "exact resource ownership identity timestamp full record RowKind and table");
    }

    private static void zero(EventbriteConfig config, Map<String, Object> options)
            throws Exception {
        EventbriteSplit complete = config.newSplit(java.time.Instant.now());
        complete.resourceIndex = config.scanResources.size();
        terminal(config, complete);
        Rows rows = new Rows();
        Context context = new Context();
        try (EventbriteReader reader = opened(config, context)) {
            reader.handleNoMoreSplits();
            reader.pollNext(rows);
            require(
                    context.done && rows.values.isEmpty() && reader.snapshotState(0).isEmpty(),
                    "unassigned completed reader sends no GET");
        }
        try (EventbriteReader reader = opened(config, new Context())) {
            reader.cancel();
            reader.open();
            reader.addSplits(List.of(config.newSplit(java.time.Instant.now())));
            reader.pollNext(rows);
            require(rows.values.isEmpty(), "pre-canceled reader remains quiescent");
        }
        Context idle =
                new Context() {
                    @Override
                    public int getIndexOfSubtask() {
                        return 1;
                    }
                };
        try (EventbriteReader reader = opened(config, idle)) {
            reader.handleNoMoreSplits();
            reader.pollNext(rows);
            require(
                    idle.done && rows.values.isEmpty(),
                    "idle reader completes without a transport worker");
        }
        for (String key :
                List.of("private_token", "resources", "page_size", "start_date", "end_date")) {
            Map<String, Object> changed = new HashMap<>(options);
            changed.put(
                    key,
                    key.equals("resources")
                            ? List.of("categories")
                            : key.equals("page_size")
                                    ? 40
                                    : key.equals("start_date")
                                            ? "2024-02-28T00:00:00Z"
                                            : key.equals("end_date")
                                                    ? "2024-03-02T00:00:00Z"
                                                    : "different-account-token");
            EventbriteConfig other = new EventbriteConfig(ReadonlyConfig.fromMap(changed));
            boolean rejected = false;
            try (EventbriteReader reader = opened(other, new Context())) {
                try {
                    reader.addSplits(List.of(config.newSplit(java.time.Instant.now())));
                } catch (IllegalArgumentException bad) {
                    rejected = bad.getMessage().contains("checkpoint");
                }
            }
            require(
                    rejected,
                    "changed credential resources page size or window rejects before HTTP");
        }
        for (int kind = 0; kind < 13; kind++) {
            EventbriteSplit bad = config.newSplit(java.time.Instant.now());
            if (kind == 0) bad.pageCount = -1;
            if (kind == 1) bad.row = 1;
            if (kind == 2) bad.digest = "d".repeat(43);
            if (kind == 3) bad.cursor = "orphan";
            if (kind == 4) bad.seen.add("d".repeat(43));
            if (kind == 5) {
                bad.resourceIndex = config.scanResources.size();
                bad.parentIndex = 1;
            }
            if (kind == 6) bad.resourceIndex = config.scanResources.size() + 1;
            if (kind == 7) bad.parentIndex = 1;
            if (kind == 8) bad.organizations.add("../unsafe");
            if (kind == 9) {
                bad.organizations.add("o");
                bad.organizations.add("o");
            }
            if (kind == 10) bad.events.add("absent/event");
            if (kind == 11) {
                bad.pageCount = 1;
                bad.cursor = "cursor";
                bad.seen.add("not-a-hash");
            }
            if (kind == 12) bad.row = config.maxRows;
            boolean rejected = false;
            try (EventbriteReader reader = opened(config, new Context())) {
                try {
                    reader.addSplits(List.of(bad));
                } catch (IllegalArgumentException invalid) {
                    rejected = true;
                }
            }
            require(
                    rejected,
                    "malformed publication cursor history ownership or terminal state rejects before HTTP");
        }
    }

    private static void terminal(EventbriteConfig config, EventbriteSplit split) throws Exception {
        Rows rows = new Rows();
        Context context = new Context();
        try (EventbriteReader reader = opened(config, context)) {
            reader.addSplits(List.of(roundTrip(split)));
            reader.pollNext(rows);
            require(
                    context.done && rows.values.isEmpty(),
                    "terminal restore makes zero HTTPS calls");
        }
    }

    private static EventbriteReader opened(EventbriteConfig config, Context context) {
        EventbriteReader reader = new EventbriteReader(config, context);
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
