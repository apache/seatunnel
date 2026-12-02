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
package org.apache.seatunnel.connectors.seatunnel.eventzilla;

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
public final class EventzillaRecoveryProbe {
    private static final ObjectMapper JSON = new ObjectMapper();

    private EventzillaRecoveryProbe() {}

    /**
     * Exercises native content/array recovery against an independent HTTPS event service.
     *
     * <p>The probe loads the packaged reader and compares exact rows and immutable checkpoint
     * copies.
     */
    public static void main(String[] args) throws Exception {
        String mode = args[1],
                resource =
                        mode.equals("event-partial")
                                ? "events"
                                : mode.equals("attendee-partial") ? "attendees" : "users";
        Map<String, Object> options = new HashMap<>();
        options.put("api_key", "synthetic-eventzilla-key+/=^#");
        options.put("resources", List.of(resource));
        options.put("tls_trust_certificate", Files.readString(Path.of(args[0])));
        options.put("max_retries", 0);
        EventzillaConfig config = new EventzillaConfig(ReadonlyConfig.fromMap(options));
        if (mode.equals("zero")) {
            zero(config, options);
            return;
        }
        Rows before = new Rows();
        EventzillaSplit saved, assigned = config.newSplit();
        try (EventzillaReader reader = opened(config, new Context())) {
            require(reader.snapshotState(0).isEmpty(), "unassigned reader has no progress");
            List<EventzillaSplit> assignments = new ArrayList<>();
            assignments.add(assigned);
            reader.addSplits(assignments);
            assignments.clear();
            assigned.row = 31;
            assigned.offset = -1;
            assigned.events.add("999");
            EventzillaSplit early = reader.snapshotState(0).get(0);
            early.row = 31;
            early.offset = -1;
            early.events.add("999");
            require(
                    reader.snapshotState(0).get(0).row == 0
                            && reader.snapshotState(0).get(0).offset == 0
                            && reader.snapshotState(0).get(0).events.isEmpty(),
                    "assignment and snapshot deep copies isolate all publication and discovery fields");
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (before.values.size() < 32 && System.nanoTime() - until < 0) {
                int previous = before.values.size();
                reader.pollNext(before);
                require(
                        before.values.size() - previous <= 1,
                        "each poll publishes at most one row");
                Thread.sleep(5);
            }
            require(before.values.size() == 32, "exactly one of 33 records remains unpublished");
            for (int i = 0; i < 32; i++) exact(before.values.get(i), i + 1, resource);
            saved = roundTrip(reader.snapshotState(1).get(0));
            require(
                    saved.row == 32
                            && saved.digest != null
                            && saved.offset == 0
                            && saved.pageCount == 0
                            && saved.events.equals(
                                    resource.equals("attendees") ? List.of("100") : List.of()),
                    "partial page preserves old event discovery until selected publication completes");
            reader.notifyCheckpointComplete(1);
        }
        String serialized = new String(serialize(saved), StandardCharsets.ISO_8859_1);
        require(
                !serialized.contains("synthetic-eventzilla-key")
                        && !serialized.contains("synthetic-response-record")
                        && !serialized.contains("BEGIN CERTIFICATE"),
                "split excludes API key provider records and trust material");
        Rows after = new Rows();
        Context context = new Context();
        boolean rejected = false;
        try (EventzillaReader reader = opened(config, context)) {
            reader.addSplits(List.of(saved));
            saved.events.add("999");
            saved.row = 0;
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (!context.done && System.nanoTime() - until < 0) {
                reader.pollNext(after);
                Thread.sleep(5);
            }
            require(!mode.startsWith("changed-"), "changed full page cannot be accepted");
            require(
                    context.done && after.values.size() == 1,
                    "exact suffix resumes without duplicate discovery or a final empty probe");
            exact(after.values.get(0), 33, resource);
            EventzillaSplit finished = reader.snapshotState(2).get(0);
            require(
                    finished.resourceIndex == config.scanResources.size()
                            && finished.parentIndex == 0
                            && finished.offset == 0
                            && finished.pageCount == 0
                            && finished.row == 0
                            && finished.digest == null
                            && finished.events.size()
                                    == (resource.equals("events")
                                            ? 33
                                            : resource.equals("attendees") ? 1 : 0),
                    "terminal progress resets navigation and retains committed event IDs");
            terminal(config, finished);
        } catch (EventzillaException mismatch) {
            require(
                    mode.startsWith("changed-")
                            && mismatch.getMessage()
                                    .contains("checkpoint page changed before replay")
                            && after.values.isEmpty(),
                    "changed prefix suffix pagination or unselected envelope rejected before suffix publication");
            rejected = true;
        }
        require(rejected == mode.startsWith("changed-"), "exact recovery disposition");
    }

    private static void exact(SeaTunnelRow row, long id, String resource) throws Exception {
        String identity = Long.toString(id);
        JsonNode payload = JSON.readTree(row.getField(3).toString());
        require(
                row.getArity() == 4
                        && resource.equals(row.getField(0))
                        && (resource.equals("events")
                                ? identity.equals(row.getField(1))
                                : resource.equals("attendees")
                                        ? "100".equals(row.getField(1))
                                        : row.getField(1) == null)
                        && identity.equals(row.getField(2))
                        && payload.path("id").isIntegralNumber()
                        && payload.path("id").longValue() == id
                        && "synthetic-response-record".equals(payload.path("marker").textValue())
                        && row.getRowKind() == RowKind.INSERT
                        && TablePath.DEFAULT.getFullName().equals(row.getTableId()),
                "exact family event context numeric identity full payload RowKind and table");
    }

    private static void zero(EventzillaConfig config, Map<String, Object> options)
            throws Exception {
        EventzillaSplit complete = config.newSplit();
        complete.resourceIndex = config.scanResources.size();
        terminal(config, complete);
        Rows rows = new Rows();
        Context context = new Context();
        try (EventzillaReader reader = opened(config, context)) {
            reader.handleNoMoreSplits();
            reader.pollNext(rows);
            require(
                    context.done && rows.values.isEmpty() && reader.snapshotState(0).isEmpty(),
                    "unassigned completed reader issues no GET");
        }
        try (EventzillaReader reader = opened(config, new Context())) {
            reader.cancel();
            reader.open();
            reader.addSplits(List.of(config.newSplit()));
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
        try (EventzillaReader reader = opened(config, idle)) {
            reader.handleNoMoreSplits();
            reader.pollNext(rows);
            require(idle.done && rows.values.isEmpty(), "idle reader finishes without a worker");
        }
        for (String key : List.of("api_key", "resources", "page_size")) {
            Map<String, Object> changed = new HashMap<>(options);
            changed.put(
                    key,
                    key.equals("resources")
                            ? List.of("categories")
                            : key.equals("page_size") ? 40 : "different-account-key");
            EventzillaConfig other = new EventzillaConfig(ReadonlyConfig.fromMap(changed));
            boolean rejected = false;
            try (EventzillaReader reader = opened(other, new Context())) {
                try {
                    reader.addSplits(List.of(config.newSplit()));
                } catch (IllegalArgumentException invalid) {
                    rejected = invalid.getMessage().contains("checkpoint");
                }
            }
            require(
                    rejected,
                    "changed key resource set or request limit rejects before credential delivery");
        }
        for (int kind = 0; kind < 13; kind++) {
            EventzillaSplit bad = config.newSplit();
            if (kind == 0) bad.resourceIndex = -1;
            if (kind == 1) bad.resourceIndex = config.scanResources.size() + 1;
            if (kind == 2) bad.row = 1;
            if (kind == 3) bad.digest = "d".repeat(43);
            if (kind == 4) {
                bad.resourceIndex = config.scanResources.size();
                bad.parentIndex = 1;
            }
            if (kind == 5) bad.row = config.maxRows;
            if (kind == 6) bad.offset = 1;
            if (kind == 7) bad.pageCount = 1;
            if (kind == 8) bad.events.add("../unsafe");
            if (kind == 9) {
                bad.events.add("1");
                bad.events.add("1");
            }
            if (kind == 10) bad.parentIndex = 1;
            if (kind == 11) bad.events.add("1.0");
            if (kind == 12) bad.events.add("-0");
            boolean rejected = false;
            try (EventzillaReader reader = opened(config, new Context())) {
                try {
                    reader.addSplits(List.of(bad));
                } catch (IllegalArgumentException invalid) {
                    rejected = true;
                }
            }
            require(
                    rejected,
                    "malformed offset publication parent discovery or terminal state rejects before HTTP");
        }
    }

    private static void terminal(EventzillaConfig config, EventzillaSplit split) throws Exception {
        Rows rows = new Rows();
        Context context = new Context();
        try (EventzillaReader reader = opened(config, context)) {
            reader.addSplits(List.of(roundTrip(split)));
            reader.pollNext(rows);
            require(
                    context.done && rows.values.isEmpty(),
                    "terminal restore makes zero HTTPS calls");
        }
    }

    private static EventzillaReader opened(EventzillaConfig config, Context context) {
        EventzillaReader reader = new EventzillaReader(config, context);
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
