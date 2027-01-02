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
package org.apache.seatunnel.connectors.seatunnel.eventee;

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
public final class EventeeRecoveryProbe {
    private static final ObjectMapper JSON = new ObjectMapper();

    private EventeeRecoveryProbe() {}

    /**
     * Exercises native content/array recovery against an independent HTTPS event service.
     *
     * <p>The probe loads the packaged reader and compares exact rows and immutable checkpoint
     * copies.
     */
    public static void main(String[] args) throws Exception {
        String mode = args[1];
        boolean participant = mode.equals("participant-partial");
        Map<String, Object> options = new HashMap<>();
        options.put("api_token", "synthetic-eventee-key+/=^#");
        options.put("resources", participant ? List.of("participants") : List.of("halls", "days"));
        options.put("tls_trust_certificate", Files.readString(Path.of(args[0])));
        options.put("max_retries", 0);
        EventeeConfig config = new EventeeConfig(ReadonlyConfig.fromMap(options));
        if (mode.equals("zero")) {
            zero(config, options);
            return;
        }
        Rows before = new Rows();
        EventeeSplit saved, assigned = config.newSplit();
        try (EventeeReader reader = opened(config, new Context())) {
            require(reader.snapshotState(0).isEmpty(), "unassigned reader has no progress");
            List<EventeeSplit> assignments = new ArrayList<>();
            assignments.add(assigned);
            reader.addSplits(assignments);
            assignments.clear();
            assigned.row = 31;
            assigned.resourceIndex = 99;
            EventeeSplit early = reader.snapshotState(0).get(0);
            early.row = 31;
            early.resourceIndex = 99;
            require(
                    reader.snapshotState(0).get(0).row == 0
                            && reader.snapshotState(0).get(0).resourceIndex == 0,
                    "assignment and snapshot isolate publication position");
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (before.values.size() < 32 && System.nanoTime() - until < 0) {
                reader.pollNext(before);
                Thread.sleep(5);
            }
            require(
                    before.values.size() == 32,
                    "exactly one of thirty-three selected records remains unpublished");
            for (int i = 0; i < 32; i++) exact(before.values.get(i), i + 1, participant);
            saved = roundTrip(reader.snapshotState(1).get(0));
            require(
                    saved.resourceIndex == 0 && saved.row == 32 && saved.digest != null,
                    "group-relative row persists across the selected content resource boundary");
            reader.notifyCheckpointComplete(1);
        }
        String serialized = new String(serialize(saved), StandardCharsets.ISO_8859_1);
        require(
                !serialized.contains("synthetic-eventee-key")
                        && !serialized.contains("synthetic-response-record")
                        && !serialized.contains("BEGIN CERTIFICATE"),
                "serialized state excludes token raw records and certificate");
        Rows after = new Rows();
        Context context = new Context();
        boolean rejected = false;
        try (EventeeReader reader = opened(config, context)) {
            reader.addSplits(List.of(saved));
            saved.resourceIndex = 99;
            saved.row = 0;
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (!context.done && System.nanoTime() - until < 0) {
                reader.pollNext(after);
                Thread.sleep(5);
            }
            require(
                    !mode.startsWith("changed-"),
                    "changed complete content response cannot be accepted");
            require(
                    context.done && after.values.size() == 1,
                    "exactly one unpublished selected record resumes without an invented probe page");
            exact(after.values.get(0), 33, participant);
            EventeeSplit finished = reader.snapshotState(2).get(0);
            require(
                    finished.resourceIndex == config.groups.size()
                            && finished.row == 0
                            && finished.digest == null,
                    "terminal state clears all group-local publication progress");
            terminal(config, finished);
        } catch (EventeeException mismatch) {
            require(
                    mode.startsWith("changed-")
                            && mismatch.getMessage()
                                    .contains("checkpoint page changed before replay")
                            && after.values.isEmpty(),
                    "changed selected prefix/suffix unselected array or envelope rejected before suffix output");
            rejected = true;
        }
        require(rejected == mode.startsWith("changed-"), "exact recovery disposition");
    }

    private static void exact(SeaTunnelRow row, long id, boolean participant) throws Exception {
        String resource = participant ? "participants" : id <= 16 ? "halls" : "days",
                identity = participant ? "anonymous-" + id : Long.toString(id);
        JsonNode payload = JSON.readTree(row.getField(2).toString());
        require(
                row.getArity() == 3
                        && resource.equals(row.getField(0))
                        && identity.equals(row.getField(1))
                        && payload.path("id").isIntegralNumber()
                        && payload.path("id").longValue() == id
                        && (!participant || identity.equals(payload.path("email").textValue()))
                        && "synthetic-response-record".equals(payload.path("marker").textValue())
                        && row.getRowKind() == RowKind.INSERT
                        && TablePath.DEFAULT.getFullName().equals(row.getTableId()),
                "exact native family identity full payload RowKind and table across resource boundary");
    }

    private static void zero(EventeeConfig config, Map<String, Object> options) throws Exception {
        EventeeSplit complete = config.newSplit();
        complete.resourceIndex = config.groups.size();
        terminal(config, complete);
        Rows rows = new Rows();
        Context context = new Context();
        try (EventeeReader reader = opened(config, context)) {
            reader.handleNoMoreSplits();
            reader.pollNext(rows);
            require(
                    context.done && rows.values.isEmpty() && reader.snapshotState(0).isEmpty(),
                    "unassigned completed reader issues no GET");
        }
        try (EventeeReader reader = opened(config, new Context())) {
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
        try (EventeeReader reader = opened(config, idle)) {
            reader.handleNoMoreSplits();
            reader.pollNext(rows);
            require(idle.done && rows.values.isEmpty(), "idle reader finishes with no worker");
        }
        for (String key : List.of("api_token", "resources")) {
            Map<String, Object> changed = new HashMap<>(options);
            changed.put(
                    key, key.equals("resources") ? List.of("partners") : "different-event-token");
            EventeeConfig other = new EventeeConfig(ReadonlyConfig.fromMap(changed));
            boolean rejected = false;
            try (EventeeReader reader = opened(other, new Context())) {
                try {
                    reader.addSplits(List.of(config.newSplit()));
                } catch (IllegalArgumentException invalid) {
                    rejected = invalid.getMessage().contains("checkpoint");
                }
            }
            require(
                    rejected,
                    "changed event token or selected family rejects before credentials are delivered");
        }
        Map<String, Object> reordered = new HashMap<>(options);
        reordered.put("resources", List.of("days", "halls"));
        EventeeConfig same = new EventeeConfig(ReadonlyConfig.fromMap(reordered));
        try (EventeeReader reader = opened(same, new Context())) {
            reader.addSplits(List.of(config.newSplit()));
            require(
                    reader.snapshotState(0).get(0).row == 0,
                    "equivalent resource set has canonical stable output and recovery order");
        }
        for (int kind = 0; kind < 7; kind++) {
            EventeeSplit bad = config.newSplit();
            if (kind == 0) bad.resourceIndex = -1;
            if (kind == 1) bad.resourceIndex = config.groups.size() + 1;
            if (kind == 2) bad.row = 1;
            if (kind == 3) bad.digest = "d".repeat(43);
            if (kind == 4) {
                bad.resourceIndex = config.groups.size();
                bad.row = 1;
                bad.digest = "d".repeat(43);
            }
            if (kind == 5) {
                bad.row = config.maxRows;
                bad.digest = "d".repeat(43);
            }
            if (kind == 6) {
                bad.row = 1;
                bad.digest = "invalid";
            }
            boolean rejected = false;
            try (EventeeReader reader = opened(config, new Context())) {
                try {
                    reader.addSplits(List.of(bad));
                } catch (IllegalArgumentException invalid) {
                    rejected = true;
                }
            }
            require(
                    rejected,
                    "malformed group publication digest or terminal state rejects before HTTP");
        }
    }

    private static void terminal(EventeeConfig config, EventeeSplit split) throws Exception {
        Rows rows = new Rows();
        Context context = new Context();
        try (EventeeReader reader = opened(config, context)) {
            reader.addSplits(List.of(roundTrip(split)));
            reader.pollNext(rows);
            require(
                    context.done && rows.values.isEmpty(),
                    "terminal restore makes zero HTTPS calls");
        }
    }

    private static EventeeReader opened(EventeeConfig config, Context context) {
        EventeeReader reader = new EventeeReader(config, context);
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
