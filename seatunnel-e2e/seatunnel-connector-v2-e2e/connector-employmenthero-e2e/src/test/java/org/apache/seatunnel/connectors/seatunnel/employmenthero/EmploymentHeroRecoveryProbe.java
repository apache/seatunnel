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
package org.apache.seatunnel.connectors.seatunnel.employmenthero;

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
 * <p>Engine savepoints separately cover committed discovery, parent, page and terminal transitions.
 */
public final class EmploymentHeroRecoveryProbe {
    private EmploymentHeroRecoveryProbe() {}

    /**
     * Exercises native list-page recovery against an independent HTTPS export service.
     *
     * <p>The probe loads the packaged reader and compares exact rows and immutable checkpoint
     * copies.
     */
    public static void main(String[] args) throws Exception {
        String mode = args[1];
        Map<String, Object> options = new HashMap<>();
        options.put("client_id", "synthetic-employmenthero-client+/=");
        options.put("client_secret", "synthetic-employmenthero-secret+/=");
        options.put("refresh_token", "synthetic-refresh+/=^#");
        options.put(
                "resources",
                List.of(mode.equals("employee-partial") ? "employees" : "organisations"));
        options.put("tls_trust_certificate", Files.readString(Path.of(args[0])));
        if (mode.equals("filtered-change")) {
            List<String> ids = new ArrayList<>();
            for (int i = 1; i <= 33; i++) ids.add(uuid(i));
            options.put("organisation_ids", ids);
        }
        options.put("page_size", 50);
        options.put("max_retries", 0);
        EmploymentHeroConfig config = new EmploymentHeroConfig(ReadonlyConfig.fromMap(options));
        if (mode.equals("zero")) {
            zero(config, options);
            return;
        }
        Rows before = new Rows();
        EmploymentHeroSplit saved, assigned = config.newSplit();
        try (EmploymentHeroReader reader = opened(config, new Context())) {
            require(reader.snapshotState(0).isEmpty(), "unassigned source has no progress");
            List<EmploymentHeroSplit> assignments = new ArrayList<>();
            assignments.add(assigned);
            reader.addSplits(assignments);
            assignments.clear();
            assigned.pageNumber = 0;
            assigned.row = 31;
            assigned.organisations.add(uuid(999));
            EmploymentHeroSplit early = reader.snapshotState(0).get(0);
            early.pageNumber = 0;
            early.row = 31;
            early.organisations.add(uuid(999));
            require(
                    reader.snapshotState(0).get(0).pageNumber == 1
                            && reader.snapshotState(0).get(0).row == 0
                            && reader.snapshotState(0).get(0).organisations.isEmpty(),
                    "assignment and snapshot mutations cannot corrupt internal state");
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (before.values.size() < 32 && System.nanoTime() - until < 0) {
                reader.pollNext(before);
                Thread.sleep(5);
            }
            require(
                    before.values.size() == 32,
                    "only the thirty-third matching native row remains unpublished");
            for (int i = 0; i < 32; i++) exact(before.values.get(i), i + 1, mode);
            saved = roundTrip(reader.snapshotState(1).get(0));
            require(
                    saved.row == 32
                            && saved.digest != null
                            && saved.pageNumber == 1
                            && saved.pageCount == 0
                            && saved.resourceIndex == (mode.equals("employee-partial") ? 1 : 0)
                            && saved.organisations.size()
                                    == (mode.equals("employee-partial") ? 1 : 0)
                            && saved.employees.isEmpty(),
                    "partial checkpoint saves original page cursor fingerprint and account scope");
            reader.notifyCheckpointComplete(1);
        }
        String serialized = new String(serialize(saved), StandardCharsets.ISO_8859_1);
        require(
                !serialized.contains("synthetic-employmenthero-client")
                        && !serialized.contains("synthetic-employmenthero-secret")
                        && !serialized.contains("synthetic-refresh")
                        && !serialized.contains("synthetic-rotated-refresh")
                        && !serialized.contains("synthetic-access-token")
                        && !serialized.contains("synthetic-response-record")
                        && !serialized.contains("BEGIN CERTIFICATE")
                        && !serialized.contains("/api/v1/"),
                "checkpoint excludes the API key raw records and trust material");
        Rows after = new Rows();
        Context context = new Context();
        boolean rejected = false;
        try (EmploymentHeroReader reader = opened(config, context)) {
            reader.addSplits(List.of(saved));
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (!context.done && System.nanoTime() - until < 0) {
                reader.pollNext(after);
                Thread.sleep(5);
            }
            require(
                    !(mode.startsWith("changed-") || mode.equals("filtered-change")),
                    "changed complete page cannot be accepted");
            require(
                    context.done && after.values.size() == 1,
                    "restore emits exactly one unpublished row and completes the native cursor");
            exact(after.values.get(0), 33, mode);
            EmploymentHeroSplit finished = reader.snapshotState(2).get(0);
            require(
                    finished.resourceIndex == config.scanResources.size()
                            && finished.pageNumber == 1
                            && finished.row == 0
                            && finished.digest == null
                            && finished.pageCount == 0
                            && finished.organisations.size()
                                    == (mode.equals("employee-partial") ? 1 : 33)
                            && finished.employees.size()
                                    == (mode.equals("employee-partial") ? 33 : 0),
                    "terminal state drops page-local progress and keeps the exact account scope");
            terminal(config, finished);
        } catch (EmploymentHeroException mismatch) {
            require(
                    (mode.startsWith("changed-") || mode.equals("filtered-change")),
                    "unexpected recovery failure");
            require(
                    mismatch.getMessage().contains("checkpoint page changed before replay")
                            && after.values.isEmpty(),
                    "changed published unpublished or metadata page rejected before suffix");
            rejected = true;
        }
        require(
                rejected == ((mode.startsWith("changed-") || mode.equals("filtered-change"))),
                "exact recovery disposition");
    }

    private static String uuid(long id) {
        return String.format(java.util.Locale.ROOT, "%08x-0000-0000-0000-000000000000", id);
    }

    private static void exact(SeaTunnelRow row, long id, String mode) {
        boolean employee = mode.equals("employee-partial");
        String expected = uuid(employee ? 100 + id : id),
                resource = employee ? "employees" : "organisations";
        require(
                row.getArity() == 5
                        && resource.equals(row.getField(0))
                        && expected.equals(row.getField(3))
                        && (employee ? uuid(1) : expected).equals(row.getField(1))
                        && (employee ? expected.equals(row.getField(2)) : row.getField(2) == null)
                        && row.getField(4).toString().contains("\"id\":\"" + expected + "\"")
                        && row.getField(4).toString().contains("synthetic-response-record")
                        && row.getRowKind() == RowKind.INSERT
                        && TablePath.DEFAULT.getFullName().equals(row.getTableId()),
                "exact discovered ownership identity complete payload RowKind and table");
    }

    private static void zero(EmploymentHeroConfig config, Map<String, Object> options)
            throws Exception {
        EmploymentHeroSplit complete = config.newSplit();
        complete.resourceIndex = config.scanResources.size();
        terminal(config, complete);
        Rows rows = new Rows();
        Context context = new Context();
        try (EmploymentHeroReader reader = opened(config, context)) {
            reader.handleNoMoreSplits();
            reader.pollNext(rows);
            require(
                    context.done && rows.values.isEmpty() && reader.snapshotState(0).isEmpty(),
                    "unassigned reader completes without OAuth or GET");
        }
        try (EmploymentHeroReader reader = opened(config, new Context())) {
            reader.cancel();
            reader.open();
            reader.addSplits(List.of(config.newSplit()));
            reader.pollNext(rows);
            require(rows.values.isEmpty(), "pre-canceled reader remains quiescent");
        }
        for (String key :
                List.of(
                        "client_id",
                        "refresh_token",
                        "resources",
                        "page_size",
                        "organisation_ids",
                        "employee_ids")) {
            Map<String, Object> changed = new HashMap<>(options);
            changed.put(
                    key,
                    (key.equals("organisation_ids") || key.equals("employee_ids"))
                            ? List.of(uuid(999))
                            : key.equals("resources")
                                    ? List.of("teams")
                                    : key.equals("page_size") ? 40 : "other-synthetic-identity");
            EmploymentHeroConfig other = new EmploymentHeroConfig(ReadonlyConfig.fromMap(changed));
            boolean rejected = false;
            try (EmploymentHeroReader reader = opened(other, new Context())) {
                try {
                    reader.addSplits(List.of(config.newSplit()));
                } catch (IllegalArgumentException bad) {
                    rejected = bad.getMessage().contains("checkpoint");
                }
            }
            require(
                    rejected,
                    "changed consenting application seed resources or page size fails before authentication");
        }
        Map<String, Object> rotated = new HashMap<>(options);
        rotated.put("client_secret", "rotated-same-application-secret");
        terminal(new EmploymentHeroConfig(ReadonlyConfig.fromMap(rotated)), complete);
        for (int kind = 0; kind < 12; kind++) {
            EmploymentHeroSplit bad = config.newSplit();
            if (kind == 0) bad.pageNumber = 0;
            if (kind == 1) bad.row = 1;
            if (kind == 2) bad.digest = "d".repeat(43);
            if (kind == 3) bad.pageCount = -1;
            if (kind == 4) {
                bad.resourceIndex = config.scanResources.size();
                bad.pageNumber = 2;
            }
            if (kind == 5) bad.resourceIndex = config.scanResources.size() + 1;
            if (kind == 6) bad.pageNumber = 2;
            if (kind == 7) {
                bad.row = config.pageSize;
                bad.digest = "d".repeat(43);
            }
            if (kind == 8) bad.parentIndex = 1;
            if (kind == 9) bad.organisations.add("../invalid");
            if (kind == 10) {
                bad.organisations.add(uuid(1));
                bad.organisations.add(uuid(1));
            }
            if (kind == 11) bad.employees.add(uuid(1) + "/" + uuid(101));
            boolean rejected = false;
            try (EmploymentHeroReader reader = opened(config, new Context())) {
                try {
                    reader.addSplits(List.of(bad));
                } catch (IllegalArgumentException invalid) {
                    rejected = true;
                }
            }
            require(
                    rejected,
                    "malformed page parent discovery relationship and terminal checkpoint rejected before HTTP");
        }
    }

    private static void terminal(EmploymentHeroConfig config, EmploymentHeroSplit split)
            throws Exception {
        Rows rows = new Rows();
        Context context = new Context();
        try (EmploymentHeroReader reader = opened(config, context)) {
            reader.addSplits(List.of(roundTrip(split)));
            reader.pollNext(rows);
            require(
                    context.done && rows.values.isEmpty(),
                    "terminal restore makes zero HTTPS calls");
        }
    }

    private static EmploymentHeroReader opened(EmploymentHeroConfig config, Context context) {
        EmploymentHeroReader reader = new EmploymentHeroReader(config, context);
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
