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

package org.apache.seatunnel.engine.e2e.jobisolation;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Append-only, cross-process-safe event log shared by {@link CheckpointIsolationProbeSinkWriter}
 * and the assertions of {@code JobCheckpointIsolationIT}.
 *
 * <p>The probe records what the engine really did to a sink {@code SinkWriter}: when the writer was
 * created, which checkpoint ids reached {@code snapshotState}, what the injected fault did, and
 * when the writer was re-created through {@code SeaTunnelSink#restoreWriter}. Writing this to a
 * file (instead of a static field) keeps the observation valid no matter whether the connector is
 * loaded in a shared or in an isolated class loader, and it keeps the two jobs of the test - which
 * are separate {@code JobMaster}s - from observing each other's events.
 */
public final class CheckpointIsolationProbeLog {

    /** A sink writer instance was created (initial deployment or restore). */
    public static final String WRITER = "WRITER";

    /** The engine drove a checkpoint barrier into the writer's {@code snapshotState}. */
    public static final String SNAPSHOT = "SNAPSHOT";

    /** A real writer transaction reached its task-local committer. */
    public static final String COMMIT = "COMMIT";

    /** The writer has not returned this snapshot to the coordinator yet. */
    public static final String PAUSED = "PAUSED";

    public static Path largeStateMarker(Path file) {
        return file.resolveSibling(file.getFileName() + ".large-state");
    }

    public static Path pauseMarker(Path probe, long writer) {
        return probe.resolveSibling(probe.getFileName() + ".pause-" + writer);
    }

    /** The injected checkpoint snapshot failure was fired for the recorded checkpoint id. */
    public static final String FAIL = "FAIL";

    /** The writer was handed back its checkpoint state through {@code restoreWriter}. */
    public static final String RESTORE = "RESTORE";

    /** The restored writer left the restore gate and the task group was allowed to start. */
    public static final String RESTORED = "RESTORED";

    /** The writer was closed by the engine. */
    public static final String CLOSE = "CLOSE";

    private static final String SEPARATOR = "|";

    private static final Object APPEND_LOCK = new Object();

    private CheckpointIsolationProbeLog() {}

    /**
     * Appends one event to the probe file, creating the parent directory and the file on demand.
     *
     * @param probeFile probe file shared with the test
     * @param type one of the constants declared by this class
     * @param checkpointId checkpoint id the event belongs to, or {@code -1}
     * @param detail free-form detail rendered in the failure messages of the test
     */
    public static void append(Path probeFile, String type, long checkpointId, String detail) {
        String line =
                type
                        + SEPARATOR
                        + checkpointId
                        + SEPARATOR
                        + System.currentTimeMillis()
                        + SEPARATOR
                        + detail
                        + System.lineSeparator();
        synchronized (APPEND_LOCK) {
            try {
                Path parent = probeFile.getParent();
                if (parent != null) {
                    Files.createDirectories(parent);
                }
                Files.write(
                        probeFile,
                        line.getBytes(StandardCharsets.UTF_8),
                        StandardOpenOption.CREATE,
                        StandardOpenOption.APPEND,
                        StandardOpenOption.WRITE);
            } catch (IOException e) {
                throw new UncheckedIOException("Failed to append probe event to " + probeFile, e);
            }
        }
    }

    /**
     * Reads every event recorded so far. A trailing partially written line is ignored instead of
     * failing the read, because the test reads the file while the sink keeps appending to it.
     */
    public static List<Event> read(Path probeFile) {
        if (!Files.exists(probeFile)) {
            return Collections.emptyList();
        }
        List<Event> events = new ArrayList<>();
        try {
            for (String line : Files.readAllLines(probeFile, StandardCharsets.UTF_8)) {
                Event event = Event.parse(line);
                if (event != null) {
                    events.add(event);
                }
            }
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to read probe events from " + probeFile, e);
        }
        return events;
    }

    /** One line of the probe log. */
    public static final class Event {

        private final String type;
        private final long checkpointId;
        private final long timestamp;
        private final String detail;

        private Event(String type, long checkpointId, long timestamp, String detail) {
            this.type = type;
            this.checkpointId = checkpointId;
            this.timestamp = timestamp;
            this.detail = detail;
        }

        private static Event parse(String line) {
            String[] segments = line.split("\\" + SEPARATOR, -1);
            if (segments.length != 4) {
                return null;
            }
            try {
                return new Event(
                        segments[0],
                        Long.parseLong(segments[1].trim()),
                        Long.parseLong(segments[2].trim()),
                        segments[3]);
            } catch (NumberFormatException e) {
                return null;
            }
        }

        public String getType() {
            return type;
        }

        public long getCheckpointId() {
            return checkpointId;
        }

        public long getTimestamp() {
            return timestamp;
        }

        public String getDetail() {
            return detail;
        }

        public boolean is(String expectedType) {
            return type.equals(expectedType);
        }

        @Override
        public String toString() {
            return type + "[" + checkpointId + "]@" + timestamp + " " + detail;
        }
    }
}
