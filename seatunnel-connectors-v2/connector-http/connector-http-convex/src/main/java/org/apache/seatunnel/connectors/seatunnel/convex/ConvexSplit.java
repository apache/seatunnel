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
package org.apache.seatunnel.connectors.seatunnel.convex;

import org.apache.seatunnel.api.source.SourceSplit;

import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Durable position for the discovered Convex selection and its exclusive cursors.
 *
 * <p>A partial snapshot page records its response timestamp so its first request can be replayed at
 * the original point in time. Underlying documents stay outside checkpoint state.
 */
final class ConvexSplit implements SourceSplit {
    private static final long serialVersionUID = 1L;
    static final int MAX_TABLES = 512;
    static final int MAX_ROWS = 5000;
    static final int MAX_CURSOR = 4096;

    final String scope;
    final Phase phase;
    final List<ConvexTable> tables;
    final Long timestamp;
    final String snapshotCursor;
    final Set<String> seenSnapshotCursors;
    final int pages;
    final String fingerprint;
    final int published;

    private ConvexSplit(
            String scope,
            Phase phase,
            List<ConvexTable> tables,
            Long timestamp,
            String snapshotCursor,
            Set<String> seenSnapshotCursors,
            int pages,
            String fingerprint,
            int published) {
        this.scope = scope;
        this.phase = phase;
        this.tables = tables;
        this.timestamp = timestamp;
        this.snapshotCursor = snapshotCursor;
        this.seenSnapshotCursors = seenSnapshotCursors;
        this.pages = pages;
        this.fingerprint = fingerprint;
        this.published = published;
    }

    static ConvexSplit first(ConvexSourceOptions config) {
        return new ConvexSplit(
                config.scope, Phase.DISCOVERY, List.of(), null, null, Set.of(), 0, null, 0);
    }

    @Override
    public String splitId() {
        return "convex-export";
    }

    ConvexSplit discovered(ConvexSourceOptions config, List<ConvexTable> selected) {
        if (selected.isEmpty()) {
            return finished();
        }
        return new ConvexSplit(
                scope,
                config.startCursor == null ? Phase.SNAPSHOT : Phase.DELTAS,
                List.copyOf(selected),
                config.startCursor,
                null,
                Set.of(),
                0,
                null,
                0);
    }

    ConvexSplit pinnedSnapshot(long watermark) {
        return new ConvexSplit(
                scope,
                phase,
                tables,
                watermark,
                snapshotCursor,
                seenSnapshotCursors,
                pages,
                fingerprint,
                published);
    }

    /**
     * Retains the input cursor and pins the page digest until the entire page has been published.
     * Restore must verify that page before skipping the already emitted prefix.
     */
    ConvexSplit partial(String digest, int rows) {
        return new ConvexSplit(
                scope,
                phase,
                tables,
                timestamp,
                snapshotCursor,
                seenSnapshotCursors,
                pages,
                digest,
                rows);
    }

    /**
     * Follows opaque continuations at the pinned timestamp. The final snapshot page hands its
     * watermark to the exclusive delta cursor unless the job requested a snapshot only.
     */
    ConvexSplit afterSnapshot(ConvexSourceOptions config, long watermark, String next, boolean more)
            throws ConvexReadException {
        if (!more) {
            if (config.mode == ConvexSourceOptions.Mode.SNAPSHOT) {
                return finished();
            }
            return new ConvexSplit(
                    scope, Phase.DELTAS, tables, watermark, null, Set.of(), 0, null, 0);
        }
        String digest = ConvexConnection.digest(next);
        Set<String> cursors = new HashSet<>(seenSnapshotCursors);
        if (!cursors.add(digest)) {
            throw Phase.SNAPSHOT.failure("snapshot continuation repeated");
        }
        return new ConvexSplit(
                scope,
                Phase.SNAPSHOT,
                tables,
                watermark,
                next,
                Set.copyOf(cursors),
                pages + 1,
                null,
                0);
    }

    /**
     * Advances the exclusive cursor after publishing the page. A caught-up stream keeps polling
     * with a fresh page budget, while a bounded catch-up finishes.
     */
    ConvexSplit afterDeltas(ConvexSourceOptions config, long next, boolean more) {
        if (!more && config.mode == ConvexSourceOptions.Mode.SNAPSHOT_AND_DELTAS) {
            return finished();
        }
        return new ConvexSplit(
                scope, Phase.DELTAS, tables, next, null, Set.of(), more ? pages + 1 : 0, null, 0);
    }

    private ConvexSplit finished() {
        return new ConvexSplit(scope, Phase.DONE, List.of(), null, null, Set.of(), 0, null, 0);
    }

    /**
     * Ensures restored progress matches the configured deployment, selection and read mode.
     *
     * <p>Malformed cursors and positions fail before a worker starts an HTTP call.
     */
    void validate(ConvexSourceOptions config) {
        if (!config.scope.equals(scope)) {
            throw ConvexConnection.invalid("checkpoint", "read scope changed");
        }
        if (phase == null
                || pages < 0
                || pages > config.maxPages
                || published < 0
                || published > MAX_ROWS
                || (published == 0) != (fingerprint == null)
                || (timestamp != null && timestamp < 0L)
                || tables.size() > MAX_TABLES
                || seenSnapshotCursors.size() > config.maxPages) {
            throw ConvexConnection.invalid("checkpoint", "invalid saved cursor position");
        }
        if (phase == Phase.DISCOVERY || phase == Phase.DONE) {
            if (!tables.isEmpty()
                    || timestamp != null
                    || snapshotCursor != null
                    || !seenSnapshotCursors.isEmpty()
                    || pages != 0
                    || published != 0) {
                throw ConvexConnection.invalid(
                        "checkpoint", "invalid discovery or terminal position");
            }
            return;
        }
        if (tables.isEmpty()
                || new HashSet<>(tables).size() != tables.size()
                || tables.stream()
                        .anyMatch(
                                table ->
                                        !ConvexSourceOptions.component(table.component)
                                                || !ConvexConnection.identifier(table.table)
                                                || !config.components.isEmpty()
                                                        && !config.components.contains(
                                                                table.component)
                                                || !config.tables.isEmpty()
                                                        && !config.tables.contains(table.table))) {
            throw ConvexConnection.invalid("checkpoint", "invalid selected Convex tables");
        }
        if (phase == Phase.DELTAS) {
            if (config.mode == ConvexSourceOptions.Mode.SNAPSHOT
                    || timestamp == null
                    || snapshotCursor != null
                    || !seenSnapshotCursors.isEmpty()) {
                throw ConvexConnection.invalid("checkpoint", "invalid delta cursor");
            }
        } else if (config.startCursor != null
                || seenSnapshotCursors.size() != pages
                || (snapshotCursor == null) != (pages == 0)
                || (snapshotCursor != null
                        && (timestamp == null
                                || !cursor(snapshotCursor)
                                || !seenSnapshotCursors.contains(
                                        ConvexConnection.digest(snapshotCursor))))
                || (published > 0 && timestamp == null)) {
            throw ConvexConnection.invalid("checkpoint", "invalid snapshot cursor");
        }
    }

    static boolean cursor(String value) {
        return value != null && !value.isEmpty() && value.length() <= MAX_CURSOR;
    }

    /**
     * Identifies read requests and the terminal state.
     *
     * <p>A completed scan never sends another Convex request.
     */
    enum Phase {
        DISCOVERY("schema"),
        SNAPSHOT("snapshot"),
        DELTAS("deltas"),
        DONE("terminal");

        final String tag;

        Phase(String tag) {
            this.tag = tag;
        }

        ConvexReadException failure(String message) {
            return new ConvexReadException(tag, message);
        }
    }
}
