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

package org.apache.seatunnel.engine.imap.storage.file.compaction;

import org.apache.hadoop.fs.Path;

import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;

/** Selects the sealed prefix of one writer's region, including its previous snapshot. */
@Slf4j
public final class RegionCompactionPlanner implements CompactionPlanner {
    // How many sealed segments a region may hold for compaction. The writer seals without waiting
    // for the compaction thread, which every region shares: that thread may be busy in another
    // region or fail every run of this one. The limit therefore applies from the first segment
    // and needs no report from a run. It bounds the paths a region holds and the plan a run reads.
    static final int MAX_SEALED_SEGMENTS = 1024;

    private final Path directory;
    private final Set<Path> sealedFiles = new LinkedHashSet<>();
    private Path snapshot;
    // Set by a failed seal, a deferred plan, or a segment sealed past the limit. Nothing in this
    // region is selected again; a restarted writer opens a new region with its own planner.
    private boolean paused;

    public RegionCompactionPlanner(Path directory) {
        this.directory = directory;
    }

    /**
     * Called only after the writer has successfully closed the segment. A segment sealed while
     * {@code MAX_SEALED_SEGMENTS} others still wait for a commit pauses the region instead of being
     * retained.
     */
    public synchronized void sealed(Path path) {
        if (!directory.equals(path.getParent())) {
            throw new IllegalArgumentException(
                    "Sealed WAL is outside the writer's region: " + path);
        }
        if (paused) {
            return;
        }
        if (sealedFiles.size() >= MAX_SEALED_SEGMENTS) {
            pause(
                    "after more than "
                            + MAX_SEALED_SEGMENTS
                            + " sealed segments waited for compaction");
            return;
        }
        sealedFiles.add(path);
    }

    /**
     * Keeps an uncertain segment and every later segment outside compaction. Selecting beyond it
     * would move later mutations before the failed file when the snapshot replaces the prefix.
     */
    public synchronized void failedSeal(Path path) {
        if (!directory.equals(path.getParent())) {
            throw new IllegalArgumentException(
                    "Failed WAL is outside the writer's region: " + path);
        }
        if (!paused) {
            pause("after a write or seal failure in " + path);
        }
    }

    /**
     * Stops compacting this region. A plan always starts with the same snapshot and segments in the
     * same order, so a compaction limit is reached again at the same record. Selecting again after
     * every sealed segment would reread the whole prefix each time and keep every sealed path.
     */
    @Override
    public synchronized void deferred(CompactionPlan plan) {
        if (!paused) {
            pause("after a compaction limit deferred its inputs");
        }
    }

    @Override
    public synchronized Optional<CompactionPlan> plan() {
        if (paused || sealedFiles.isEmpty()) {
            return Optional.empty();
        }
        List<Path> inputs = new ArrayList<>();
        if (snapshot != null) {
            inputs.add(snapshot);
        }
        inputs.addAll(sealedFiles);
        return Optional.of(new CompactionPlan(inputs, directory));
    }

    @Override
    public synchronized void committed(CompactionPlan plan, Path snapshot) {
        sealedFiles.removeAll(plan.getInputs());
        this.snapshot = snapshot;
    }

    /** Drops the sealed paths because nothing selects them again; the files stay on disk. */
    private void pause(String reason) {
        paused = true;
        sealedFiles.clear();
        log.warn(
                "Paused IMap WAL compaction for region {} {}. Existing files are retained and "
                        + "replayed; later writes use new segments, and a restarted writer "
                        + "compacts its new region.",
                directory,
                reason);
    }
}
