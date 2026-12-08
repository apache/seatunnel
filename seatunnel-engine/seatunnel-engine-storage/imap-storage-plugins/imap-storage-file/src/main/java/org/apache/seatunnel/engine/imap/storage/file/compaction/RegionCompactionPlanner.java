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
    // How many more segments a region may seal after a failed run and before its next commit. The
    // failure may be transient, so the region keeps its inputs and retries them. The cap bounds
    // the paths it holds, and the plan it rereads, when no run commits again.
    static final int MAX_SEGMENTS_AFTER_FAILED_RUN = 1024;

    private final Path directory;
    private final Set<Path> sealedFiles = new LinkedHashSet<>();
    private Path snapshot;
    // Set by a failed seal, a deferred plan, or too many segments sealed after a failed run.
    // Nothing in this region is selected again; a restarted writer opens a new region with its
    // own planner.
    private boolean paused;
    // The size sealedFiles may reach. Unlimited until a run fails; the next commit lifts it again.
    private long sealedLimit = Long.MAX_VALUE;

    public RegionCompactionPlanner(Path directory) {
        this.directory = directory;
    }

    /**
     * Called only after the writer has successfully closed the segment. A segment sealed past the
     * limit that a failed run set pauses the region instead of being retained.
     */
    public synchronized void sealed(Path path) {
        if (!directory.equals(path.getParent())) {
            throw new IllegalArgumentException(
                    "Sealed WAL is outside the writer's region: " + path);
        }
        if (paused) {
            return;
        }
        if (sealedFiles.size() >= sealedLimit) {
            pause(
                    "after "
                            + MAX_SEGMENTS_AFTER_FAILED_RUN
                            + " more segments were sealed while no compaction run committed");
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
     * same order, so a capacity limit is reached again at the same record, and an unresolved
     * expiration time stays unresolved unless a newer mutation of that key is written. Selecting
     * again after every sealed segment would reread the whole prefix each time and keep every
     * sealed path.
     */
    @Override
    public synchronized void deferred(CompactionPlan plan) {
        if (!paused) {
            pause("after a compaction limit or an unresolved expiration time deferred its inputs");
        }
    }

    /**
     * Starts counting the segments sealed from here on. The selected inputs stay, because the next
     * run may succeed; only a region that keeps sealing without a commit reaches the limit.
     */
    @Override
    public synchronized void runFailed() {
        if (!paused && sealedLimit == Long.MAX_VALUE) {
            sealedLimit = sealedFiles.size() + (long) MAX_SEGMENTS_AFTER_FAILED_RUN;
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
        sealedLimit = Long.MAX_VALUE;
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
