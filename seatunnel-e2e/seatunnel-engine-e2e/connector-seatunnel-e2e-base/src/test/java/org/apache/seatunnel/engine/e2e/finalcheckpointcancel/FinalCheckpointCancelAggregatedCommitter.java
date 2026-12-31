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
package org.apache.seatunnel.engine.e2e.finalcheckpointcancel;

import org.apache.seatunnel.api.sink.SinkAggregatedCommitter;

import lombok.extern.slf4j.Slf4j;

import java.util.Collections;
import java.util.List;

/**
 * Aggregated committer of the probe sink. It records every commit and abort the engine asks for,
 * which is how the test proves that the staged commit of an unacknowledged final checkpoint was
 * never published after the job was cancelled.
 *
 * <p>The engine ships this committer to the worker inside the committer task, so it only carries
 * the probe key and looks the recorder up on every call; the recorder itself is not serializable.
 */
@Slf4j
public class FinalCheckpointCancelAggregatedCommitter
        implements SinkAggregatedCommitter<String, String> {

    private final String probeKey;

    public FinalCheckpointCancelAggregatedCommitter(String probeKey) {
        this.probeKey = probeKey;
    }

    @Override
    public List<String> commit(List<String> aggregatedCommitInfo) {
        log.warn("Committing aggregated commit info {}", aggregatedCommitInfo);
        FinalCheckpointCancelProbe.recorder(probeKey).recordCommit(aggregatedCommitInfo);
        return Collections.emptyList();
    }

    @Override
    public List<String> restoreCommit(List<String> aggregatedCommitInfo) {
        // The engine calls this hook on every committer start, also with no state to replay.
        // Only a replay that carries commit info is an observation; nothing is re-committed here,
        // so a replayed payload can never be mistaken for a commit the engine asked for.
        if (aggregatedCommitInfo != null && !aggregatedCommitInfo.isEmpty()) {
            FinalCheckpointCancelProbe.recorder(probeKey).recordRestoreCommit(aggregatedCommitInfo);
        }
        return Collections.emptyList();
    }

    @Override
    public String combine(List<String> commitInfos) {
        return String.join(",", commitInfos);
    }

    @Override
    public void abort(List<String> aggregatedCommitInfo) {
        FinalCheckpointCancelProbe.recorder(probeKey).recordAbort(aggregatedCommitInfo);
    }

    @Override
    public void close() {
        FinalCheckpointCancelProbe.recorder(probeKey).recordCommitterClose();
    }
}
