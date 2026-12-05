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

package org.apache.seatunnel.engine.e2e.commitfailure;

import org.apache.seatunnel.api.sink.SinkAggregatedCommitter;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.util.Collections;
import java.util.List;

/**
 * Aggregated committer of {@link CommitFailureSink}.
 *
 * <p>It reports every commit and every {@code restoreCommit} it receives, and rejects exactly one
 * armed commit. Because the engine runs this commit only after the checkpoint became durable, the
 * rejected commit is the post-durability step of the checkpoint under test: the engine has to fail
 * and restore the pipeline from that same checkpoint, and hand the pending aggregated commit info
 * back to the restored committer through {@code restoreCommit}.
 *
 * <p>The instance is created on the master while the physical plan is built and is then shipped to
 * the worker as part of the committer task, so it keeps only the serializable probe key and looks
 * the recorder up lazily.
 */
@Slf4j
public class CommitFailureAggregatedCommitter implements SinkAggregatedCommitter<String, String> {

    private final String probeKey;

    public CommitFailureAggregatedCommitter(String probeKey) {
        this.probeKey = probeKey;
    }

    @Override
    public List<String> commit(List<String> aggregatedCommitInfo) throws IOException {
        CommitFailureProbe.Recorder recorder = CommitFailureProbe.recorder(probeKey);
        long rows = rows(aggregatedCommitInfo);
        recorder.recordCommit(rows);
        if (recorder.markCommitFailureInjected()) {
            recorder.recordCommitFailure(rows);
            log.warn(
                    "Commit-failure sink committer rejecting the commit of the checkpoint with {}"
                            + " rows",
                    rows);
            throw new IOException(
                    CommitFailureProbe.COMMIT_FAILURE_MESSAGE + " after " + rows + " rows");
        }
        return Collections.emptyList();
    }

    /**
     * Receives the aggregated commit info that was pending when the pipeline was restored.
     *
     * <p>The default implementation re-commits it, which is exactly the behavior under test: the
     * commit of the durable checkpoint must not be lost when the first attempt throws. The
     * observation is recorded before delegating so a failed re-commit is still visible to the test.
     */
    @Override
    public List<String> restoreCommit(List<String> aggregatedCommitInfo) throws IOException {
        CommitFailureProbe.recorder(probeKey).recordRestoreCommit(rows(aggregatedCommitInfo));
        return commit(aggregatedCommitInfo);
    }

    @Override
    public String combine(List<String> commitInfos) {
        return String.join(",", commitInfos);
    }

    @Override
    public void abort(List<String> aggregatedCommitInfo) {}

    @Override
    public void close() {}

    /** Returns the largest row counter carried by the aggregated commit info, or -1 if empty. */
    private static long rows(List<String> aggregatedCommitInfo) {
        long rows = -1L;
        if (aggregatedCommitInfo == null) {
            return rows;
        }
        for (String commitInfo : aggregatedCommitInfo) {
            if (commitInfo == null || commitInfo.isEmpty()) {
                continue;
            }
            for (String part : commitInfo.split(",")) {
                rows = Math.max(rows, Long.parseLong(part));
            }
        }
        return rows;
    }
}
