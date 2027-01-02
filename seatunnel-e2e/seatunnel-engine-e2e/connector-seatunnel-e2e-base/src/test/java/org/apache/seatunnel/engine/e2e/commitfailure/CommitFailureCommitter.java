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

import org.apache.seatunnel.api.sink.SinkCommitter;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.util.Collections;
import java.util.List;

/**
 * Committer of {@link CommitFailureSink} when it commits in the writer's own task.
 *
 * <p>It reports every commit it receives and rejects exactly one armed commit. The engine runs this
 * commit only after the checkpoint became durable and has no committer task to keep the commit
 * info, so after the rejected commit the restored writer task must be asked to commit the same
 * commit info again.
 */
@Slf4j
public class CommitFailureCommitter implements SinkCommitter<String> {

    private final String probeKey;

    public CommitFailureCommitter(String probeKey) {
        this.probeKey = probeKey;
    }

    @Override
    public List<String> commit(List<String> commitInfos) throws IOException {
        CommitFailureProbe.Recorder recorder = CommitFailureProbe.recorder(probeKey);
        long rows = CommitFailureAggregatedCommitter.rows(commitInfos);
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

    @Override
    public void abort(List<String> commitInfos) {}
}
