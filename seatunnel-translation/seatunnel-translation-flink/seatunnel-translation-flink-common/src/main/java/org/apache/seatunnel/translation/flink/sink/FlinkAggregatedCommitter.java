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

package org.apache.seatunnel.translation.flink.sink;

import org.apache.seatunnel.api.sink.SinkAggregatedCommitter;

import org.apache.flink.api.connector.sink.Committer;

import java.io.IOException;
import java.util.Collections;
import java.util.List;

/**
 * Runs a {@link SinkAggregatedCommitter} as the local committer of a Flink sink, in every sink
 * subtask. It is used for sinks that had a local committer in an earlier release, so the operators
 * and the state of their savepoints stay the same.
 *
 * @param <CommT> The generic type of commit message
 * @param <GlobalCommT> The generic type of global commit message type
 */
class FlinkAggregatedCommitter<CommT, GlobalCommT> implements Committer<CommitWrapper<CommT>> {

    private final FlinkGlobalCommitter<CommT, GlobalCommT> committer;

    FlinkAggregatedCommitter(SinkAggregatedCommitter<CommT, GlobalCommT> aggregatedCommitter) {
        this.committer = new FlinkGlobalCommitter<>(aggregatedCommitter);
    }

    /** Commits restored and new transactions. Throws if one of them stays unresolved. */
    @Override
    public List<CommitWrapper<CommT>> commit(List<CommitWrapper<CommT>> committables)
            throws IOException {
        if (!committables.isEmpty()) {
            committer.commit(Collections.singletonList(committer.combine(committables)));
        }
        return Collections.emptyList();
    }

    @Override
    public void close() throws Exception {
        committer.close();
    }
}
