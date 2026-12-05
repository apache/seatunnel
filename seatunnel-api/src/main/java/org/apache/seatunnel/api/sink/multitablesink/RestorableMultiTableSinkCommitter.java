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

package org.apache.seatunnel.api.sink.multitablesink;

import org.apache.seatunnel.api.sink.RestorableSinkCommitter;
import org.apache.seatunnel.api.sink.SinkCommitter;

import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * The {@link MultiTableSinkCommitter} of a {@link MultiTableSink} whose per-table committers are
 * all {@link RestorableSinkCommitter}s. {@link #restoreCommit(List)} hands every table's restored
 * commit information to that table's committer, the same way {@link #commit(List)} routes it.
 */
public class RestorableMultiTableSinkCommitter extends MultiTableSinkCommitter
        implements RestorableSinkCommitter<MultiTableCommitInfo> {

    private final Map<String, RestorableSinkCommitter<?>> restorableCommitters;

    RestorableMultiTableSinkCommitter(Map<String, RestorableSinkCommitter<?>> committers) {
        super(new HashMap<String, SinkCommitter<?>>(committers));
        this.restorableCommitters = committers;
    }

    /**
     * Returns the restorable variant when every per-table committer is restorable, otherwise the
     * plain {@link MultiTableSinkCommitter}, so a sink keeps today's behavior unless all of its
     * tables opt in.
     */
    static MultiTableSinkCommitter of(Map<String, SinkCommitter<?>> committers) {
        if (committers.values().stream()
                .allMatch(committer -> committer instanceof RestorableSinkCommitter)) {
            Map<String, RestorableSinkCommitter<?>> restorable = new HashMap<>();
            committers.forEach(
                    (table, committer) ->
                            restorable.put(table, (RestorableSinkCommitter<?>) committer));
            return new RestorableMultiTableSinkCommitter(restorable);
        }
        return new MultiTableSinkCommitter(committers);
    }

    @Override
    @SuppressWarnings({"unchecked", "rawtypes"})
    public void restoreCommit(List<MultiTableCommitInfo> commitInfos) throws IOException {
        for (Map.Entry<String, RestorableSinkCommitter<?>> entry :
                restorableCommitters.entrySet()) {
            String sinkIdentifier = entry.getKey();
            List commitInfo =
                    commitInfos.stream()
                            .flatMap(
                                    multiTableCommitInfo ->
                                            multiTableCommitInfo.getCommitInfo().entrySet().stream()
                                                    .filter(
                                                            info ->
                                                                    info.getKey()
                                                                            .getTableIdentifier()
                                                                            .equals(
                                                                                    sinkIdentifier)))
                            .map(Map.Entry::getValue)
                            .collect(Collectors.toList());
            if (!commitInfo.isEmpty()) {
                ((RestorableSinkCommitter) entry.getValue()).restoreCommit(commitInfo);
            }
        }
    }
}
