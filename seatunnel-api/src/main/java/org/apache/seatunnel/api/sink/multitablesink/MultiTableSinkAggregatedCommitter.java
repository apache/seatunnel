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

import org.apache.seatunnel.api.sink.MultiTableResourceManager;
import org.apache.seatunnel.api.sink.SinkAggregatedCommitter;
import org.apache.seatunnel.api.sink.SupportMultiTableSinkAggregatedCommitter;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;

@Slf4j
public class MultiTableSinkAggregatedCommitter
        implements SinkAggregatedCommitter<MultiTableCommitInfo, MultiTableAggregatedCommitInfo> {

    private final Map<String, SinkAggregatedCommitter<?, ?>> aggCommitters;

    private transient MultiTableResourceManager resourceManager = null;

    public MultiTableSinkAggregatedCommitter(
            Map<String, SinkAggregatedCommitter<?, ?>> aggCommitters) {
        this.aggCommitters = aggCommitters;
    }

    @Override
    public void init() {
        initResourceManager();
    }

    private void initResourceManager() {
        for (String tableIdentifier : aggCommitters.keySet()) {
            SinkAggregatedCommitter<?, ?> aggCommitter = aggCommitters.get(tableIdentifier);
            if (!(aggCommitter instanceof SupportMultiTableSinkAggregatedCommitter)) {
                break;
            }
            resourceManager =
                    ((SupportMultiTableSinkAggregatedCommitter<?>) aggCommitter)
                            .initMultiTableResourceManager(aggCommitters.size(), 1);
            break;
        }
        for (SinkAggregatedCommitter<?, ?> aggCommitter : aggCommitters.values()) {
            aggCommitter.init();
            if (resourceManager != null) {
                ((SupportMultiTableSinkAggregatedCommitter<?>) aggCommitter)
                        .setMultiTableResourceManager(resourceManager, 0);
            }
        }
    }

    @Override
    public List<MultiTableAggregatedCommitInfo> commit(
            List<MultiTableAggregatedCommitInfo> aggregatedCommitInfo) throws IOException {
        return commit(aggregatedCommitInfo, () -> {});
    }

    /** Scope permission to this notification, including every underlying table. */
    public List<MultiTableAggregatedCommitInfo> commit(
            List<MultiTableAggregatedCommitInfo> aggregatedCommitInfo, Runnable checkAccess)
            throws IOException {
        return commitPerTable(aggregatedCommitInfo, false, checkAccess);
    }

    // Restore must reach each table's restoreCommit, which may treat already-resolved commits
    // differently from commit; the inherited default would route it to commit instead.
    @Override
    public List<MultiTableAggregatedCommitInfo> restoreCommit(
            List<MultiTableAggregatedCommitInfo> aggregatedCommitInfo) throws IOException {
        return restoreCommit(aggregatedCommitInfo, () -> {});
    }

    /** Scope permission to this notification, including every underlying table. */
    public List<MultiTableAggregatedCommitInfo> restoreCommit(
            List<MultiTableAggregatedCommitInfo> aggregatedCommitInfo, Runnable checkAccess)
            throws IOException {
        return commitPerTable(aggregatedCommitInfo, true, checkAccess);
    }

    private List<MultiTableAggregatedCommitInfo> commitPerTable(
            List<MultiTableAggregatedCommitInfo> aggregatedCommitInfo,
            boolean restore,
            Runnable checkAccess)
            throws IOException {
        List<MultiTableAggregatedCommitInfo> errorList = new ArrayList<>();
        for (String sinkIdentifier : aggCommitters.keySet()) {
            SinkAggregatedCommitter<?, ?> sinkCommitter = aggCommitters.get(sinkIdentifier);
            if (sinkCommitter != null) {
                List commitInfo =
                        aggregatedCommitInfo.stream()
                                .map(
                                        multiTableCommitInfo ->
                                                multiTableCommitInfo
                                                        .getCommitInfo()
                                                        .get(sinkIdentifier))
                                .filter(Objects::nonNull)
                                .collect(Collectors.toList());
                checkAccess.run();
                List errCommitList =
                        restore
                                ? sinkCommitter.restoreCommit(commitInfo)
                                : sinkCommitter.commit(commitInfo);
                if (errCommitList.size() == 0) {
                    continue;
                }

                for (int i = 0; i < errCommitList.size(); i++) {
                    if (errorList.size() < i + 1) {
                        errorList.add(i, new MultiTableAggregatedCommitInfo(new HashMap<>()));
                    }
                    errorList.get(i).getCommitInfo().put(sinkIdentifier, errCommitList.get(i));
                }
            }
        }
        return errorList;
    }

    @Override
    public MultiTableAggregatedCommitInfo combine(List<MultiTableCommitInfo> commitInfos) {
        Map<String, Object> commitInfo = new HashMap<>();
        for (String sinkIdentifier : aggCommitters.keySet()) {
            SinkAggregatedCommitter<?, ?> sinkCommitter = aggCommitters.get(sinkIdentifier);
            if (sinkCommitter != null) {
                List commits =
                        commitInfos.stream()
                                .flatMap(
                                        multiTableCommitInfo ->
                                                multiTableCommitInfo.getCommitInfo().entrySet()
                                                        .stream()
                                                        .filter(
                                                                m ->
                                                                        m.getKey()
                                                                                .getTableIdentifier()
                                                                                .equals(
                                                                                        sinkIdentifier))
                                                        .map(Map.Entry::getValue))
                                .collect(Collectors.toList());
                commitInfo.put(sinkIdentifier, sinkCommitter.combine(commits));
            }
        }
        return new MultiTableAggregatedCommitInfo(commitInfo);
    }

    @Override
    public void abort(List<MultiTableAggregatedCommitInfo> aggregatedCommitInfo) throws Exception {
        abort(aggregatedCommitInfo, () -> {});
    }

    /**
     * Connector errors keep their usual best-effort semantics. Lost permission stops all later
     * aborts, even if an earlier table failed.
     */
    public void abort(
            List<MultiTableAggregatedCommitInfo> aggregatedCommitInfo, Runnable checkAccess)
            throws Exception {
        Throwable firstE = null;
        for (String sinkIdentifier : aggCommitters.keySet()) {
            SinkAggregatedCommitter<?, ?> sinkCommitter = aggCommitters.get(sinkIdentifier);
            if (sinkCommitter != null) {
                List commitInfo =
                        aggregatedCommitInfo.stream()
                                .map(
                                        multiTableCommitInfo ->
                                                multiTableCommitInfo
                                                        .getCommitInfo()
                                                        .get(sinkIdentifier))
                                .filter(Objects::nonNull)
                                .collect(Collectors.toList());
                checkAccess.run();
                try {
                    sinkCommitter.abort(commitInfo);
                } catch (Throwable e) {
                    log.error("abort sink committer error", e);
                    if (firstE == null) {
                        firstE = e;
                    }
                }
            }
        }
        if (firstE != null) {
            throw new RuntimeException(firstE);
        }
    }

    @Override
    public void close() throws IOException {
        Throwable firstE = null;
        for (String sinkIdentifier : aggCommitters.keySet()) {
            SinkAggregatedCommitter<?, ?> sinkCommitter = aggCommitters.get(sinkIdentifier);
            if (sinkCommitter != null) {
                try {
                    sinkCommitter.close();
                } catch (Throwable e) {
                    log.error("close sink committer error", e);
                    if (firstE == null) {
                        firstE = e;
                    }
                }
            }
        }
        if (firstE != null) {
            throw new RuntimeException(firstE);
        }
        try {
            if (resourceManager != null) {
                resourceManager.close();
            }
        } catch (Throwable e) {
            log.error("close resourceManager error", e);
        }
    }
}
