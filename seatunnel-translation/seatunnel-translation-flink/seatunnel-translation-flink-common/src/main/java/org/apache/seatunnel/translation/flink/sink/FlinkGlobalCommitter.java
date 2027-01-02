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

import org.apache.seatunnel.api.sink.MultiTableResourceManager;
import org.apache.seatunnel.api.sink.SinkAggregatedCommitter;
import org.apache.seatunnel.api.sink.SupportResourceShare;

import org.apache.flink.api.connector.sink.GlobalCommitter;
import org.apache.flink.api.connector.sink.Sink;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;

/**
 * The committer wrapper of {@link SinkAggregatedCommitter}, which is created by {@link
 * Sink#createGlobalCommitter()}, used to unify the different implementations of {@link
 * SinkAggregatedCommitter}
 *
 * @param <CommT> The generic type of commit message type
 * @param <GlobalCommT> The generic type of global commit message type
 */
@Slf4j
public class FlinkGlobalCommitter<CommT, GlobalCommT>
        implements GlobalCommitter<CommitWrapper<CommT>, GlobalCommT> {

    private final SinkAggregatedCommitter<CommT, GlobalCommT> aggregatedCommitter;

    private MultiTableResourceManager resourceManager;
    private final RecoveredCommitTracker tracker;
    private final java.lang.ref.ReferenceQueue<GlobalCommT> recoveredQueue =
            new java.lang.ref.ReferenceQueue<>();
    private final java.util.Map<IdentityReference<GlobalCommT>, List<CommitWrapper<CommT>>>
            recovered = new java.util.HashMap<>();

    private static final class IdentityReference<T> extends java.lang.ref.WeakReference<T> {
        private final int hash;

        IdentityReference(T value, java.lang.ref.ReferenceQueue<T> queue) {
            super(value, queue);
            hash = System.identityHashCode(value);
        }

        public int hashCode() {
            return hash;
        }

        public boolean equals(Object other) {
            return this == other
                    || (other instanceof IdentityReference
                            && get() != null
                            && get() == ((IdentityReference<?>) other).get());
        }
    }

    private void cleanRecovered() {
        java.lang.ref.Reference<? extends GlobalCommT> reference;
        while ((reference = recoveredQueue.poll()) != null) {
            recovered.remove(reference);
        }
    }

    private void markRecovered(GlobalCommT value) {
        cleanRecovered();
        recovered.put(new IdentityReference<>(value, recoveredQueue), Collections.emptyList());
    }

    private boolean isRecovered(GlobalCommT value) {
        cleanRecovered();
        return recovered.containsKey(new IdentityReference<>(value, null));
    }

    FlinkGlobalCommitter(SinkAggregatedCommitter<CommT, GlobalCommT> aggregatedCommitter) {
        this(aggregatedCommitter, null);
    }

    FlinkGlobalCommitter(
            SinkAggregatedCommitter<CommT, GlobalCommT> aggregatedCommitter,
            RecoveredCommitTracker tracker) {
        this.tracker = tracker;
        this.aggregatedCommitter = aggregatedCommitter;
        if (this.aggregatedCommitter instanceof SupportResourceShare) {
            resourceManager =
                    ((SupportResourceShare) this.aggregatedCommitter)
                            .initMultiTableResourceManager(1, 1);
        }
        aggregatedCommitter.init();
        if (resourceManager != null) {
            ((SupportResourceShare) this.aggregatedCommitter)
                    .setMultiTableResourceManager(resourceManager, 0);
        }
    }

    @Override
    public List<GlobalCommT> filterRecoveredCommittables(List globalCommittables)
            throws IOException {
        if (tracker != null) {
            tracker.finishRestore();
        }
        List<GlobalCommT> pending = aggregatedCommitter.restoreCommit(globalCommittables);
        if (pending != null) {
            pending.forEach(this::markRecovered);
        }
        failIfPending(pending, "restoreCommit");
        return Collections.emptyList();
    }

    @Override
    public GlobalCommT combine(List<CommitWrapper<CommT>> committables) throws IOException {
        GlobalCommT combined =
                aggregatedCommitter.combine(
                        committables.stream()
                                .map(CommitWrapper::getCommit)
                                .collect(Collectors.toList()));
        if (committables.stream().anyMatch(CommitWrapper::isRecovered)) {
            // SinkV1Adapter checkpoints the original committables and recombines them on retry.
            // Keep their writer boundaries: independently committed writers need not form a prefix
            // of this aggregate. The aggregate itself remains compatible with the legacy
            // serializer.
            cleanRecovered();
            recovered.put(
                    new IdentityReference<>(combined, recoveredQueue),
                    new ArrayList<>(committables));
        } else if (isRecovered(combined)) {
            throw new IOException("Aggregated committer reused a pending restored transaction");
        }
        return combined;
    }

    @Override
    public List<GlobalCommT> commit(List<GlobalCommT> globalCommittables) throws IOException {
        List<GlobalCommT> replay = new ArrayList<>();
        List<GlobalCommT> live = new ArrayList<>();
        for (GlobalCommT committable : globalCommittables) {
            if (!isRecovered(committable)) {
                live.add(committable);
                continue;
            }
            List<CommitWrapper<CommT>> writers =
                    recovered.get(new IdentityReference<>(committable, null));
            if (writers.isEmpty()) {
                replay.add(committable);
                continue;
            }
            List<CommT> liveWriters = new ArrayList<>();
            for (CommitWrapper<CommT> writer : writers) {
                if (writer.isRecovered()) {
                    replay.add(
                            aggregatedCommitter.combine(
                                    Collections.singletonList(writer.getCommit())));
                } else {
                    liveWriters.add(writer.getCommit());
                }
            }
            if (!liveWriters.isEmpty()) {
                live.add(aggregatedCommitter.combine(liveWriters));
            }
        }
        if (!replay.isEmpty()) {
            List<GlobalCommT> retry = aggregatedCommitter.restoreCommit(replay);
            if (retry != null && !retry.isEmpty()) {
                retry.forEach(this::markRecovered);
                failIfPending(
                        retry,
                        live.isEmpty()
                                ? "restoreCommit"
                                : "restoreCommit=" + retry.size() + ", commit=deferred");
            }
        }
        if (!live.isEmpty()) {
            List<GlobalCommT> pending = aggregatedCommitter.commit(live);
            if (pending != null && !pending.isEmpty()) {
                failIfPending(pending, "restoreCommit=0, commit=" + pending.size());
            }
        }
        globalCommittables.forEach(value -> recovered.remove(new IdentityReference<>(value, null)));
        return Collections.emptyList();
    }

    private void failIfPending(List<GlobalCommT> pending, String operation) throws IOException {
        if (pending != null && !pending.isEmpty()) {
            // Flink 1.15 retries pending global committables in a tight loop at end of input.
            // Fail instead: recovery replays checkpointed work through restoreCommit, without
            // acknowledging unresolved transactions or spinning indefinitely on permanent errors.
            throw new IOException(
                    "Aggregated commit has "
                            + pending.size()
                            + (pending.size() == 1
                                    ? " unresolved committable ("
                                    : " unresolved committables (")
                            + operation
                            + "); recovery is required");
        }
    }

    @Override
    public void endOfInput() throws IOException {}

    @Override
    public void close() throws Exception {
        // TODO we should move FlinkGlobalCommitter to WithPostCommitTopology with
        // StandardSinkTopologies#addGlobalCommitter,
        // because FlinkGlobalCommitter never invoke close method
        aggregatedCommitter.close();
        try {
            if (resourceManager != null) {
                resourceManager.close();
            }
        } catch (Throwable e) {
            log.error("close resourceManager error", e);
        }
    }
}
