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

package org.apache.seatunnel.engine.cluster.raft;

import org.apache.seatunnel.api.annotation.Experimental;
import org.apache.seatunnel.engine.cluster.committer.MetadataCommitter;
import org.apache.seatunnel.engine.cluster.exception.ClusterUnavailableException;
import org.apache.seatunnel.engine.cluster.metadata.MetadataRecord;

import java.util.List;
import java.util.Objects;

/**
 * {@link MetadataCommitter} backed by the Ratis metadata log.
 *
 * <p>Besides waiting for a majority, it waits until the local state machine has applied the
 * committed entry. That gives the coordinator read-your-writes semantics on its local mirror, which
 * domain transitions that read the current state before writing rely on.
 */
@Experimental
public final class RaftMetadataCommitter implements MetadataCommitter {

    public static final long DEFAULT_APPLY_TIMEOUT_MILLIS = 5_000L;

    private final RatisMetadataClient client;
    private final RatisMetadataStateMachine stateMachine;
    private final long applyTimeoutMillis;

    public RaftMetadataCommitter(
            RatisMetadataClient client,
            RatisMetadataStateMachine stateMachine,
            long applyTimeoutMillis) {
        this.client = Objects.requireNonNull(client, "client");
        this.stateMachine = Objects.requireNonNull(stateMachine, "stateMachine");
        if (applyTimeoutMillis <= 0) {
            throw new IllegalArgumentException(
                    "applyTimeoutMillis must be positive, got " + applyTimeoutMillis);
        }
        this.applyTimeoutMillis = applyTimeoutMillis;
    }

    public RaftMetadataCommitter(
            RatisMetadataClient client, RatisMetadataStateMachine stateMachine) {
        this(client, stateMachine, DEFAULT_APPLY_TIMEOUT_MILLIS);
    }

    @Override
    public void commit(List<MetadataRecord> records) {
        RatisMetadataClient.MetadataCommit commit = client.submit(records);
        try {
            if (!stateMachine.awaitApplied(commit.getLogIndex(), applyTimeoutMillis)) {
                throw new ClusterUnavailableException(
                        "Committed metadata at log index "
                                + commit.getLogIndex()
                                + " but the local state machine did not apply it within "
                                + applyTimeoutMillis
                                + " ms");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ClusterUnavailableException(
                    "Interrupted while waiting for metadata to apply locally", e);
        }
    }
}
