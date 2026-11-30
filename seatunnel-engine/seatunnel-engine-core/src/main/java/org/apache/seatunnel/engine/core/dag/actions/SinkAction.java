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

package org.apache.seatunnel.engine.core.dag.actions;

import org.apache.seatunnel.api.sink.RestorableSinkCommitter;
import org.apache.seatunnel.api.sink.SeaTunnelSink;
import org.apache.seatunnel.api.sink.SinkCommitter;
import org.apache.seatunnel.engine.core.job.ConnectorJarIdentifier;

import lombok.NonNull;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URL;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;

public class SinkAction<IN, StateT, CommitInfoT, AggregatedCommitInfoT> extends AbstractAction {
    private final SeaTunnelSink<IN, StateT, CommitInfoT, AggregatedCommitInfoT> sink;

    /** Lazily probed by {@link #hasRestorableCommitter()}; never serialized with the action. */
    private transient volatile Boolean restorableCommitter;

    public SinkAction(
            long id,
            @NonNull String name,
            @NonNull SeaTunnelSink<IN, StateT, CommitInfoT, AggregatedCommitInfoT> sink,
            @NonNull Set<URL> jarUrls,
            @NonNull Set<ConnectorJarIdentifier> connectorJarIdentifiers) {
        this(id, name, new ArrayList<>(), sink, jarUrls, connectorJarIdentifiers);
    }

    public SinkAction(
            long id,
            @NonNull String name,
            @NonNull List<Action> upstreams,
            @NonNull SeaTunnelSink<IN, StateT, CommitInfoT, AggregatedCommitInfoT> sink,
            @NonNull Set<URL> jarUrls,
            @NonNull Set<ConnectorJarIdentifier> connectorJarIdentifiers) {
        this(id, name, upstreams, sink, jarUrls, connectorJarIdentifiers, null);
    }

    public SinkAction(
            long id,
            @NonNull String name,
            @NonNull List<Action> upstreams,
            @NonNull SeaTunnelSink<IN, StateT, CommitInfoT, AggregatedCommitInfoT> sink,
            @NonNull Set<URL> jarUrls,
            @NonNull Set<ConnectorJarIdentifier> connectorJarIdentifiers,
            SinkConfig config) {
        super(id, name, upstreams, jarUrls, connectorJarIdentifiers, config);
        this.sink = sink;
    }

    public SeaTunnelSink<IN, StateT, CommitInfoT, AggregatedCommitInfoT> getSink() {
        return sink;
    }

    /**
     * Whether the Zeta engine stores this sink's commit information in the checkpoint and commits
     * it again on automatic recovery: the sink's committer is a {@link RestorableSinkCommitter} and
     * the sink has a commit information serializer.
     *
     * <p>The master registers the extra checkpoint state from this answer and the workers write and
     * restore it from the same answer, so both sides probe the sink the same way. The probe creates
     * one committer, once per action instance.
     *
     * @return true when the sink's committer opted in to {@link RestorableSinkCommitter}
     */
    public boolean hasRestorableCommitter() {
        Boolean restorable = restorableCommitter;
        if (restorable == null) {
            try {
                Optional<? extends SinkCommitter<CommitInfoT>> committer = sink.createCommitter();
                restorable =
                        committer.isPresent()
                                && committer.get() instanceof RestorableSinkCommitter
                                && sink.getCommitInfoSerializer().isPresent();
            } catch (IOException e) {
                throw new UncheckedIOException(
                        "Cannot create the committer of sink " + getName(), e);
            }
            restorableCommitter = restorable;
        }
        return restorable;
    }

    @Override
    public SinkConfig getConfig() {
        return (SinkConfig) super.getConfig();
    }
}
