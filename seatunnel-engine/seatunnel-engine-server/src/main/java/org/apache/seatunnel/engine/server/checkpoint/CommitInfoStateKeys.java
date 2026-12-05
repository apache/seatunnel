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

package org.apache.seatunnel.engine.server.checkpoint;

import org.apache.seatunnel.api.sink.SeaTunnelSink;
import org.apache.seatunnel.api.sink.SupportRestorableCommit;
import org.apache.seatunnel.engine.core.dag.actions.Action;
import org.apache.seatunnel.engine.core.dag.actions.SinkAction;

/**
 * The checkpoint state key under which a sink stores its commit information, see {@link
 * SupportRestorableCommit}. Kept out of {@link ActionStateKey}, which is serialized, so that class
 * keeps its shape.
 */
public final class CommitInfoStateKeys {

    private static final String SUFFIX = " - commit info";

    private CommitInfoStateKeys() {}

    /**
     * The key of the sink's commit information, next to its writer state under {@link
     * ActionStateKey#of(Action)}.
     */
    public static ActionStateKey of(Action sinkAction) {
        return new ActionStateKey(ActionStateKey.of(sinkAction).getName() + SUFFIX);
    }

    /** Whether the key was made by {@link #of(Action)}. */
    public static boolean isCommitInfoKey(ActionStateKey key) {
        return key.getName() != null && key.getName().endsWith(SUFFIX);
    }

    /**
     * Whether the action is a sink that stores its commit information under {@link #of(Action)}:
     * the sink declares {@link SupportRestorableCommit} for its configured mode and has a commit
     * information serializer. It reads only the sink's configuration, so the master and the workers
     * get the same answer without creating a committer.
     */
    public static boolean hasCommitInfo(Action action) {
        if (!(action instanceof SinkAction)) {
            return false;
        }
        SeaTunnelSink<?, ?, ?, ?> sink = ((SinkAction<?, ?, ?, ?>) action).getSink();
        return sink instanceof SupportRestorableCommit
                && ((SupportRestorableCommit) sink).isCommitRestorable()
                && sink.getCommitInfoSerializer().isPresent();
    }
}
