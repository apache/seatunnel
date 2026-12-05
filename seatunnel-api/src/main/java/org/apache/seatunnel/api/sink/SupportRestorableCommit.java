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

package org.apache.seatunnel.api.sink;

/**
 * Declares whether a sink, in its configured mode, prepares transactions that its committer can
 * commit again after a restore, see {@link RestorableSinkCommitter}.
 *
 * <p>The Zeta engine asks this while it plans the job, on the master and on every worker, to decide
 * whether the sink stores its commit information in each checkpoint. A sink that does not implement
 * this interface never does. The answer must come from the sink's configuration only: the method
 * must not create committers, clients or connections, and it must return the same value every time.
 */
public interface SupportRestorableCommit {

    /**
     * Whether the sink, with its current configuration, prepares transactions whose commit can be
     * repeated after a restore. When this returns true, {@link SeaTunnelSink#createCommitter()}
     * must return a {@link RestorableSinkCommitter} and {@link
     * SeaTunnelSink#getCommitInfoSerializer()} a serializer.
     *
     * @return true when the engine should store the commit information in the checkpoint
     */
    boolean isCommitRestorable();
}
