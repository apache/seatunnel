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

import java.io.IOException;
import java.util.List;

/**
 * A {@link SinkCommitter} whose commit information can be committed again after the engine restored
 * the checkpoint that produced it.
 *
 * <p>A plain committer commits the information of a checkpoint from task memory once the checkpoint
 * completed. When that commit fails, or the task is lost before it runs, the restored task no
 * longer has the information and the checkpoint's data is never committed. When the sink also
 * implements {@link SupportRestorableCommit} and returns true from {@link
 * SupportRestorableCommit#isCommitRestorable()}, the Zeta engine stores the information in the
 * checkpoint, next to the writer state, and on automatic recovery from that checkpoint calls {@link
 * #restoreCommit(List)} before it creates the writer. In a job the user restored with {@code -r},
 * only checkpoints that this run completed itself qualify, never the checkpoint the user restored
 * from. Other sinks keep their current behavior, and the Flink and Spark translations never call
 * it.
 */
public interface RestorableSinkCommitter<CommitInfoT> extends SinkCommitter<CommitInfoT> {

    /**
     * Commits commit information restored from a checkpoint.
     *
     * <p>The information may already have been committed before the restore, so this method must
     * return normally both when it commits the information now and when the external system reports
     * it as committed already. It must throw when the outcome is anything else, for example when
     * the transaction was aborted, timed out, expired or is unknown: the engine then fails this
     * recovery attempt instead of continuing without the checkpoint's data.
     *
     * @param commitInfos the commit information of the restored checkpoint
     * @throws IOException if the information is not committed and cannot be committed
     */
    void restoreCommit(List<CommitInfoT> commitInfos) throws IOException;
}
