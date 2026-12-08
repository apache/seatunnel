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

package org.apache.seatunnel.engine.core.checkpoint;

import org.apache.seatunnel.api.state.CheckpointListener;

/**
 * Task-side notifications of a distributed checkpoint's outcome. A successful checkpoint has two
 * notification phases. The coordinator waits for every completion callback to finish before it
 * sends any end notification for that checkpoint.
 *
 * <pre>
 * coordinator               task A                 task B
 *     |--- complete(id) ------&gt;|                      |
 *     |--- complete(id) ----------------------------&gt;|
 *     |&lt;----- both completion callbacks return ------|
 *     |--- end(id) ----------&gt;|                      |
 *     |--- end(id) ---------------------------------&gt;|
 * </pre>
 */
public interface InternalCheckpointListener extends CheckpointListener {

    /**
     * Called after the checkpoint completes. A callback failure is reported to the coordinator; the
     * completed checkpoint remains available for recovery.
     */
    @Override
    default void notifyCheckpointComplete(long checkpointId) throws Exception {}

    /** Called when the checkpoint is aborted so the task can release its pending state. */
    @Override
    default void notifyCheckpointAborted(long checkpointId) throws Exception {}

    /**
     * Called after all tasks have processed {@link #notifyCheckpointComplete(long)} for this ID.
     */
    default void notifyCheckpointEnd(long checkpointId) throws Exception {}
}
