/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.seatunnel.engine.core.checkpoint;

import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.job.PipelineStatus;

/**
 * Allocates monotonically increasing checkpoint IDs for one pipeline. The counter stores the next
 * ID to issue. When restoring checkpoint 41, for example, the coordinator calls {@code
 * setCount(42)} before triggering another checkpoint.
 */
public interface CheckpointIDCounter {

    long INITIAL_CHECKPOINT_ID = 1;

    /** Initializes the counter before the first allocation, preserving any recovered value. */
    void start() throws Exception;

    /**
     * Stops allocation for this coordinator. A shared counter survives nonterminal pipeline
     * shutdown so that a successor can continue the sequence.
     *
     * @param pipelineStatus the pipeline state at shutdown
     * @return a future that completes when any required cleanup has finished
     */
    CompletableFuture<Void> shutdown(PipelineStatus pipelineStatus);

    /** Returns the next ID and atomically advances the counter by one. */
    long getAndIncrement() throws Exception;

    /** Returns the next ID without allocating it. */
    long get();

    /** Sets the next ID to allocate when resuming a pipeline from a checkpoint or savepoint. */
    void setCount(long newId) throws Exception;
}
