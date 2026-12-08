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

package org.apache.seatunnel.engine.server.execution;

/** Result of a single engine task execution step. */
public enum ProgressState {
    /** The step remains runnable and made no progress. */
    NO_PROGRESS(false, false),
    /** The step advanced the task and more work remains. */
    MADE_PROGRESS(true, false),
    /** The step advanced the task to completion. */
    DONE(true, true),
    /** The task was already complete when the step ran. */
    WAS_ALREADY_DONE(false, true);

    private final boolean madeProgress;
    private final boolean isDone;

    ProgressState(boolean madeProgress, boolean isDone) {
        this.madeProgress = madeProgress;
        this.isDone = isDone;
    }

    /** @return true if this step advanced the task */
    public boolean isMadeProgress() {
        return madeProgress;
    }

    /** @return true if the task needs no further execution */
    public boolean isDone() {
        return isDone;
    }

    /**
     * @param isMadeProgress whether this invocation advanced the task
     * @param isDone whether additional execution is unnecessary
     * @return the result for the two independent observations
     */
    public static ProgressState valueOf(boolean isMadeProgress, boolean isDone) {
        return isDone
                ? isMadeProgress ? ProgressState.DONE : ProgressState.WAS_ALREADY_DONE
                : isMadeProgress ? ProgressState.MADE_PROGRESS : ProgressState.NO_PROGRESS;
    }
}
