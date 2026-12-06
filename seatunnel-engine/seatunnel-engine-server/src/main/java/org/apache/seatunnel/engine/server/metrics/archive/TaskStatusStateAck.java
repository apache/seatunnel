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

package org.apache.seatunnel.engine.server.metrics.archive;

/** Coordinator acknowledgement for the task execution state channel of a terminal notification. */
public enum TaskStatusStateAck {

    /** Terminal state was applied to the active execution on the current JobMaster. */
    APPLIED,

    /** Terminal state for the same execution was already recorded previously. */
    ALREADY_APPLIED,

    /**
     * The reporting execution is no longer authorized to mutate current task state or release
     * slots.
     */
    STALE_EXECUTION,

    /** The owning job run has already terminated past its retention or notification lifecycle. */
    JOB_EXPIRED,

    /** Coordinator or JobMaster is currently unavailable or failing over; worker must retry. */
    RETRY_LATER;

    /**
     * Returns whether the worker can stop retrying the state channel for this acknowledgement.
     *
     * @return {@code true} if no further state retries are required
     */
    public boolean isTerminal() {
        return this != RETRY_LATER;
    }
}
