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

package org.apache.seatunnel.engine.server.checkpoint.handover;

/** Durable state of a pipeline's final checkpoint. */
public enum FinalCheckpointStatus {
    /** Waiting for all executions to start or for all sources to finish. */
    OPEN,
    /** Tasks can prepare the recorded barrier. No commit notification has been sent. */
    WAITING_ACK,
    /** At least one sink may have received the commit notification. */
    NOTIFYING,
    /** All tasks confirmed the notification. */
    CONFIRMED,
    /** A commit may have completed but its outcome is unknown. */
    UNCERTAIN,
    /** The attempt stopped before any commit notification. */
    INVALID;

    /** A replacement attempt must never repeat an external commit. */
    boolean preventsRetry() {
        return this == NOTIFYING || this == CONFIRMED || this == UNCERTAIN;
    }

    /** Once notification starts, an interruption cannot safely return to a retryable state. */
    FinalCheckpointStatus interrupted() {
        switch (this) {
            case OPEN:
            case WAITING_ACK:
                return INVALID;
            case NOTIFYING:
                return UNCERTAIN;
            default:
                return this;
        }
    }
}
