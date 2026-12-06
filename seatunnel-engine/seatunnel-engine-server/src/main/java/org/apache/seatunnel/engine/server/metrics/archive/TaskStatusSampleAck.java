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

/**
 * Coordinator acknowledgement for the terminal metrics sample channel of a terminal notification.
 */
public enum TaskStatusSampleAck {

    /** Sample was durably stored in the execution receipt within configured backup guarantees. */
    ACCEPTED,

    /**
     * Identical sample content for the same sampleId was already stored in the execution receipt.
     */
    ALREADY_RECORDED,

    /** Execution was excluded from the archive manifest or the receipt was already sealed. */
    STALE_EXECUTION,

    /** Authoritative run expiration proves this sample can no longer enter archived history. */
    JOB_EXPIRED,

    /** Receipt partition or authority is temporarily unavailable; worker must retry. */
    RETRY_LATER,

    /**
     * Conflicting content fingerprint for the same sampleId or mismatched executionId for the same
     * attemptSeq; original receipt data is preserved and retries must not overwrite it.
     */
    CONFLICT;

    /**
     * Returns whether the worker can stop retrying the sample channel for this acknowledgement.
     *
     * @return {@code true} if no further sample retries are required
     */
    public boolean isTerminal() {
        return this != RETRY_LATER;
    }
}
