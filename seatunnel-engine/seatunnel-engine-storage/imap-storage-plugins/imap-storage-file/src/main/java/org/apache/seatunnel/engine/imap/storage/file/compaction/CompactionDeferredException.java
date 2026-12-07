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

package org.apache.seatunnel.engine.imap.storage.file.compaction;

import java.io.IOException;

/** A safe compaction deferral that leaves every input authoritative and readable. */
public final class CompactionDeferredException extends IOException {
    // True when a key, memory or record-size limit stopped the read. The record that reached the
    // limit stays in an immutable input, so a later plan that keeps that input stops there again.
    private final boolean capacityExceeded;

    /** A deferral that a later input can still resolve, such as an ambiguous expiration time. */
    public CompactionDeferredException(String message) {
        this(message, false);
    }

    public CompactionDeferredException(String message, boolean capacityExceeded) {
        super(message);
        this.capacityExceeded = capacityExceeded;
    }

    /** Adds context to a deferral and keeps whether a capacity limit caused it. */
    public CompactionDeferredException(String message, CompactionDeferredException cause) {
        super(message, cause);
        this.capacityExceeded = cause.capacityExceeded;
    }

    public boolean isCapacityExceeded() {
        return capacityExceeded;
    }
}
