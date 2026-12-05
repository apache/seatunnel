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

import java.io.Serializable;
import java.util.Objects;

/**
 * The identity of one pipeline's run that the user started with {@code -r}.
 *
 * <p>A restorable sink committer stores its commit information in the checkpoint, and an automatic
 * recovery commits it again. For a job the user restored from checkpoint K, that must not happen
 * for K, nor for any checkpoint an earlier run left behind: K was chosen by the user, and a
 * checkpoint id can be reused by a later run started from the same savepoint. So every run started
 * with {@code -r} gets a random token, kept in the job state IMap before the job is deployed, and
 * each checkpoint the run stores carries that token (see {@link
 * CompletedCheckpoint#getRestoreRunToken()}). A master that takes over reads the token back from
 * the IMap, and commit information is replayed only from a stored checkpoint with the same token.
 *
 * <p>Instances are immutable.
 */
public final class RestoreRunRecord implements Serializable {

    private static final long serialVersionUID = 1L;

    /** Baseline of a run that restored no checkpoint. */
    public static final long NO_BASELINE = -1L;

    /** The checkpoint the user restored the job from, or {@link #NO_BASELINE}. */
    private final long baselineCheckpointId;

    /** The token of this run, stamped on every checkpoint it stores. */
    private final String runToken;

    private RestoreRunRecord(long baselineCheckpointId, String runToken) {
        this.baselineCheckpointId = baselineCheckpointId;
        this.runToken = Objects.requireNonNull(runToken, "runToken");
    }

    /** The record of a run that restored the given checkpoint and has the given token. */
    public static RestoreRunRecord of(long baselineCheckpointId, String runToken) {
        return new RestoreRunRecord(baselineCheckpointId, runToken);
    }

    public long getBaselineCheckpointId() {
        return baselineCheckpointId;
    }

    public String getRunToken() {
        return runToken;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof RestoreRunRecord)) {
            return false;
        }
        RestoreRunRecord that = (RestoreRunRecord) o;
        return baselineCheckpointId == that.baselineCheckpointId && runToken.equals(that.runToken);
    }

    @Override
    public int hashCode() {
        return 31 * Long.hashCode(baselineCheckpointId) + runToken.hashCode();
    }

    @Override
    public String toString() {
        return "RestoreRunRecord{baseline=" + baselineCheckpointId + ", runToken=" + runToken + '}';
    }
}
