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
import java.util.Arrays;

/**
 * The checkpoints of one pipeline that a job run started with {@code -r} completed itself.
 *
 * <p>A restorable sink committer stores its commit information in the checkpoint, and an automatic
 * recovery commits it again. For a job the user restored from checkpoint K, that must not happen
 * for K: K was chosen by the user and its transactions may have expired long ago. A master that
 * takes over cannot tell from the restored checkpoint alone whether it is K or a checkpoint of this
 * run, so the coordinator records the checkpoints of the run in the job state IMap: the record is
 * written before the job is deployed, and every completed checkpoint is added before it is stored.
 * Commit information is replayed only for a checkpoint listed here.
 *
 * <p>Instances are immutable.
 */
public final class RestoreRunRecord implements Serializable {

    private static final long serialVersionUID = 1L;

    /** Baseline of a run that restored no checkpoint. */
    public static final long NO_BASELINE = -1L;

    /** The checkpoint the user restored the job from, or {@link #NO_BASELINE}. */
    private final long baselineCheckpointId;

    /** Ids of the checkpoints this run completed and may still restore from, ascending. */
    private final long[] runCheckpointIds;

    private RestoreRunRecord(long baselineCheckpointId, long[] runCheckpointIds) {
        this.baselineCheckpointId = baselineCheckpointId;
        this.runCheckpointIds = runCheckpointIds;
    }

    /** The record of a run that has not completed a checkpoint yet. */
    public static RestoreRunRecord start(long baselineCheckpointId) {
        return new RestoreRunRecord(baselineCheckpointId, new long[0]);
    }

    public long getBaselineCheckpointId() {
        return baselineCheckpointId;
    }

    /** Whether this run completed the checkpoint, so its commit information may be replayed. */
    public boolean isCompletedByRun(long checkpointId) {
        return Arrays.binarySearch(runCheckpointIds, checkpointId) >= 0;
    }

    /** A copy that also lists the checkpoint. */
    public RestoreRunRecord withCompleted(long checkpointId) {
        if (isCompletedByRun(checkpointId)) {
            return this;
        }
        long[] ids = Arrays.copyOf(runCheckpointIds, runCheckpointIds.length + 1);
        ids[ids.length - 1] = checkpointId;
        Arrays.sort(ids);
        return new RestoreRunRecord(baselineCheckpointId, ids);
    }

    /**
     * A copy without the checkpoints older than the given stored one: once a checkpoint is stored,
     * a restore picks it or a newer one, so the older ids can no longer be needed.
     */
    public RestoreRunRecord retainFrom(long storedCheckpointId) {
        long[] ids =
                Arrays.stream(runCheckpointIds).filter(id -> id >= storedCheckpointId).toArray();
        return new RestoreRunRecord(baselineCheckpointId, ids);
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
        return baselineCheckpointId == that.baselineCheckpointId
                && Arrays.equals(runCheckpointIds, that.runCheckpointIds);
    }

    @Override
    public int hashCode() {
        return 31 * Long.hashCode(baselineCheckpointId) + Arrays.hashCode(runCheckpointIds);
    }

    @Override
    public String toString() {
        return "RestoreRunRecord{baseline="
                + baselineCheckpointId
                + ", runCheckpoints="
                + Arrays.toString(runCheckpointIds)
                + '}';
    }
}
