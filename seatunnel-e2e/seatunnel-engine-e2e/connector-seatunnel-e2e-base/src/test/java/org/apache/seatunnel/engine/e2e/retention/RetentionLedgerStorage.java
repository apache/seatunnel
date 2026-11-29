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

package org.apache.seatunnel.engine.e2e.retention;

import org.apache.seatunnel.engine.checkpoint.storage.PipelineState;
import org.apache.seatunnel.engine.checkpoint.storage.exception.CheckpointStorageException;
import org.apache.seatunnel.engine.checkpoint.storage.localfile.LocalFileStorage;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Local-file checkpoint storage that records every successful write and every retention delete, and
 * can reject a configurable number of writes.
 *
 * <p>The ledger answers the only question the retention contract cares about: was the checkpoint id
 * that the coordinator asks storage to delete ever durably written? The engine records completed
 * checkpoint ids in the coordinator's retention queue; if an id is recorded before -- or instead of
 * -- a successful {@link #storeCheckPoint(PipelineState)}, a later retention block will ask storage
 * to delete a checkpoint that never existed. LocalFileStorage tolerates that silently (it logs and
 * returns), so nothing but a storage-level ledger can observe the drift.
 */
public class RetentionLedgerStorage extends LocalFileStorage {

    private static final AtomicInteger REMAINING_FAILURES = new AtomicInteger();

    private static final AtomicInteger STORE_ATTEMPTS = new AtomicInteger();

    private static final List<Long> STORED_CHECKPOINT_IDS = new CopyOnWriteArrayList<>();

    private static final List<Long> REJECTED_CHECKPOINT_IDS = new CopyOnWriteArrayList<>();

    private static final List<DeleteRequest> DELETE_REQUESTS = new CopyOnWriteArrayList<>();

    public RetentionLedgerStorage(Map<String, String> configuration) {
        super(configuration);
    }

    /** Resets the static injection state before a test starts. */
    public static void reset(int failuresToInject) {
        REMAINING_FAILURES.set(failuresToInject);
        STORE_ATTEMPTS.set(0);
        STORED_CHECKPOINT_IDS.clear();
        REJECTED_CHECKPOINT_IDS.clear();
        DELETE_REQUESTS.clear();
    }

    public static int storeAttempts() {
        return STORE_ATTEMPTS.get();
    }

    public static List<Long> storedCheckpointIds() {
        return Collections.unmodifiableList(STORED_CHECKPOINT_IDS);
    }

    public static List<Long> rejectedCheckpointIds() {
        return Collections.unmodifiableList(REJECTED_CHECKPOINT_IDS);
    }

    public static List<DeleteRequest> deleteRequests() {
        return Collections.unmodifiableList(DELETE_REQUESTS);
    }

    @Override
    public String storeCheckPoint(PipelineState state) throws CheckpointStorageException {
        STORE_ATTEMPTS.incrementAndGet();
        int failuresLeft = REMAINING_FAILURES.getAndUpdate(value -> Math.max(0, value - 1));
        if (failuresLeft > 0) {
            REJECTED_CHECKPOINT_IDS.add(state.getCheckpointId());
            throw new CheckpointStorageException(
                    "Injected checkpoint storage write failure for job "
                            + state.getJobId()
                            + ", pipeline "
                            + state.getPipelineId()
                            + ", checkpoint "
                            + state.getCheckpointId());
        }
        String location = super.storeCheckPoint(state);
        STORED_CHECKPOINT_IDS.add(state.getCheckpointId());
        return location;
    }

    @Override
    public void deleteCheckpoint(String jobId, String pipelineId, List<String> checkpointIdList)
            throws CheckpointStorageException {
        List<Long> ids = new ArrayList<>(checkpointIdList.size());
        for (String checkpointId : checkpointIdList) {
            ids.add(Long.parseLong(checkpointId));
        }
        DELETE_REQUESTS.add(new DeleteRequest(pipelineId, ids));
        super.deleteCheckpoint(jobId, pipelineId, checkpointIdList);
    }

    /** One retention block handed to {@link #deleteCheckpoint(String, String, List)}. */
    public static final class DeleteRequest {

        private final String pipelineId;

        private final List<Long> checkpointIds;

        public DeleteRequest(String pipelineId, List<Long> checkpointIds) {
            this.pipelineId = pipelineId;
            this.checkpointIds = Collections.unmodifiableList(new ArrayList<>(checkpointIds));
        }

        public String getPipelineId() {
            return pipelineId;
        }

        public List<Long> getCheckpointIds() {
            return checkpointIds;
        }

        @Override
        public String toString() {
            return "DeleteRequest{pipelineId="
                    + pipelineId
                    + ", checkpointIds="
                    + checkpointIds
                    + '}';
        }
    }
}
