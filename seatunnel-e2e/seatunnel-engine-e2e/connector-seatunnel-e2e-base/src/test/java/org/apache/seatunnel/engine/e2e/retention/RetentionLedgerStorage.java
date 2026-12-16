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

import java.io.File;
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
 * <p>The ledger answers the only question the retention contract cares about: was the storage name
 * that the coordinator asks storage to delete ever durably written? The engine records the storage
 * names {@code storeCheckPoint} returned in the coordinator's retention queue; if a name is
 * recorded before -- or instead of -- a successful {@link #storeCheckPoint(PipelineState)}, a later
 * retention block will ask storage to delete a file that never existed. The name-based delete
 * tolerates that silently ({@code Files.deleteIfExists} reports success for a missing file), so
 * nothing but a storage-level ledger can observe the drift.
 *
 * <p>This fixture is kept separate from {@code storagefail.FailingCheckpointStorage}, which shares
 * the reject-N-writes budget and the attempt/rejected/stored ledgers but is used by {@code
 * CheckpointStorageWriteFailureIT} to follow the pipeline restore: the delete-request ledger below
 * is specific to the retention contract, and adding it to the shared fixture would couple the two
 * tests' reset and assertion surface.
 */
public class RetentionLedgerStorage extends LocalFileStorage {

    /**
     * Writes still to reject. Owned by {@link #reset(int)}: written only there, read and
     * decremented only from {@link #storeCheckPoint(PipelineState)} so sibling pipelines see one
     * shared budget.
     */
    private static final AtomicInteger REMAINING_FAILURES = new AtomicInteger();

    /**
     * Every store attempt, including rejected ones. Cumulative for one test run; reset only by
     * {@link #reset(int)} before the engine starts.
     */
    private static final AtomicInteger STORE_ATTEMPTS = new AtomicInteger();

    /**
     * Checkpoint ids whose bytes the delegate actually wrote. Appended only after the delegate
     * returns, so this list never contains a rejected id.
     */
    private static final List<Long> STORED_CHECKPOINT_IDS = new CopyOnWriteArrayList<>();

    /**
     * Storage names the delegate actually wrote, in completion order. Appended only after the
     * delegate returns, so this list never contains a name of a rejected write. The retention
     * ledger under test is name-indexed, so the phantom-name invariant compares delete requests
     * against this list.
     */
    private static final List<String> STORED_STORAGE_NAMES = new CopyOnWriteArrayList<>();

    /** Checkpoint ids rejected before the delegate was called. Diagnostic only. */
    private static final List<Long> REJECTED_CHECKPOINT_IDS = new CopyOnWriteArrayList<>();

    /**
     * Retention blocks handed to {@link #deleteCheckpointByStorageNames(String, String, List)}, in
     * request order. A block is recorded before the delegate deletes, so an entry states intent,
     * not completion.
     */
    private static final List<DeleteRequest> DELETE_REQUESTS = new CopyOnWriteArrayList<>();

    public RetentionLedgerStorage(Map<String, String> configuration) {
        super(configuration);
    }

    /**
     * Resets the static injection state before a test starts.
     *
     * <p>Ownership boundary: the test thread calls this once, before the engine is started, and the
     * engine writes afterwards. The lists below are cumulative for the whole run, so they must not
     * be cleared while a member is still writing, and every read below is a snapshot rather than a
     * synchronization point with the coordinator.
     *
     * @param failuresToInject number of {@link #storeCheckPoint(PipelineState)} calls to reject
     */
    public static void reset(int failuresToInject) {
        REMAINING_FAILURES.set(failuresToInject);
        STORE_ATTEMPTS.set(0);
        STORED_CHECKPOINT_IDS.clear();
        STORED_STORAGE_NAMES.clear();
        REJECTED_CHECKPOINT_IDS.clear();
        DELETE_REQUESTS.clear();
    }

    public static int storeAttempts() {
        return STORE_ATTEMPTS.get();
    }

    public static List<Long> storedCheckpointIds() {
        return Collections.unmodifiableList(STORED_CHECKPOINT_IDS);
    }

    public static List<String> storedStorageNames() {
        return Collections.unmodifiableList(STORED_STORAGE_NAMES);
    }

    public static List<Long> rejectedCheckpointIds() {
        return Collections.unmodifiableList(REJECTED_CHECKPOINT_IDS);
    }

    public static List<DeleteRequest> deleteRequests() {
        return Collections.unmodifiableList(DELETE_REQUESTS);
    }

    /**
     * Records one store attempt, rejects it while the injected budget lasts, and otherwise
     * delegates the real write.
     *
     * <p>Contract: a rejection is decided and recorded <em>before</em> the delegate is touched, and
     * {@link #storedCheckpointIds()} is appended only <em>after</em> the delegate returns. A caller
     * may therefore treat an id in that list as durably written, and the absence of a rejected id
     * there as proof that no file was published for it.
     */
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
        STORED_STORAGE_NAMES.add(location);
        return location;
    }

    /**
     * Records the retention block and then delegates the deletion.
     *
     * <p>Contract: the request is appended <em>before</em> the delegate runs, so {@link
     * #deleteRequests()} means "the coordinator asked for this deletion", not "storage deleted
     * these files". Deletion failures still propagate from the delegate; the recorded request is
     * deliberately not rolled back so a failed delete stays observable.
     */
    @Override
    public void deleteCheckpointByStorageNames(
            String jobId, String pipelineId, List<String> storageNames)
            throws CheckpointStorageException {
        // The checkpoint ids are derived with the same file-name parsing the id-based storage
        // API relies on, so id-ordered assertions keep their meaning on the name-based path.
        List<Long> checkpointIds = new ArrayList<>(storageNames.size());
        for (String storageName : storageNames) {
            checkpointIds.add(
                    Long.parseLong(getCheckpointIdByFileName(new File(storageName).getName())));
        }
        DELETE_REQUESTS.add(new DeleteRequest(pipelineId, storageNames, checkpointIds));
        super.deleteCheckpointByStorageNames(jobId, pipelineId, storageNames);
    }

    /**
     * One retention block handed to {@link #deleteCheckpointByStorageNames(String, String, List)}.
     */
    public static final class DeleteRequest {

        private final String pipelineId;

        private final List<String> storageNames;

        /** The checkpoint ids derived from the recorded names when the block was intercepted. */
        private final List<Long> checkpointIds;

        public DeleteRequest(
                String pipelineId, List<String> storageNames, List<Long> checkpointIds) {
            this.pipelineId = pipelineId;
            this.storageNames = Collections.unmodifiableList(new ArrayList<>(storageNames));
            this.checkpointIds = Collections.unmodifiableList(new ArrayList<>(checkpointIds));
        }

        public String getPipelineId() {
            return pipelineId;
        }

        public List<String> getStorageNames() {
            return storageNames;
        }

        /**
         * The checkpoint ids of the recorded names, derived with the storage's own file-name
         * parsing, so id-ordered assertions keep their meaning on the name-based path.
         */
        public List<Long> getCheckpointIds() {
            return checkpointIds;
        }

        @Override
        public String toString() {
            return "DeleteRequest{pipelineId="
                    + pipelineId
                    + ", storageNames="
                    + storageNames
                    + ", checkpointIds="
                    + checkpointIds
                    + '}';
        }
    }
}
