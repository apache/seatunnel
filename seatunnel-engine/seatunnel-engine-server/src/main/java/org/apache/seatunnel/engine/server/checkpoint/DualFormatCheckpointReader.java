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

import org.apache.seatunnel.engine.checkpoint.storage.PipelineState;
import org.apache.seatunnel.engine.checkpoint.storage.api.CheckpointStorage;
import org.apache.seatunnel.engine.checkpoint.storage.api.ChunkSupportStorage;
import org.apache.seatunnel.engine.checkpoint.storage.exception.CheckpointStorageException;
import org.apache.seatunnel.engine.checkpoint.storage.exception.CorruptCheckpointException;
import org.apache.seatunnel.engine.checkpoint.storage.state.MetadataEnvelope;
import org.apache.seatunnel.engine.checkpoint.storage.state.V1CheckpointFile;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.serializer.protobuf.ProtoStuffSerializer;
import org.apache.seatunnel.engine.server.utils.CheckpointRestoreUtils;

import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

/**
 * Reads restorable checkpoints in both on-storage formats (STIP-45):
 *
 * <ul>
 *   <li>v1: one ProtoStuff blob per pipeline checkpoint ({@code <jobId>/*.ser});
 *   <li>v2: {@code chk-<id>/_metadata} files of a {@link ChunkSupportStorage}, whose payload is the
 *       same serialized {@link CompletedCheckpoint} that v1 keeps in {@link
 *       PipelineState#getStates()}.
 * </ul>
 *
 * <p>Both are returned as {@link PipelineState}, so the restore path downstream is identical.
 *
 * <p><b>Failure contract</b>, for storages implementing {@link ChunkSupportStorage} (other storages
 * keep their v1-only behavior unchanged). Candidates are enumerated from file names first and then
 * read strictly, so an unreadable checkpoint is never mistaken for a missing one:
 *
 * <ul>
 *   <li>A candidate whose content is invalid ({@link CorruptCheckpointException}: it fails framing
 *       or CRC validation, cannot be deserialized, or does not belong to the job, pipeline and
 *       checkpoint it is stored as) is never restored.
 *   <li>Restore never falls back past a corrupt candidate to an older one. v1 keeps the files of
 *       every run of a job in the same directory, a run restored from an older checkpoint reuses
 *       the ids of the run it supersedes, and checkpoint ids can skip when a checkpoint aborts, so
 *       nothing stored proves that an older candidate belongs to the run being recovered. If the
 *       newest candidate is corrupt, or a typed restore finds a corrupt candidate newer than the
 *       one it would select, a {@link CheckpointStorageException} is thrown.
 *   <li>A candidate that cannot be read at all (any other {@link CheckpointStorageException}, e.g.
 *       a transient I/O error or missing permissions) fails the restore: the checkpoint itself may
 *       be intact, and restoring an older one would replay data.
 *   <li>If completed checkpoints exist but every one of them is corrupt, a {@link
 *       CheckpointStorageException} is thrown instead of restarting the job from scratch.
 *   <li>Listing every checkpoint ({@link #getCheckpoints}) skips corrupt candidates with a warning.
 * </ul>
 *
 * <p>Only the metadata of a candidate is validated here. The state chunks a v2 checkpoint
 * references are read and checked on the worker that restores the task; a missing or corrupt chunk
 * fails that task's restore, and the job fails over instead of selecting another checkpoint.
 */
@Slf4j
final class DualFormatCheckpointReader {

    private DualFormatCheckpointReader() {}

    /**
     * Returns the newest checkpoint across both formats, or {@code null} if the pipeline has no
     * completed checkpoint at all.
     *
     * <p>The newest v1 candidate is the one with the newest write timestamp, as {@link
     * CheckpointStorage#getLatestCheckpointByJobIdAndPipelineId} selects it; the newest v2
     * candidate is the one with the highest checkpoint id; between the two, the higher checkpoint
     * id wins, v2 on a tie.
     *
     * @throws CheckpointStorageException if the newest candidate cannot be read or is corrupt; an
     *     older candidate is not restored instead, as it may belong to a superseded run
     */
    static PipelineState getLatestCheckpoint(
            CheckpointStorage storage, String jobId, String pipelineId)
            throws CheckpointStorageException {
        if (!(storage instanceof ChunkSupportStorage)) {
            return storage.getLatestCheckpointByJobIdAndPipelineId(jobId, pipelineId);
        }
        ChunkSupportStorage chunkStorage = (ChunkSupportStorage) storage;
        List<V1CheckpointFile> v1 = chunkStorage.listV1Checkpoints(jobId, pipelineId);
        List<Long> v2 = chunkStorage.listCompletedCheckpointIds(jobId, pipelineId);
        if (v1.isEmpty() && v2.isEmpty()) {
            return null;
        }
        boolean takeV2 =
                !v2.isEmpty()
                        && (v1.isEmpty() || v2.get(v2.size() - 1) >= v1.get(0).getCheckpointId());
        Candidates candidates = new Candidates();
        PipelineState state =
                takeV2
                        ? readV2(chunkStorage, jobId, pipelineId, v2.get(v2.size() - 1), candidates)
                        : readV1(chunkStorage, v1.get(0), candidates);
        if (state == null) {
            // An older candidate may have been written by a superseded run of this job (v1 keeps
            // every attempt in the same directory and reuses its ids), and no stored information
            // proves which run it belongs to. Restoring it could resume from the wrong execution.
            throw new CheckpointStorageException(
                    String.format(
                            "Job %s, pipeline %s: the newest checkpoint is corrupt, refusing to "
                                    + "fall back to an older one that may belong to a superseded "
                                    + "run: %s",
                            jobId, pipelineId, candidates.failures));
        }
        return state;
    }

    /**
     * Returns every valid checkpoint of the pipeline in both formats, in no fixed order; corrupt
     * candidates are skipped.
     *
     * @throws CheckpointStorageException if a candidate cannot be read, or completed checkpoints
     *     exist but all of them are corrupt
     */
    static List<PipelineState> getCheckpoints(
            CheckpointStorage storage, String jobId, String pipelineId)
            throws CheckpointStorageException {
        Candidates candidates = readAll(storage, jobId, pipelineId);
        if (candidates.states.isEmpty()) {
            candidates.failIfNothingValid(jobId, pipelineId);
        }
        return candidates.states;
    }

    /**
     * Returns the newest valid checkpoint whose type matches the restore mode (see {@link
     * CheckpointRestoreUtils#matchesRestoreCheckpointType}), or {@code null} if the pipeline has
     * none and no candidate was skipped.
     *
     * <p>The type of a corrupt candidate is unknown, so it may have been the requested checkpoint.
     * Therefore this fails when nothing matches but a candidate was corrupt, and also when a
     * corrupt candidate is newer than the matching checkpoint: the requested checkpoint is never
     * silently replaced by an older one, which may also belong to a superseded run.
     *
     * @throws CheckpointStorageException in the cases above, or if a candidate cannot be read
     */
    static PipelineState getLatestCheckpointOfType(
            CheckpointStorage storage, String jobId, String pipelineId, RestoreMode restoreMode)
            throws CheckpointStorageException {
        Candidates candidates = readAll(storage, jobId, pipelineId);
        ProtoStuffSerializer serializer = new ProtoStuffSerializer();
        PipelineState matched = null;
        for (PipelineState state : candidates.states) {
            CompletedCheckpoint checkpoint;
            try {
                checkpoint = serializer.deserialize(state.getStates(), CompletedCheckpoint.class);
            } catch (Exception e) {
                throw new CheckpointStorageException(
                        String.format(
                                "Failed to deserialize checkpoint %d of job %s, pipeline %s",
                                state.getCheckpointId(), jobId, pipelineId),
                        e);
            }
            if (CheckpointRestoreUtils.matchesRestoreCheckpointType(
                            checkpoint.getCheckpointType(), restoreMode)
                    && (matched == null || state.getCheckpointId() > matched.getCheckpointId())) {
                matched = state;
            }
        }
        if (candidates.failures.isEmpty()) {
            return matched;
        }
        if (matched == null) {
            throw new CheckpointStorageException(
                    String.format(
                            "Job %s, pipeline %s has no valid checkpoint for restore mode %s, but "
                                    + "%d checkpoint(s) are corrupt and may include the requested "
                                    + "one, refusing to restore from scratch: %s",
                            jobId,
                            pipelineId,
                            restoreMode,
                            candidates.failures.size(),
                            candidates.failures));
        }
        if (candidates.highestCorruptCheckpointId > matched.getCheckpointId()) {
            throw new CheckpointStorageException(
                    String.format(
                            "Job %s, pipeline %s: checkpoint %d is corrupt and newer than "
                                    + "%s %d, it may be the requested one, refusing to restore an "
                                    + "older one: %s",
                            jobId,
                            pipelineId,
                            candidates.highestCorruptCheckpointId,
                            restoreMode == RestoreMode.SAVEPOINT ? "savepoint" : "checkpoint",
                            matched.getCheckpointId(),
                            candidates.failures));
        }
        return matched;
    }

    /**
     * Returns the highest committed v2 checkpoint id of the pipeline, whether or not that
     * checkpoint is readable, or {@code -1} if there is none or the storage does not implement
     * {@link ChunkSupportStorage}. A v2 checkpoint id is committed once its {@code _metadata}
     * exists and can never be written again, so new checkpoints must start above it, also when that
     * checkpoint is corrupt or the restored checkpoint has a lower id (e.g. a savepoint of another
     * job).
     *
     * <p>v1 ids are deliberately not counted. A v1 file name carries its write time and a random
     * part, so reusing a v1 checkpoint id never overwrites a file, and the v1 restore contract is
     * that numbering continues after the restored checkpoint: restoring the same savepoint again
     * reuses the ids of a superseded attempt, whose files the newest-write order then ranks older.
     */
    static long highestCommittedCheckpointId(
            CheckpointStorage storage, String jobId, String pipelineId)
            throws CheckpointStorageException {
        if (!(storage instanceof ChunkSupportStorage)) {
            return -1;
        }
        ChunkSupportStorage chunkStorage = (ChunkSupportStorage) storage;
        long highest = -1;
        for (long checkpointId : chunkStorage.listCompletedCheckpointIds(jobId, pipelineId)) {
            highest = Math.max(highest, checkpointId);
        }
        return highest;
    }

    private static Candidates readAll(CheckpointStorage storage, String jobId, String pipelineId)
            throws CheckpointStorageException {
        Candidates candidates = new Candidates();
        if (!(storage instanceof ChunkSupportStorage)) {
            candidates.states.addAll(storage.getCheckpointsByJobIdAndPipelineId(jobId, pipelineId));
            return candidates;
        }
        ChunkSupportStorage chunkStorage = (ChunkSupportStorage) storage;
        for (V1CheckpointFile file : chunkStorage.listV1Checkpoints(jobId, pipelineId)) {
            PipelineState v1 = readV1(chunkStorage, file, candidates);
            if (v1 != null) {
                candidates.states.add(v1);
            }
        }
        for (long checkpointId : chunkStorage.listCompletedCheckpointIds(jobId, pipelineId)) {
            PipelineState v2 = readV2(chunkStorage, jobId, pipelineId, checkpointId, candidates);
            if (v2 != null) {
                candidates.states.add(v2);
            }
        }
        candidates.states.sort(Comparator.comparingLong(PipelineState::getCheckpointId));
        return candidates;
    }

    /**
     * Reads a v1 candidate and checks that the {@link CompletedCheckpoint} it holds is the
     * checkpoint of the job, pipeline and checkpoint id the file is stored as; returns {@code null}
     * if it is corrupt, throws if it is unreadable.
     *
     * <p>The storage validates only the outer {@link PipelineState}. Its payload is what {@link
     * CheckpointCoordinator} deserializes on restore, so a truncated or foreign payload must be
     * classified here, while older candidates can still be used.
     */
    private static PipelineState readV1(
            ChunkSupportStorage storage, V1CheckpointFile file, Candidates candidates)
            throws CheckpointStorageException {
        try {
            PipelineState state = storage.readV1Checkpoint(file);
            checkIdentity(
                    state.getStates(),
                    file.getJobId(),
                    file.getPipelineId(),
                    file.getCheckpointId(),
                    "v1 checkpoint " + file.getLocation());
            return state;
        } catch (CorruptCheckpointException e) {
            candidates.corrupt(file.getCheckpointId(), "v1", e);
            log.warn(
                    "Corrupt v1 checkpoint {} of job {}, pipeline {}, it is not restored",
                    file.getLocation(),
                    file.getJobId(),
                    file.getPipelineId(),
                    e);
            return null;
        }
    }

    /**
     * Reads a v2 candidate and checks that its payload is the checkpoint of this job, pipeline and
     * {@code chk-<id>} directory; returns {@code null} if it is corrupt, throws if it is
     * unreadable.
     */
    private static PipelineState readV2(
            ChunkSupportStorage storage,
            String jobId,
            String pipelineId,
            long checkpointId,
            Candidates candidates)
            throws CheckpointStorageException {
        try {
            MetadataEnvelope envelope = storage.readMetadata(jobId, pipelineId, checkpointId);
            checkIdentity(
                    envelope.getPayload(),
                    jobId,
                    pipelineId,
                    checkpointId,
                    String.format(
                            "Checkpoint metadata of job %s, pipeline %s, checkpoint %d",
                            jobId, pipelineId, checkpointId));
            return PipelineState.builder()
                    .jobId(jobId)
                    .pipelineId(Integer.parseInt(pipelineId))
                    .checkpointId(checkpointId)
                    .states(envelope.getPayload())
                    .build();
        } catch (CorruptCheckpointException e) {
            candidates.corrupt(checkpointId, "v2", e);
            log.warn(
                    "Corrupt checkpoint metadata of job {}, pipeline {}, checkpoint {}, it is "
                            + "not restored",
                    jobId,
                    pipelineId,
                    checkpointId,
                    e);
            return null;
        }
    }

    /**
     * Checks that a payload is a serialized {@link CompletedCheckpoint} of the given job, pipeline
     * and checkpoint id, as both formats store it.
     *
     * @param source the candidate, for the exception message
     * @throws CorruptCheckpointException if the payload cannot be deserialized or holds another
     *     checkpoint
     */
    private static void checkIdentity(
            byte[] payload, String jobId, String pipelineId, long checkpointId, String source)
            throws CorruptCheckpointException {
        CompletedCheckpoint checkpoint;
        try {
            checkpoint = new ProtoStuffSerializer().deserialize(payload, CompletedCheckpoint.class);
        } catch (Exception e) {
            throw new CorruptCheckpointException(
                    String.format(
                            "%s (job %s, pipeline %s, checkpoint %d) cannot be deserialized",
                            source, jobId, pipelineId, checkpointId),
                    e);
        }
        if (checkpoint == null
                || checkpoint.getCheckpointId() != checkpointId
                || !String.valueOf(checkpoint.getPipelineId()).equals(pipelineId)
                || !String.valueOf(checkpoint.getJobId()).equals(jobId)) {
            throw new CorruptCheckpointException(
                    String.format(
                            "%s, stored as job %s, pipeline %s, checkpoint %d, holds checkpoint %s",
                            source,
                            jobId,
                            pipelineId,
                            checkpointId,
                            checkpoint == null
                                    ? "null"
                                    : String.format(
                                            "%d of job %d, pipeline %d",
                                            checkpoint.getCheckpointId(),
                                            checkpoint.getJobId(),
                                            checkpoint.getPipelineId())));
        }
    }

    /** The valid and corrupt candidates of one read. */
    private static final class Candidates {

        private final List<PipelineState> states = new ArrayList<>();

        private final List<String> failures = new ArrayList<>();

        private long highestCorruptCheckpointId = -1;

        private void corrupt(long checkpointId, String format, CorruptCheckpointException e) {
            failures.add(format + " checkpoint " + checkpointId + ": " + e.getMessage());
            highestCorruptCheckpointId = Math.max(highestCorruptCheckpointId, checkpointId);
        }

        private void failIfNothingValid(String jobId, String pipelineId)
                throws CheckpointStorageException {
            if (!failures.isEmpty()) {
                throw new CheckpointStorageException(
                        String.format(
                                "Job %s, pipeline %s has %d completed checkpoint(s) but all are "
                                        + "corrupt, refusing to restore from scratch: %s",
                                jobId, pipelineId, failures.size(), failures));
            }
        }
    }
}
