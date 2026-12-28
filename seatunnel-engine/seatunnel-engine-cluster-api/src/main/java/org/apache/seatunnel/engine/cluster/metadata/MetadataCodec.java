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

package org.apache.seatunnel.engine.cluster.metadata;

import org.apache.seatunnel.api.annotation.Experimental;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Versioned binary encoding of metadata batches and snapshots.
 *
 * <p>The format starts with a magic number and a format version. Readers reject an unknown magic or
 * a newer version instead of guessing, which turns a mixed-version mistake into a clear error. The
 * encoding is deliberately explicit rather than Java serialization: field order is the contract and
 * unknown record type ids are rejected.
 *
 * <p>The wire schema of the public control-plane RPC is separate (Protobuf, see the design). This
 * codec only covers the metadata log and snapshot payload, both of which are internal to the
 * arbitration module.
 */
@Experimental
public final class MetadataCodec {

    /** "STMD" */
    private static final int MAGIC = 0x53544D44;

    /** Bump only when the encoding changes incompatibly; readers accept older versions. */
    public static final short FORMAT_VERSION = 1;

    private static final int NULL_STRING = -1;

    private MetadataCodec() {}

    /**
     * Encodes records committed together in one log entry.
     *
     * @param records records to encode
     * @return encoded payload
     */
    public static byte[] encodeBatch(List<? extends MetadataRecord> records) {
        try {
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            DataOutputStream out = new DataOutputStream(bytes);
            writeHeader(out);
            out.writeInt(records.size());
            for (MetadataRecord record : records) {
                writeRecord(out, record);
            }
            out.flush();
            return bytes.toByteArray();
        } catch (IOException e) {
            throw new IllegalStateException("Failed to encode metadata batch", e);
        }
    }

    /**
     * Decodes a batch previously produced by {@link #encodeBatch}.
     *
     * @param payload encoded payload
     * @return decoded records in log order
     */
    public static List<MetadataRecord> decodeBatch(byte[] payload) {
        try {
            DataInputStream in = new DataInputStream(new ByteArrayInputStream(payload));
            readHeader(in);
            int size = in.readInt();
            if (size < 0) {
                throw new IllegalArgumentException("Negative batch size: " + size);
            }
            List<MetadataRecord> records = new ArrayList<>(size);
            for (int i = 0; i < size; i++) {
                records.add(readRecord(in));
            }
            return records;
        } catch (EOFException e) {
            throw new IllegalArgumentException("Truncated metadata batch", e);
        } catch (IOException e) {
            throw new IllegalArgumentException("Failed to decode metadata batch", e);
        }
    }

    /**
     * Encodes a full state-machine snapshot.
     *
     * @param snapshot snapshot to encode
     * @return encoded payload
     */
    public static byte[] encodeSnapshot(MetadataSnapshot snapshot) {
        try {
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            DataOutputStream out = new DataOutputStream(bytes);
            writeHeader(out);
            out.writeLong(snapshot.getNextIdBlockStart());
            out.writeInt(snapshot.getFeatureLevel());

            out.writeInt(snapshot.getControllerIds().size());
            for (String controllerId : snapshot.getControllerIds()) {
                writeString(out, controllerId);
            }

            out.writeInt(snapshot.getJobs().size());
            for (MetadataSnapshot.JobEntry job : snapshot.getJobs().values()) {
                writeJob(out, job);
            }

            out.writeInt(snapshot.getFinishedJobs().size());
            for (MetadataSnapshot.FinishedJobEntry finished : snapshot.getFinishedJobs().values()) {
                writeLong(out, finished.getJobId());
                writeString(out, finished.getFinalState().name());
                writeLong(out, finished.getFinishTime());
                writeString(out, finished.getVertexInformationDigest());
                writeString(out, finished.getMetricsDigest());
            }

            out.writeInt(snapshot.getSlots().size());
            for (MetadataSnapshot.SlotAssignment slot : snapshot.getSlots().values()) {
                writeString(out, slot.getSlotId());
                writeLong(out, slot.getJobId());
                writeLong(out, slot.getPipelineId());
            }

            out.writeInt(snapshot.getWorkers().size());
            for (MetadataSnapshot.WorkerEntry worker : snapshot.getWorkers().values()) {
                writeString(out, worker.getWorkerId());
                writeString(out, worker.getProcessInstanceId());
                writeLong(out, worker.getWorkerEpoch());
                writeString(out, worker.getAddress());
                out.writeBoolean(worker.isFenced());
                writeNullableString(out, worker.getFenceReason());
            }

            out.writeInt(snapshot.getCleanups().size());
            for (Map.Entry<String, MetadataSnapshot.CleanupState> cleanup :
                    snapshot.getCleanups().entrySet()) {
                writeString(out, cleanup.getKey());
                writeString(out, cleanup.getValue().name());
            }

            out.writeInt(snapshot.getErrorHandlerCounters().size());
            for (Map.Entry<String, Long> counter : snapshot.getErrorHandlerCounters().entrySet()) {
                writeString(out, counter.getKey());
                writeLong(out, counter.getValue());
            }

            out.writeInt(snapshot.getConnectorJarReferences().size());
            for (Map.Entry<String, Integer> reference :
                    snapshot.getConnectorJarReferences().entrySet()) {
                writeString(out, reference.getKey());
                out.writeInt(reference.getValue());
            }

            out.flush();
            return bytes.toByteArray();
        } catch (IOException e) {
            throw new IllegalStateException("Failed to encode metadata snapshot", e);
        }
    }

    /**
     * Decodes a snapshot previously produced by {@link #encodeSnapshot}.
     *
     * @param payload encoded payload
     * @return decoded immutable snapshot
     */
    public static MetadataSnapshot decodeSnapshot(byte[] payload) {
        try {
            DataInputStream in = new DataInputStream(new ByteArrayInputStream(payload));
            readHeader(in);
            long nextIdBlockStart = in.readLong();
            int featureLevel = in.readInt();

            int controllerCount = readSize(in, "controller");
            List<String> controllers = new ArrayList<>(controllerCount);
            for (int i = 0; i < controllerCount; i++) {
                controllers.add(readString(in));
            }

            int jobCount = readSize(in, "job");
            Map<Long, MetadataSnapshot.JobEntry> jobs = new LinkedHashMap<>();
            for (int i = 0; i < jobCount; i++) {
                MetadataSnapshot.JobEntry job = readJob(in);
                jobs.put(job.getJobId(), job);
            }

            int finishedCount = readSize(in, "finished job");
            Map<Long, MetadataSnapshot.FinishedJobEntry> finishedJobs = new LinkedHashMap<>();
            for (int i = 0; i < finishedCount; i++) {
                long jobId = in.readLong();
                JobLifecycleState state = JobLifecycleState.valueOf(readString(in));
                long finishTime = in.readLong();
                String vertexDigest = readString(in);
                String metricsDigest = readString(in);
                finishedJobs.put(
                        jobId,
                        new MetadataSnapshot.FinishedJobEntry(
                                jobId, state, finishTime, vertexDigest, metricsDigest));
            }

            int slotCount = readSize(in, "slot");
            Map<String, MetadataSnapshot.SlotAssignment> slots = new LinkedHashMap<>();
            for (int i = 0; i < slotCount; i++) {
                String slotId = readString(in);
                long jobId = in.readLong();
                long pipelineId = in.readLong();
                slots.put(slotId, new MetadataSnapshot.SlotAssignment(slotId, jobId, pipelineId));
            }

            int workerCount = readSize(in, "worker");
            Map<String, MetadataSnapshot.WorkerEntry> workers = new LinkedHashMap<>();
            for (int i = 0; i < workerCount; i++) {
                String workerId = readString(in);
                workers.put(
                        workerId,
                        new MetadataSnapshot.WorkerEntry(
                                workerId,
                                readString(in),
                                in.readLong(),
                                readString(in),
                                in.readBoolean(),
                                readNullableString(in)));
            }

            int cleanupCount = readSize(in, "cleanup");
            Map<String, MetadataSnapshot.CleanupState> cleanups = new LinkedHashMap<>();
            for (int i = 0; i < cleanupCount; i++) {
                String key = readString(in);
                cleanups.put(key, MetadataSnapshot.CleanupState.valueOf(readString(in)));
            }

            int counterCount = readSize(in, "error handler counter");
            Map<String, Long> counters = new LinkedHashMap<>();
            for (int i = 0; i < counterCount; i++) {
                counters.put(readString(in), in.readLong());
            }

            int jarCount = readSize(in, "connector jar reference");
            Map<String, Integer> jars = new LinkedHashMap<>();
            for (int i = 0; i < jarCount; i++) {
                jars.put(readString(in), in.readInt());
            }

            return new MetadataSnapshot(
                    jobs,
                    finishedJobs,
                    slots,
                    workers,
                    cleanups,
                    counters,
                    jars,
                    nextIdBlockStart,
                    featureLevel,
                    controllers);
        } catch (EOFException e) {
            throw new IllegalArgumentException("Truncated metadata snapshot", e);
        } catch (IOException e) {
            throw new IllegalArgumentException("Failed to decode metadata snapshot", e);
        }
    }

    // ------------------------------------------------------------------------------------------

    private static void writeHeader(DataOutputStream out) throws IOException {
        out.writeInt(MAGIC);
        out.writeShort(FORMAT_VERSION);
    }

    private static void readHeader(DataInputStream in) throws IOException {
        int magic = in.readInt();
        if (magic != MAGIC) {
            throw new IllegalArgumentException(
                    String.format("Not a SeaTunnel metadata payload (magic 0x%08X)", magic));
        }
        short version = in.readShort();
        if (version > FORMAT_VERSION || version <= 0) {
            throw new IllegalArgumentException(
                    "Unsupported metadata format version "
                            + version
                            + ", this build reads versions 1.."
                            + FORMAT_VERSION);
        }
    }

    private static void writeRecord(DataOutputStream out, MetadataRecord record)
            throws IOException {
        out.writeInt(record.type().id());
        switch (record.type()) {
            case JOB_SUBMITTED:
                MetadataRecords.JobSubmitted submitted = (MetadataRecords.JobSubmitted) record;
                writeLong(out, submitted.getJobId());
                writeString(out, submitted.getJobName());
                writeLong(out, submitted.getSubmitTime());
                writeString(out, submitted.getInitialState().name());
                writeString(out, submitted.getJobInformationDigest());
                break;
            case JOB_STATE_CHANGED:
                MetadataRecords.JobStateChanged stateChanged =
                        (MetadataRecords.JobStateChanged) record;
                writeLong(out, stateChanged.getJobId());
                writeString(out, stateChanged.getState().name());
                writeLong(out, stateChanged.getTimestamp());
                break;
            case JOB_REMOVED:
                writeLong(out, ((MetadataRecords.JobRemoved) record).getJobId());
                break;
            case PIPELINE_STATE_CHANGED:
                MetadataRecords.PipelineStateChanged pipelineChanged =
                        (MetadataRecords.PipelineStateChanged) record;
                writeLong(out, pipelineChanged.getJobId());
                writeLong(out, pipelineChanged.getPipelineId());
                writeString(out, pipelineChanged.getState());
                writeLong(out, pipelineChanged.getTimestamp());
                break;
            case TASK_GROUP_STATE_CHANGED:
                MetadataRecords.TaskGroupStateChanged taskGroupChanged =
                        (MetadataRecords.TaskGroupStateChanged) record;
                writeLong(out, taskGroupChanged.getJobId());
                writeLong(out, taskGroupChanged.getPipelineId());
                writeLong(out, taskGroupChanged.getTaskGroupId());
                writeString(out, taskGroupChanged.getState());
                writeLong(out, taskGroupChanged.getTimestamp());
                break;
            case JOB_FINISHED:
                MetadataRecords.JobFinished finished = (MetadataRecords.JobFinished) record;
                writeLong(out, finished.getJobId());
                writeString(out, finished.getFinalState().name());
                writeLong(out, finished.getFinishTime());
                writeString(out, finished.getVertexInformationDigest());
                writeString(out, finished.getMetricsDigest());
                break;
            case CHECKPOINT_COMPLETED:
                MetadataRecords.CheckpointCompleted checkpoint =
                        (MetadataRecords.CheckpointCompleted) record;
                writeLong(out, checkpoint.getJobId());
                writeLong(out, checkpoint.getPipelineId());
                writeLong(out, checkpoint.getCheckpointId());
                writeLong(out, checkpoint.getCompletionTime());
                break;
            case CHECKPOINT_COORDINATOR_STATE_CHANGED:
                MetadataRecords.CheckpointCoordinatorStateChanged coordinatorState =
                        (MetadataRecords.CheckpointCoordinatorStateChanged) record;
                writeLong(out, coordinatorState.getJobId());
                writeString(out, coordinatorState.getState());
                break;
            case SLOT_ASSIGNED:
                MetadataRecords.SlotAssigned slotAssigned = (MetadataRecords.SlotAssigned) record;
                writeString(out, slotAssigned.getSlotId());
                writeLong(out, slotAssigned.getJobId());
                writeLong(out, slotAssigned.getPipelineId());
                break;
            case SLOT_RELEASED:
                MetadataRecords.SlotReleased slotReleased = (MetadataRecords.SlotReleased) record;
                writeString(out, slotReleased.getSlotId());
                writeLong(out, slotReleased.getJobId());
                break;
            case CLEANUP_PENDING:
                MetadataRecords.CleanupPending cleanupPending =
                        (MetadataRecords.CleanupPending) record;
                writeLong(out, cleanupPending.getJobId());
                writeString(out, cleanupPending.getKind());
                break;
            case CLEANUP_DONE:
                MetadataRecords.CleanupDone cleanupDone = (MetadataRecords.CleanupDone) record;
                writeLong(out, cleanupDone.getJobId());
                writeString(out, cleanupDone.getKind());
                break;
            case CONNECTOR_JAR_REF_CHANGED:
                MetadataRecords.ConnectorJarRefChanged jarRef =
                        (MetadataRecords.ConnectorJarRefChanged) record;
                writeString(out, jarRef.getJarId());
                out.writeInt(jarRef.getDelta());
                break;
            case ERROR_HANDLER_COUNTER_CHANGED:
                MetadataRecords.ErrorHandlerCounterChanged counter =
                        (MetadataRecords.ErrorHandlerCounterChanged) record;
                writeLong(out, counter.getJobId());
                writeString(out, counter.getCounterId());
                writeLong(out, counter.getValue());
                break;
            case WORKER_REGISTERED:
                MetadataRecords.WorkerRegistered registered =
                        (MetadataRecords.WorkerRegistered) record;
                writeString(out, registered.getWorkerId());
                writeString(out, registered.getProcessInstanceId());
                writeLong(out, registered.getWorkerEpoch());
                writeString(out, registered.getAddress());
                break;
            case WORKER_FENCED:
                MetadataRecords.WorkerFenced fenced = (MetadataRecords.WorkerFenced) record;
                writeString(out, fenced.getWorkerId());
                writeLong(out, fenced.getWorkerEpoch());
                writeString(out, fenced.getReason());
                break;
            case WORKER_REMOVED:
                writeString(out, ((MetadataRecords.WorkerRemoved) record).getWorkerId());
                break;
            case ID_BLOCK_ALLOCATED:
                MetadataRecords.IdBlockAllocated idBlock =
                        (MetadataRecords.IdBlockAllocated) record;
                writeLong(out, idBlock.getBlockStart());
                out.writeInt(idBlock.getBlockSize());
                break;
            case FEATURE_LEVEL_CHANGED:
                out.writeInt(((MetadataRecords.FeatureLevelChanged) record).getFeatureLevel());
                break;
            case CONTROLLER_SET_CHANGED:
                MetadataRecords.ControllerSetChanged controllerSet =
                        (MetadataRecords.ControllerSetChanged) record;
                out.writeInt(controllerSet.getControllerIds().size());
                for (String controllerId : controllerSet.getControllerIds()) {
                    writeString(out, controllerId);
                }
                break;
            case PURGE_FINISHED_JOBS:
                MetadataRecords.PurgeFinishedJobs purge =
                        (MetadataRecords.PurgeFinishedJobs) record;
                out.writeInt(purge.getJobIds().size());
                for (Long jobId : purge.getJobIds()) {
                    writeLong(out, jobId);
                }
                break;
            default:
                throw new IOException("Unsupported record type: " + record.type());
        }
    }

    private static MetadataRecord readRecord(DataInputStream in) throws IOException {
        MetadataRecordType type = MetadataRecordType.fromId(in.readInt());
        switch (type) {
            case JOB_SUBMITTED:
                return new MetadataRecords.JobSubmitted(
                        in.readLong(),
                        readString(in),
                        in.readLong(),
                        JobLifecycleState.valueOf(readString(in)),
                        readString(in));
            case JOB_STATE_CHANGED:
                return new MetadataRecords.JobStateChanged(
                        in.readLong(), JobLifecycleState.valueOf(readString(in)), in.readLong());
            case JOB_REMOVED:
                return new MetadataRecords.JobRemoved(in.readLong());
            case PIPELINE_STATE_CHANGED:
                return new MetadataRecords.PipelineStateChanged(
                        in.readLong(), in.readLong(), readString(in), in.readLong());
            case TASK_GROUP_STATE_CHANGED:
                return new MetadataRecords.TaskGroupStateChanged(
                        in.readLong(), in.readLong(), in.readLong(), readString(in), in.readLong());
            case JOB_FINISHED:
                return new MetadataRecords.JobFinished(
                        in.readLong(),
                        JobLifecycleState.valueOf(readString(in)),
                        in.readLong(),
                        readString(in),
                        readString(in));
            case CHECKPOINT_COMPLETED:
                return new MetadataRecords.CheckpointCompleted(
                        in.readLong(), in.readLong(), in.readLong(), in.readLong());
            case CHECKPOINT_COORDINATOR_STATE_CHANGED:
                return new MetadataRecords.CheckpointCoordinatorStateChanged(
                        in.readLong(), readString(in));
            case SLOT_ASSIGNED:
                return new MetadataRecords.SlotAssigned(
                        readString(in), in.readLong(), in.readLong());
            case SLOT_RELEASED:
                return new MetadataRecords.SlotReleased(readString(in), in.readLong());
            case CLEANUP_PENDING:
                return new MetadataRecords.CleanupPending(in.readLong(), readString(in));
            case CLEANUP_DONE:
                return new MetadataRecords.CleanupDone(in.readLong(), readString(in));
            case CONNECTOR_JAR_REF_CHANGED:
                return new MetadataRecords.ConnectorJarRefChanged(readString(in), in.readInt());
            case ERROR_HANDLER_COUNTER_CHANGED:
                return new MetadataRecords.ErrorHandlerCounterChanged(
                        in.readLong(), readString(in), in.readLong());
            case WORKER_REGISTERED:
                return new MetadataRecords.WorkerRegistered(
                        readString(in), readString(in), in.readLong(), readString(in));
            case WORKER_FENCED:
                return new MetadataRecords.WorkerFenced(
                        readString(in), in.readLong(), readString(in));
            case WORKER_REMOVED:
                return new MetadataRecords.WorkerRemoved(readString(in));
            case ID_BLOCK_ALLOCATED:
                return new MetadataRecords.IdBlockAllocated(in.readLong(), in.readInt());
            case FEATURE_LEVEL_CHANGED:
                return new MetadataRecords.FeatureLevelChanged(in.readInt());
            case CONTROLLER_SET_CHANGED:
                int controllerCount = readSize(in, "controller");
                List<String> controllers = new ArrayList<>(controllerCount);
                for (int i = 0; i < controllerCount; i++) {
                    controllers.add(readString(in));
                }
                return new MetadataRecords.ControllerSetChanged(controllers);
            case PURGE_FINISHED_JOBS:
                int jobCount = readSize(in, "purged job");
                List<Long> jobIds = new ArrayList<>(jobCount);
                for (int i = 0; i < jobCount; i++) {
                    jobIds.add(in.readLong());
                }
                return new MetadataRecords.PurgeFinishedJobs(jobIds);
            default:
                throw new IOException("Unsupported record type: " + type);
        }
    }

    private static void writeJob(DataOutputStream out, MetadataSnapshot.JobEntry job)
            throws IOException {
        writeLong(out, job.getJobId());
        writeString(out, job.getJobName());
        writeLong(out, job.getSubmitTime());
        writeString(out, job.getState().name());
        writeLong(out, job.getStateChangeTime());
        writeString(out, job.getJobInformationDigest());

        out.writeInt(job.getPipelineStates().size());
        for (Map.Entry<Long, String> entry : job.getPipelineStates().entrySet()) {
            writeLong(out, entry.getKey());
            writeString(out, entry.getValue());
        }

        out.writeInt(job.getTaskGroupStates().size());
        for (Map.Entry<String, String> entry : job.getTaskGroupStates().entrySet()) {
            writeString(out, entry.getKey());
            writeString(out, entry.getValue());
        }

        out.writeInt(job.getLastCheckpoints().size());
        for (Map.Entry<Long, Long> entry : job.getLastCheckpoints().entrySet()) {
            writeLong(out, entry.getKey());
            writeLong(out, entry.getValue());
        }

        writeNullableString(out, job.getCheckpointCoordinatorState());
    }

    private static MetadataSnapshot.JobEntry readJob(DataInputStream in) throws IOException {
        long jobId = in.readLong();
        String jobName = readString(in);
        long submitTime = in.readLong();
        JobLifecycleState state = JobLifecycleState.valueOf(readString(in));
        long stateChangeTime = in.readLong();
        String digest = readString(in);

        int pipelineCount = readSize(in, "pipeline");
        Map<Long, String> pipelineStates = new LinkedHashMap<>();
        for (int i = 0; i < pipelineCount; i++) {
            pipelineStates.put(in.readLong(), readString(in));
        }

        int taskGroupCount = readSize(in, "task group");
        Map<String, String> taskGroupStates = new LinkedHashMap<>();
        for (int i = 0; i < taskGroupCount; i++) {
            taskGroupStates.put(readString(in), readString(in));
        }

        int checkpointCount = readSize(in, "checkpoint");
        Map<Long, Long> checkpoints = new LinkedHashMap<>();
        for (int i = 0; i < checkpointCount; i++) {
            checkpoints.put(in.readLong(), in.readLong());
        }

        return new MetadataSnapshot.JobEntry(
                jobId,
                jobName,
                submitTime,
                state,
                stateChangeTime,
                digest,
                pipelineStates,
                taskGroupStates,
                checkpoints,
                readNullableString(in));
    }

    private static int readSize(DataInputStream in, String what) throws IOException {
        int size = in.readInt();
        if (size < 0) {
            throw new IOException("Negative " + what + " count: " + size);
        }
        return size;
    }

    private static void writeString(DataOutputStream out, String value) throws IOException {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        out.writeInt(bytes.length);
        out.write(bytes);
    }

    private static String readString(DataInputStream in) throws IOException {
        int length = in.readInt();
        if (length < 0) {
            throw new IOException("Negative string length: " + length);
        }
        byte[] bytes = new byte[length];
        in.readFully(bytes);
        return new String(bytes, StandardCharsets.UTF_8);
    }

    private static void writeNullableString(DataOutputStream out, String value) throws IOException {
        if (value == null) {
            out.writeInt(NULL_STRING);
            return;
        }
        writeString(out, value);
    }

    private static String readNullableString(DataInputStream in) throws IOException {
        int length = in.readInt();
        if (length == NULL_STRING) {
            return null;
        }
        if (length < 0) {
            throw new IOException("Negative string length: " + length);
        }
        byte[] bytes = new byte[length];
        in.readFully(bytes);
        return new String(bytes, StandardCharsets.UTF_8);
    }

    private static void writeLong(DataOutputStream out, long value) throws IOException {
        out.writeLong(value);
    }
}
