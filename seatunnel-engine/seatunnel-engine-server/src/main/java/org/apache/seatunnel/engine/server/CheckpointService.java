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

package org.apache.seatunnel.engine.server;

import org.apache.seatunnel.engine.checkpoint.storage.PipelineState;
import org.apache.seatunnel.engine.checkpoint.storage.api.CheckpointStorage;
import org.apache.seatunnel.engine.checkpoint.storage.api.CheckpointStorageFactory;
import org.apache.seatunnel.engine.common.config.server.CheckpointConfig;
import org.apache.seatunnel.engine.common.exception.SeaTunnelEngineException;
import org.apache.seatunnel.engine.common.utils.FactoryUtil;
import org.apache.seatunnel.engine.core.job.JobPipelineCheckpointData;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.serializer.api.Serializer;
import org.apache.seatunnel.engine.serializer.protobuf.ProtoStuffSerializer;
import org.apache.seatunnel.engine.server.checkpoint.ActionState;
import org.apache.seatunnel.engine.server.checkpoint.ActionStateKey;
import org.apache.seatunnel.engine.server.checkpoint.ActionSubtaskState;
import org.apache.seatunnel.engine.server.checkpoint.CompletedCheckpoint;
import org.apache.seatunnel.engine.server.utils.CheckpointRestoreUtils;

import lombok.Getter;
import lombok.SneakyThrows;
import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * The service to manage the checkpoint data.
 *
 * <p>The service provides the APIs to get the latest checkpoint data of a job.
 */
@Slf4j
public class CheckpointService {
    @Getter private CheckpointStorage checkpointStorage;
    private Serializer serializer = new ProtoStuffSerializer();

    @SneakyThrows
    public CheckpointService(CheckpointConfig config) {
        this.checkpointStorage =
                FactoryUtil.discoverFactory(
                                Thread.currentThread().getContextClassLoader(),
                                CheckpointStorageFactory.class,
                                config.getStorage().getStorage())
                        .create(config.getStorage().getStoragePluginConfig());
    }

    @SneakyThrows
    public List<CompletedCheckpoint> getLatestCheckpoint(String jobId) {
        List<PipelineState> pipelineStates = checkpointStorage.getLatestCheckpoint(jobId);
        return pipelineStates.stream()
                .map(this::deserializeCheckpoint)
                .sorted(Comparator.comparingInt(CompletedCheckpoint::getPipelineId))
                .collect(Collectors.toList());
    }

    /**
     * Get the latest checkpoint data of a job.
     *
     * <p>The checkpoint data contains the state of the job pipeline, including the state of each
     * action and subtask.
     *
     * @param jobId
     * @return
     */
    public List<JobPipelineCheckpointData> getLatestCheckpointData(String jobId) {
        return toJobPipelineCheckpointData(getLatestCheckpoint(jobId));
    }

    /**
     * Get the latest checkpoint data of a job after filtering by restore mode.
     *
     * @param jobId job id
     * @param restoreMode restore mode used to filter eligible checkpoint types
     * @return latest restore-eligible checkpoint data for each pipeline, ordered by pipeline id
     */
    public List<JobPipelineCheckpointData> getLatestCheckpointData(
            String jobId, RestoreMode restoreMode) {
        return toJobPipelineCheckpointData(getLatestCheckpointsForRestore(jobId, restoreMode));
    }

    /**
     * Returns the latest restore-eligible checkpoint for each pipeline of a job.
     *
     * <p>Selection rules:
     *
     * <ul>
     *   <li>filter checkpoints by {@link CheckpointRestoreUtils#matchesRestoreCheckpointType}
     *   <li>skip a candidate whose payload cannot be deserialized, logging the job, pipeline and
     *       checkpoint id; an older healthy candidate of the same pipeline stays eligible
     *   <li>group by pipeline id
     *   <li>select the latest checkpoint within each pipeline by checkpoint id, then completed
     *       timestamp as tie-breaker
     *   <li>fail with a {@link SeaTunnelEngineException} when every candidate of a pipeline that
     *       storage returned is unreadable, instead of restoring that pipeline from scratch
     *   <li>sort the final result by pipeline id
     * </ul>
     *
     * <p>The fail-closed guarantee above covers only the candidates that the checkpoint storage
     * plugin returns, and a file that fails to decode inside the plugin never becomes a candidate.
     * The bundled HDFS plugin catches a per-file read or decode failure in its per-pipeline
     * listing, logs it and omits the file; a pipeline whose only candidate was omitted that way is
     * indistinguishable here from a pipeline that never wrote a checkpoint, so it is outside the
     * guarantee. The bundled local-file plugin only catches {@code IOException} there, and a
     * truncated file fails to decode with a {@code RuntimeException}, so the restore fails instead
     * of falling back. A backend failure that reaches this method, for example a failure to list
     * the checkpoint directory, still fails the restore. Rejecting individual backend read failures
     * would require the storage call to return or propagate them together with their pipeline
     * identity.
     *
     * <p>Restoring from an older checkpoint replays the source data produced after it, so a
     * downstream sink that is not idempotent can observe duplicated records for the replayed
     * interval.
     */
    @SneakyThrows
    public List<CompletedCheckpoint> getLatestCheckpointsForRestore(
            String jobId, RestoreMode restoreMode) {
        List<PipelineState> pipelineStates = checkpointStorage.getAllCheckpoints(jobId);
        Map<Integer, List<CompletedCheckpoint>> healthyCheckpointsByPipeline = new HashMap<>();
        Map<Integer, Long> latestCorruptedCheckpointByPipeline = new HashMap<>();
        for (PipelineState pipelineState : pipelineStates) {
            CompletedCheckpoint checkpoint;
            try {
                checkpoint = deserializeCheckpoint(pipelineState);
            } catch (Exception e) {
                // A returned candidate whose payload cannot be deserialized (a payload that was
                // truncated or only partially published, a damaged disk block) must not abort the
                // restore while older healthy checkpoints still exist. Skipping it replays the data
                // produced after the selected older checkpoint; the WARN below tells the operator
                // why.
                latestCorruptedCheckpointByPipeline.merge(
                        pipelineState.getPipelineId(), pipelineState.getCheckpointId(), Math::max);
                log.warn(
                        "Skip corrupted checkpoint {} of job {} pipeline {} while restoring with {}: "
                                + "restoring from an older checkpoint when one is available, so data "
                                + "after that checkpoint may be reprocessed.",
                        pipelineState.getCheckpointId(),
                        jobId,
                        pipelineState.getPipelineId(),
                        restoreMode,
                        e);
                continue;
            }
            if (CheckpointRestoreUtils.matchesRestoreCheckpointType(
                    checkpoint.getCheckpointType(), restoreMode)) {
                healthyCheckpointsByPipeline
                        .computeIfAbsent(checkpoint.getPipelineId(), key -> new ArrayList<>())
                        .add(checkpoint);
            }
        }

        List<CompletedCheckpoint> selected =
                healthyCheckpointsByPipeline.values().stream()
                        .map(CheckpointService::latestCheckpoint)
                        .sorted(Comparator.comparingInt(CompletedCheckpoint::getPipelineId))
                        .collect(Collectors.toList());

        List<Integer> pipelinesWithoutHealthyCheckpoint =
                latestCorruptedCheckpointByPipeline.entrySet().stream()
                        .filter(
                                entry ->
                                        selected.stream()
                                                .noneMatch(
                                                        checkpoint ->
                                                                checkpoint.getPipelineId()
                                                                        == entry.getKey()))
                        .map(Map.Entry::getKey)
                        .sorted()
                        .collect(Collectors.toList());
        if (!pipelinesWithoutHealthyCheckpoint.isEmpty()) {
            // Returning the remaining pipelines here would make those pipelines start from
            // scratch even though they did persist checkpoints, silently losing the recovery
            // point the operator asked for. Fail the restore request instead.
            throw new SeaTunnelEngineException(
                    String.format(
                            "Cannot restore from the checkpoint data of job %s with %s: no healthy "
                                    + "checkpoint is available for pipeline(s) %s (latest "
                                    + "corrupted checkpoint ids: %s). The restore is failed instead "
                                    + "of starting the pipeline from scratch.",
                            jobId,
                            restoreMode,
                            pipelinesWithoutHealthyCheckpoint,
                            pipelinesWithoutHealthyCheckpoint.stream()
                                    .map(latestCorruptedCheckpointByPipeline::get)
                                    .collect(Collectors.toList())));
        }
        return selected;
    }

    private static CompletedCheckpoint latestCheckpoint(List<CompletedCheckpoint> checkpoints) {
        return checkpoints.stream()
                .max(
                        Comparator.comparingLong(CompletedCheckpoint::getCheckpointId)
                                .thenComparingLong(CompletedCheckpoint::getCompletedTimestamp))
                .orElseThrow(
                        () ->
                                new IllegalStateException(
                                        "checkpoint group must not be empty when selecting the "
                                                + "latest checkpoint"));
    }

    private CompletedCheckpoint deserializeCheckpoint(PipelineState pipelineState) {
        try {
            return serializer.deserialize(pipelineState.getStates(), CompletedCheckpoint.class);
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    private List<JobPipelineCheckpointData> toJobPipelineCheckpointData(
            List<CompletedCheckpoint> checkpoints) {
        return checkpoints.stream()
                .map(
                        checkpoint -> {
                            Map<String, JobPipelineCheckpointData.ActionState> taskStates =
                                    new HashMap<>();
                            for (ActionStateKey stateKey : checkpoint.getTaskStates().keySet()) {
                                ActionState taskState = checkpoint.getTaskStates().get(stateKey);
                                List<JobPipelineCheckpointData.ActionSubtaskState> subtaskStates =
                                        taskState.getSubtaskStates().stream()
                                                .map(
                                                        state -> {
                                                            if (state == null) {
                                                                return null;
                                                            }
                                                            return new JobPipelineCheckpointData
                                                                    .ActionSubtaskState(
                                                                    state.getIndex(),
                                                                    state.getState());
                                                        })
                                                .collect(Collectors.toList());
                                ActionSubtaskState coordinatorState =
                                        taskState.getCoordinatorState();
                                JobPipelineCheckpointData.ActionState actionState =
                                        new JobPipelineCheckpointData.ActionState(
                                                coordinatorState == null
                                                        ? null
                                                        : coordinatorState.getState(),
                                                subtaskStates);
                                taskStates.put(stateKey.getName(), actionState);
                            }
                            return JobPipelineCheckpointData.builder()
                                    .jobId(checkpoint.getJobId())
                                    .pipelineId(checkpoint.getPipelineId())
                                    .checkpointId(checkpoint.getCheckpointId())
                                    .checkpointType(checkpoint.getCheckpointType())
                                    .triggerTimestamp(checkpoint.getCheckpointTimestamp())
                                    .completedTimestamp(checkpoint.getCompletedTimestamp())
                                    .taskStates(taskStates)
                                    .build();
                        })
                .collect(Collectors.toList());
    }
}
