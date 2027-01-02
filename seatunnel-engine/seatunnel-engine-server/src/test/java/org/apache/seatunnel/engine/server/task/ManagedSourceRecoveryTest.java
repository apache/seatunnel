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

package org.apache.seatunnel.engine.server.task;

import org.apache.seatunnel.api.serialization.DefaultSerializer;
import org.apache.seatunnel.connectors.seatunnel.fake.source.FakeSourceSplit;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.server.ThreadShareMode;
import org.apache.seatunnel.engine.server.AbstractSeaTunnelServerTest;
import org.apache.seatunnel.engine.server.checkpoint.ActionState;
import org.apache.seatunnel.engine.server.checkpoint.ActionSubtaskState;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointCoordinator;
import org.apache.seatunnel.engine.server.checkpoint.CompletedCheckpoint;
import org.apache.seatunnel.engine.server.master.JobMaster;
import org.apache.seatunnel.engine.server.task.source.ManagedReaderCheckpointState;
import org.apache.seatunnel.engine.server.task.source.ManagedReaderCheckpointStateSerializer;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

import java.lang.reflect.Field;
import java.util.Collections;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Real local Zeta execution with two reader acknowledgement failures, not a process kill. */
@EnabledIfSystemProperty(named = "source.recovery", matches = "true")
class ManagedSourceRecoveryTest extends AbstractSeaTunnelServerTest<ManagedSourceRecoveryTest> {
    private static final long JOB = 11557002L;

    @Override
    public SeaTunnelConfig loadSeaTunnelConfig() {
        SeaTunnelConfig config = super.loadSeaTunnelConfig();
        config.getEngineConfig().setTaskExecutionThreadShareMode(ThreadShareMode.OFF);
        config.getEngineConfig().getManagedSourceRuntimeConfig().setEnabled(true);
        return config;
    }

    @Test
    void legacyOverrideKeepsReadersOnOldPath() throws Exception {
        long legacy = JOB + 1L;
        startJob(legacy, "managed_source_legacy_override.conf", false);
        try {
            nextCheckpoint(legacy, -1);
            assertFalse(activeReader(legacy).isManagedReaderRuntime());
        } finally {
            server.getCoordinatorService().cancelJob(legacy).join();
            server.getCoordinatorService().waitForJobComplete(legacy).get(30, TimeUnit.SECONDS);
        }
    }

    @Test
    void repeatedRecoveryPreservesSplitProgress() throws Exception {
        startJob(JOB, "managed_source_recovery.conf", false);
        try {
            Set<String> attempts = new HashSet<>();
            Set<String> previous = null;
            long last = -1L;
            long expectedLastAttempt = 0L;
            DefaultSerializer<FakeSourceSplit> serializer = new DefaultSerializer<>();
            for (int round = 0; round < 3; round++) {
                CompletedCheckpoint checkpoint = nextCheckpoint(JOB, last);
                long remaining = 0L;
                last = checkpoint.getCheckpointId();
                Set<String> pending = new HashSet<>();
                int readers = 0;
                for (ActionState action : checkpoint.getTaskStates().values()) {
                    for (ActionSubtaskState subtask : action.getSubtaskStates()) {
                        if (subtask == null || subtask.getState() == null) {
                            continue;
                        }
                        for (byte[] bytes : subtask.getState()) {
                            if (!ManagedReaderCheckpointStateSerializer.isManagedState(bytes)) {
                                continue;
                            }
                            ManagedReaderCheckpointState state =
                                    ManagedReaderCheckpointStateSerializer.deserialize(bytes);
                            assertTrue(
                                    attempts.add(state.getReaderAttemptId()),
                                    "Reader attempt was not replaced");
                            readers++;
                            for (byte[] encoded : state.getConnectorSplitStates()) {
                                FakeSourceSplit split = serializer.deserialize(encoded);
                                remaining += split.getRowNum();
                                assertTrue(
                                        pending.add(split.splitId()),
                                        "Duplicate split " + split.splitId());
                            }
                        }
                    }
                }
                assertEquals(3, readers);
                assertTrue(
                        !pending.isEmpty() && pending.size() < 120,
                        "Expected a partially consumed snapshot, checkpoint="
                                + last
                                + ", pending="
                                + pending.size());
                if (previous != null) {
                    assertTrue(
                            previous.containsAll(pending) && pending.size() < previous.size(),
                            "Finished split replayed or no progress");
                }
                previous = pending;
                System.out.printf(
                        "RECOVERY round=%d checkpoint=%d attempts=%d pending=%d sink=%d%n",
                        round, last, attempts.size(), pending.size(), output());
                if (round < 2) {
                    expectedLastAttempt = remaining;
                    activeReader(JOB)
                            .onCheckpointAcknowledgeFailure(
                                    last,
                                    new IllegalStateException("Injected managed reader failure"));
                }
            }
            // Console counters reset per attempt. Only the final attempt must deliver exactly
            // the rows pending at its restore point; earlier uncommitted output may be replayed.
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
            while (output() < expectedLastAttempt && System.nanoTime() < deadline) {
                Thread.sleep(200);
            }
            nextCheckpoint(JOB, last);
            long delivered = output();
            System.out.printf(
                    "RECOVERY expected=%d delivered=%d%n", expectedLastAttempt, delivered);
            assertEquals(expectedLastAttempt, delivered);
        } finally {
            server.getCoordinatorService().cancelJob(JOB).join();
            server.getCoordinatorService().waitForJobComplete(JOB).get(30, TimeUnit.SECONDS);
        }
    }

    private long output() {
        return server.getCoordinatorService().getJobMetrics(JOB).getMetrics()
                .getOrDefault("SinkWriteCount", Collections.emptyList()).stream()
                .mapToLong(metric -> ((Number) metric.value()).longValue())
                .sum();
    }

    private CompletedCheckpoint nextCheckpoint(long job, long last) throws Exception {
        Field field = CheckpointCoordinator.class.getDeclaredField("latestCompletedCheckpoint");
        field.setAccessible(true);
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(75);
        while (System.nanoTime() < deadline) {
            Thread.sleep(200);
            JobMaster master = server.getCoordinatorService().getJobMaster(job);
            if (master == null || master.getCheckpointManager() == null) {
                continue;
            }
            CheckpointCoordinator coordinator =
                    master.getCheckpointManager().getCheckpointCoordinator(1);
            if (coordinator != null) {
                CompletedCheckpoint checkpoint = (CompletedCheckpoint) field.get(coordinator);
                if (checkpoint != null
                        && !checkpoint.isRestored()
                        && checkpoint.getCheckpointId() > last) {
                    return checkpoint;
                }
            }
        }
        throw new AssertionError(
                "No new checkpoint after "
                        + last
                        + ": "
                        + server.getCoordinatorService().getJobStatus(job));
    }

    private SourceSeaTunnelTask<?, ?> activeReader(long job) {
        return server.getCoordinatorService().getJobMaster(job).getPhysicalPlan().getPipelineList()
                .get(0).getPhysicalVertexList().stream()
                .flatMap(
                        vertex ->
                                server.getTaskExecutionService()
                                        .getActiveExecutionContext(vertex.getTaskGroupLocation())
                                        .getTaskGroup().getTasks().stream())
                .filter(SourceSeaTunnelTask.class::isInstance)
                .map(SourceSeaTunnelTask.class::cast)
                .findFirst()
                .orElseThrow(AssertionError::new);
    }
}
