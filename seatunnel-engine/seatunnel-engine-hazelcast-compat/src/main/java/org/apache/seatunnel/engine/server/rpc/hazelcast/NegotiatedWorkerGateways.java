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

package org.apache.seatunnel.engine.server.rpc.hazelcast;

import org.apache.seatunnel.api.source.SourceEvent;
import org.apache.seatunnel.engine.cluster.MemberEndpoint;
import org.apache.seatunnel.engine.server.checkpoint.ActionSubtaskState;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointBarrier;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointTaskGateway;
import org.apache.seatunnel.engine.server.checkpoint.hazelcast.HazelcastCheckpointTaskGateway;
import org.apache.seatunnel.engine.server.execution.TaskExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;
import org.apache.seatunnel.engine.server.rpc.MemberCommandGateway;
import org.apache.seatunnel.engine.server.rpc.WorkerExecutionGateway;
import org.apache.seatunnel.engine.server.rpc.WorkerTaskGateway;
import org.apache.seatunnel.engine.server.task.record.Barrier;
import org.apache.seatunnel.engine.server.task.statemachine.SeaTunnelTaskState;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;

/** Selects one member wire before each dispatch during a rolling upgrade from SeaTunnel 3.1. */
public final class NegotiatedWorkerGateways {
    private NegotiatedWorkerGateways() {}

    /**
     * Routes worker-to-coordinator and task-to-task requests according to the recipient's
     * capabilities.
     */
    public static WorkerTaskGateway workerTasks(
            MemberCommandGateway current,
            WorkerTaskGateway legacy,
            Supplier<MemberEndpoint> coordinator,
            Predicate<MemberEndpoint> supportsFrames) {
        return new WorkerTasks(current, legacy, coordinator, supportsFrames);
    }

    private static final class WorkerTasks implements WorkerTaskGateway {
        private final MemberCommandGateway current;
        private final WorkerTaskGateway legacy;
        private final Supplier<MemberEndpoint> coordinator;
        private final Predicate<MemberEndpoint> supportsFrames;

        WorkerTasks(
                MemberCommandGateway current,
                WorkerTaskGateway legacy,
                Supplier<MemberEndpoint> coordinator,
                Predicate<MemberEndpoint> supportsFrames) {
            this.current = current;
            this.legacy = legacy;
            this.coordinator = coordinator;
            this.supportsFrames = supportsFrames;
        }

        WorkerTaskGateway at(MemberEndpoint destination) {
            return supportsFrames.test(destination) ? current : legacy;
        }

        WorkerTaskGateway master() {
            MemberEndpoint peer = coordinator.get();
            if (supportsFrames.test(peer)) {
                return current.forCoordinator(peer);
            }
            return legacy instanceof HazelcastWorkerTaskGateway
                    ? ((HazelcastWorkerTaskGateway) legacy).forCoordinator(peer)
                    : legacy;
        }

        @Override
        public SeaTunnelMetricsContext readCoordinatorTaskMetrics(TaskLocation task) {
            return master().readCoordinatorTaskMetrics(task);
        }

        @Override
        public MemberEndpoint assignedWorker(TaskLocation task)
                throws InterruptedException, ExecutionException {
            return master().assignedWorker(task);
        }

        @Override
        public CompletionStage<Object> reportStatus(TaskLocation task, SeaTunnelTaskState status) {
            return master().reportStatus(task, status);
        }

        @Override
        public CompletionStage<Object> acknowledgeCheckpoint(
                TaskLocation task, CheckpointBarrier barrier, List<ActionSubtaskState> states) {
            return master().acknowledgeCheckpoint(task, barrier, states);
        }

        @Override
        public CompletionStage<Object> reportCheckpointError(TaskLocation task, Throwable failure) {
            return master().reportCheckpointError(task, failure);
        }

        @Override
        public CompletionStage<Object> closeIdleReader(long jobId, TaskLocation task) {
            return master().closeIdleReader(jobId, task);
        }

        @Override
        public CompletionStage<Object> notifyLastCheckpoint(long jobId, TaskLocation task) {
            return master().notifyLastCheckpoint(jobId, task);
        }

        @Override
        public CompletionStage<Object> deliverBarrier(
                Barrier barrier, TaskLocation target, MemberEndpoint member) {
            return at(member).deliverBarrier(barrier, target, member);
        }

        @Override
        public CompletionStage<Object> assignSplits(
                TaskLocation reader, List<byte[]> splits, MemberEndpoint member) {
            return at(member).assignSplits(reader, splits, member);
        }

        @Override
        public CompletionStage<Object> sendEnumeratorEvent(
                TaskLocation reader,
                TaskLocation enumerator,
                SourceEvent event,
                MemberEndpoint member) {
            return at(member).sendEnumeratorEvent(reader, enumerator, event, member);
        }

        @Override
        public CompletionStage<Object> readerFinished(
                TaskLocation reader, TaskLocation enumerator, MemberEndpoint member) {
            return at(member).readerFinished(reader, enumerator, member);
        }

        @Override
        public CompletionStage<Object> registerReader(
                TaskLocation reader, TaskLocation enumerator, MemberEndpoint member) {
            return at(member).registerReader(reader, enumerator, member);
        }

        @Override
        public CompletionStage<Object> requestSplit(
                TaskLocation reader, TaskLocation enumerator, MemberEndpoint member) {
            return at(member).requestSplit(reader, enumerator, member);
        }

        @Override
        public CompletionStage<Object> sendReaderEvent(
                TaskLocation enumerator,
                TaskLocation reader,
                SourceEvent event,
                MemberEndpoint member) {
            return at(member).sendReaderEvent(enumerator, reader, event, member);
        }

        @Override
        public CompletionStage<Object> restoreSplits(
                TaskLocation enumerator, List<byte[]> splits, int index, MemberEndpoint member) {
            return at(member).restoreSplits(enumerator, splits, index, member);
        }

        @Override
        public CompletionStage<Object> registerWriter(
                TaskLocation writer, TaskLocation committer, MemberEndpoint member) {
            return at(member).registerWriter(writer, committer, member);
        }

        @Override
        public CompletionStage<Object> prepareCommit(
                Barrier barrier, TaskLocation committer, byte[] commitInfo, MemberEndpoint member) {
            return at(member).prepareCommit(barrier, committer, commitInfo, member);
        }

        @Override
        public CompletionStage<Object> schemaChangeBeforeCheckpoint(TaskLocation task) {
            return master().schemaChangeBeforeCheckpoint(task);
        }

        @Override
        public CompletionStage<Object> schemaChangeAfterCheckpoint(TaskLocation task) {
            return master().schemaChangeAfterCheckpoint(task);
        }
    }

    /** Retains a released invocation future for a caller linked directly to the 3.1 task ABI. */
    static LegacySchemaChangeTask.Transport releasedSchemaApi(WorkerTaskGateway gateway) {
        WorkerTaskGateway released =
                gateway instanceof WorkerTasks ? ((WorkerTasks) gateway).legacy : gateway;
        return released instanceof LegacySchemaChangeTask.Transport
                ? (LegacySchemaChangeTask.Transport) released
                : null;
    }

    /**
     * Preserves the 3.1 worker lifecycle signals and selects a wire for each coordinator report.
     */
    public static WorkerExecutionGateway workerExecution(
            MemberCommandGateway current,
            WorkerExecutionGateway legacy,
            Supplier<MemberEndpoint> coordinator,
            Predicate<MemberEndpoint> supportsFrames) {
        return new WorkerExecutionGateway() {
            private WorkerExecutionGateway master() {
                MemberEndpoint peer = coordinator.get();
                if (supportsFrames.test(peer)) {
                    return current.forCoordinator(peer);
                }
                return legacy instanceof HazelcastWorkerExecutionGateway
                        ? ((HazelcastWorkerExecutionGateway) legacy).forCoordinator(peer)
                        : legacy;
            }

            @Override
            public String instanceName() {
                return legacy.instanceName();
            }

            @Override
            public boolean isActive() {
                return legacy.isActive();
            }

            @Override
            public Future<?> reportState(TaskGroupLocation group, TaskExecutionState state) {
                return master().reportState(group, state);
            }

            @Override
            public Future<?> reportMetrics(Map<TaskLocation, SeaTunnelMetricsContext> metrics) {
                return master().reportMetrics(metrics);
            }
        };
    }

    /** Resolves the task's placement once and checks that member before sending the mutation. */
    public static CheckpointTaskGateway checkpointTasks(
            MemberCommandGateway current,
            CheckpointTaskGateway legacy,
            Function<TaskGroupLocation, MemberEndpoint> owners,
            Predicate<MemberEndpoint> supportsFrames) {
        return new CheckpointTaskGateway() {
            private CheckpointTaskGateway at(TaskLocation task) {
                MemberEndpoint owner = owners.apply(task.getTaskGroupLocation());
                if (supportsFrames.test(owner)) {
                    return current.checkpointTasks(ignored -> owner);
                }
                return legacy instanceof HazelcastCheckpointTaskGateway
                        ? ((HazelcastCheckpointTaskGateway) legacy).forOwner(owner)
                        : legacy;
            }

            @Override
            public CompletionStage<?> start(TaskLocation task) {
                return at(task).start(task);
            }

            @Override
            public CompletionStage<?> restore(TaskLocation task, List<ActionSubtaskState> states) {
                return at(task).restore(task, states);
            }

            @Override
            public CompletionStage<?> trigger(TaskLocation task, CheckpointBarrier barrier) {
                return at(task).trigger(task, barrier);
            }

            @Override
            public CompletionStage<?> completed(TaskLocation task, long id) {
                return at(task).completed(task, id);
            }

            @Override
            public CompletionStage<?> ended(TaskLocation task, long id) {
                return at(task).ended(task, id);
            }
        };
    }
}
