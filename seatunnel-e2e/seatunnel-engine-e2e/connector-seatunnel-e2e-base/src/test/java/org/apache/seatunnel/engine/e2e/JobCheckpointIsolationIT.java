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

package org.apache.seatunnel.engine.e2e;

import org.apache.seatunnel.api.common.metrics.JobMetrics;
import org.apache.seatunnel.api.common.metrics.MetricNames;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.options.EnvCommonOptions;
import org.apache.seatunnel.api.serialization.DefaultSerializer;
import org.apache.seatunnel.api.serialization.Serializer;
import org.apache.seatunnel.api.sink.SeaTunnelSink;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.sink.SupportMultiTableSinkWriter;
import org.apache.seatunnel.api.sink.multitablesink.MultiTableCommitInfo;
import org.apache.seatunnel.api.sink.multitablesink.MultiTableSinkWriter;
import org.apache.seatunnel.api.sink.multitablesink.MultiTableState;
import org.apache.seatunnel.api.sink.multitablesink.SinkIdentifier;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SeaTunnelSource;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.source.SourceSplit;
import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.api.table.connector.TableSink;
import org.apache.seatunnel.api.table.connector.TableSource;
import org.apache.seatunnel.api.table.factory.Factory;
import org.apache.seatunnel.api.table.factory.TableSinkFactoryContext;
import org.apache.seatunnel.api.table.factory.TableSourceFactoryContext;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.common.config.Common;
import org.apache.seatunnel.common.config.DeployMode;
import org.apache.seatunnel.common.utils.ReflectionUtils;
import org.apache.seatunnel.connectors.seatunnel.common.sink.AbstractSinkWriter;
import org.apache.seatunnel.connectors.seatunnel.fake.config.MultipleTableFakeSourceConfig;
import org.apache.seatunnel.connectors.seatunnel.fake.source.FakeSource;
import org.apache.seatunnel.connectors.seatunnel.fake.source.FakeSourceFactory;
import org.apache.seatunnel.connectors.seatunnel.fake.source.FakeSourceReader;
import org.apache.seatunnel.connectors.seatunnel.fake.source.FakeSourceSplit;
import org.apache.seatunnel.connectors.seatunnel.fake.source.FakeSourceSplitEnumerator;
import org.apache.seatunnel.connectors.seatunnel.fake.state.FakeSourceState;
import org.apache.seatunnel.engine.client.SeaTunnelClient;
import org.apache.seatunnel.engine.client.job.ClientJobProxy;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.YamlSeaTunnelConfigBuilder;
import org.apache.seatunnel.engine.common.config.server.CheckpointConfig;
import org.apache.seatunnel.engine.common.config.server.ServerConfigOptions.WorkerServerConfigOptions;
import org.apache.seatunnel.engine.common.config.server.SlotServiceConfig;
import org.apache.seatunnel.engine.common.config.server.ThreadShareMode;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.common.runtime.WorkerExecutionMode;
import org.apache.seatunnel.engine.e2e.jobisolation.CheckpointIsolationProbeLog;
import org.apache.seatunnel.engine.e2e.jobisolation.CheckpointIsolationProbeLog.Event;
import org.apache.seatunnel.engine.e2e.jobisolation.CheckpointIsolationProbeSinkFactory;
import org.apache.seatunnel.engine.server.CoordinatorService;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.TaskExecutionService;
import org.apache.seatunnel.engine.server.dag.physical.PhysicalVertex;
import org.apache.seatunnel.engine.server.dag.physical.SubPlan;
import org.apache.seatunnel.engine.server.exception.TaskGroupContextNotFoundException;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.master.JobMaster;
import org.apache.seatunnel.engine.server.master.ownership.OwnershipClaim;
import org.apache.seatunnel.engine.server.master.ownership.OwnershipStatus;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.task.operation.CancelTaskOperation;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;
import org.apache.seatunnel.resource.process.SeaTunnelProcessWorker;
import org.apache.seatunnel.resource.process.lease.JobProcessLease;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.AdditionalAnswers;
import org.mockito.Mockito;

import com.google.auto.service.AutoService;
import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import lombok.extern.slf4j.Slf4j;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.Serializable;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

/**
 * E2E regression guard for the checkpoint/lifecycle isolation between two jobs of the same Zeta
 * cluster.
 *
 * <p>Two streaming jobs (each with one source, one sink and one pipeline) share a single
 * master+worker cluster with a fixed slot budget. The sink of the <em>faulty</em> job is armed at
 * runtime to fail exactly one {@code snapshotState}, which is the ordinary task-side checkpoint
 * error the coordinator reports through {@code CheckpointErrorReportOperation}; the coordinator
 * fails that pipeline and the job restores it from its last completed checkpoint (the restored
 * writer is held inside {@code restoreWriter} for a fixed window). In process mode a separate
 * scenario kills the faulty job's executor after the first checkpoints. The neighbour must stay
 * healthy throughout both forms of recovery.
 *
 * <p>The test pins four properties that are only observable end to end:
 *
 * <ol>
 *   <li>The neighbour's checkpoint ids stay strictly consecutive. Checkpoint ids come from the
 *       per-(job, pipeline) id counter; an id consumed or released on behalf of the faulty job
 *       would leave a gap in the neighbour's sequence even though the neighbour looks healthy.
 *   <li>The neighbour keeps triggering checkpoints <em>while</em> the faulty job is parked inside
 *       its restore. A shared scheduler, a shared coordinator executor or a shared failure handler
 *       would quietly stop the neighbour's checkpoint stream - the job would still be {@code
 *       RUNNING} and its history would still look consistent, so nothing else catches it.
 *   <li>The neighbour's writer is never re-created (no {@code restoreWriter}) and never sees the
 *       injected failure, i.e. the checkpoint error stayed inside the job that produced it.
 *   <li>The faulty job recovers to {@code RUNNING} and checkpoints again, and cancelling it does
 *       not stop the neighbour's checkpoint stream either. Both jobs finish as {@code CANCELED}.
 * </ol>
 *
 * <p>Only {@code FakeSource} and a test-tree sink are used as fixtures; no transform, SQL,
 * connector or format behaviour is exercised, and no engine code is changed.
 */
@Slf4j
public class JobCheckpointIsolationIT {

    /**
     * Checkpoint period of both jobs; also the granularity used to bound the observation window.
     */
    private static final long CHECKPOINT_INTERVAL_MS = 1_000L;

    /**
     * The neighbour must keep checkpointing during the restore gate. The gate spans ten checkpoint
     * periods, so requiring three leaves a wide margin for slow CI runners while still failing
     * loudly when the neighbour's stream is coupled to the faulty job.
     */
    private static final int MIN_NEIGHBOUR_SNAPSHOTS_DURING_GATE = 3;

    private static final String FAULTY_CONF = "checkpoint-isolation/faulty_job.conf";
    private static final String NEIGHBOUR_CONF = "checkpoint-isolation/neighbour_job.conf";

    private static final Path PROBE_DIR = Paths.get("target", "checkpoint-job-isolation-probe");
    private static final Path FAULTY_PROBE = PROBE_DIR.resolve("faulty.events");
    private static final Path NEIGHBOUR_PROBE = PROBE_DIR.resolve("neighbour.events");
    private static final Path ARM_MARKER = PROBE_DIR.resolve("arm-faulty-checkpoint");

    private static final Path SPLIT_REQUESTS = PROBE_DIR.resolve("split-requests.events");
    private static final Path RESTORE_SPLITS = PROBE_DIR.resolve("restore-splits.events");
    private static final int RESTORE_HEAP_MB = 192;
    private static final int RESTORING_READERS = 33;
    private static final int CONCURRENT_READERS = 32;

    private static final long JOB_STATE_TIMEOUT_SECONDS = 120L;

    /** Matches the {@code writer=<id>} token the probe records in every event detail. */
    private static final Pattern WRITER_ID_PATTERN = Pattern.compile("writer=(\\d+)");

    /** A queued row must wait for a fresh grant even if its producer already held one. */
    @Test
    void queuedMultiTableWriteWaitsForRenewal(@TempDir Path dir) throws Exception {
        String cluster = "QueuedWrite-" + UUID.randomUUID();
        SeaTunnelConfig config = getSeaTunnelConfig(cluster);
        Path conf = dir.resolve("queued.conf");
        Files.writeString(
                conf,
                Files.readString(
                                Path.of(
                                        TestUtils.getResource(
                                                "checkpoint-isolation/worker_loss.conf")))
                        .replace("CheckpointIsolationProbe", "QueuedWriteProbe")
                        .replace("checkpoint.interval = 1000", "checkpoint.interval = 60000")
                        .replace("job.retry.times = 3", "job.retry.times = 0")
                        .replace(
                                "target/checkpoint-job-isolation-probe/neighbour.events",
                                dir.toAbsolutePath().toString().replace('\\', '/')));
        HazelcastInstanceImpl master = SeaTunnelServerStarter.createMasterHazelcastInstance(config);
        HazelcastInstanceImpl worker = null;
        try {
            worker = startProcessWorker(cluster);
            awaitClusterSize(master, 2);
            Common.setDeployMode(DeployMode.CLUSTER);
            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(TestUtils.getClusterName(cluster));
            try (SeaTunnelClient client = new SeaTunnelClient(clientConfig)) {
                ClientJobProxy job = submit(client, conf, "queued-write", config);
                try {
                    awaitJobStatus(job, JobStatus.RUNNING);
                    Awaitility.await()
                            .atMost(30, TimeUnit.SECONDS)
                            .until(
                                    () ->
                                            Files.exists(dir.resolve("queued"))
                                                    && Files.exists(dir.resolve("first")));
                    SeaTunnelServer server =
                            master.node.nodeEngine.getService(SeaTunnelServer.SERVICE_NAME);
                    pauseRenewals(server, job.getJobId(), dir);
                    Awaitility.await()
                            .atMost(6, TimeUnit.SECONDS)
                            .until(() -> Files.exists(dir.resolve("second")));
                    Assertions.assertEquals(
                            Files.readString(dir.resolve("first")),
                            Files.readString(dir.resolve("second")));
                    Assertions.assertNotEquals(
                            Long.toString(ProcessHandle.current().pid()),
                            Files.readString(dir.resolve("second")));
                    Assertions.assertEquals(JobStatus.RUNNING, job.getJobStatus());
                } finally {
                    Files.writeString(dir.resolve("release"), "");
                    cancelQuietly(job);
                }
            }
        } finally {
            if (worker != null) {
                worker.shutdown();
            }
            master.shutdown();
        }
    }

    /** Withhold only this job's renewals while the real ownership RPC and child IPC stay live. */
    private static void pauseRenewals(SeaTunnelServer server, long jobId, Path dir)
            throws Exception {
        CoordinatorService coordinator = server.getCoordinatorService();
        CoordinatorService restoring =
                Mockito.mock(CoordinatorService.class, AdditionalAnswers.delegatesTo(coordinator));
        CountDownLatch renewal = new CountDownLatch(1);
        Mockito.doAnswer(
                        call -> {
                            List<OwnershipClaim> claims = call.getArgument(2);
                            byte[] statuses =
                                    coordinator.checkTaskGroupOwnership(
                                            call.getArgument(0), call.getArgument(1), claims);
                            for (int i = 0; i < claims.size(); i++) {
                                if (claims.get(i).getLocation().getJobId() == jobId
                                        && statuses[i] == OwnershipStatus.OWNED) {
                                    statuses[i] = OwnershipStatus.RETRYABLE;
                                    renewal.countDown();
                                }
                            }
                            return statuses;
                        })
                .when(restoring)
                .checkTaskGroupOwnership(Mockito.any(), Mockito.any(), Mockito.anyList());
        ReflectionUtils.setField(server, SeaTunnelServer.class, "coordinatorService", restoring);
        try {
            Assertions.assertTrue(renewal.await(5, TimeUnit.SECONDS));
            TimeUnit.MILLISECONDS.sleep(JobProcessLease.writeMillis(15000L));
            Files.createFile(dir.resolve("release"));
            Awaitility.await()
                    .atMost(3, TimeUnit.SECONDS)
                    .until(() -> Files.exists(dir.resolve("returned")));
            Awaitility.await()
                    .during(600, TimeUnit.MILLISECONDS)
                    .atMost(2, TimeUnit.SECONDS)
                    .until(() -> !Files.exists(dir.resolve("second")));
        } finally {
            ReflectionUtils.setField(
                    server, SeaTunnelServer.class, "coordinatorService", coordinator);
        }
    }

    @AutoService(Factory.class)
    public static final class QueuedWriteProbeFactory extends CheckpointIsolationProbeSinkFactory {
        @Override
        public String factoryIdentifier() {
            return "QueuedWriteProbe";
        }

        @Override
        public TableSink createSink(TableSinkFactoryContext context) {
            String directory = context.getOptions().get(PROBE_FILE);
            return () -> new QueuedWriteProbe(directory);
        }
    }

    /** One real queue, instrumented at enqueue and at entry to the child writer. */
    private static final class QueuedWriteProbe
            implements SeaTunnelSink<SeaTunnelRow, MultiTableState, MultiTableCommitInfo, Void> {
        private final String directory;

        private QueuedWriteProbe(String directory) {
            this.directory = directory;
        }

        @Override
        public String getPluginName() {
            return "QueuedWriteProbe";
        }

        @Override
        public MultiTableSinkWriter createWriter(SinkWriter.Context context) {
            Path dir = Path.of(directory);
            SinkIdentifier id = SinkIdentifier.of("probe", 0);
            return new MultiTableSinkWriter(
                    Map.of(id, new PausedWriter(dir)), 1, Map.of(id, context)) {
                private int enqueued;

                @Override
                public void write(SeaTunnelRow row) throws IOException {
                    super.write(row);
                    if (++enqueued == 2) {
                        Files.createFile(dir.resolve("queued"));
                    }
                }
            };
        }
    }

    private static final class PausedWriter extends AbstractSinkWriter<SeaTunnelRow, Void>
            implements SupportMultiTableSinkWriter<Void> {
        private final Path dir;
        private int writes;

        private PausedWriter(Path dir) {
            this.dir = dir;
        }

        @Override
        public void write(SeaTunnelRow row) throws IOException {
            if (++writes == 1) {
                Files.writeString(
                        dir.resolve("first"), Long.toString(ProcessHandle.current().pid()));
                Awaitility.await()
                        .atMost(45, TimeUnit.SECONDS)
                        .until(() -> Files.exists(dir.resolve("release")));
                Files.createFile(dir.resolve("returned"));
            } else if (writes == 2) {
                Files.writeString(
                        dir.resolve("second"), Long.toString(ProcessHandle.current().pid()));
            }
        }

        @Override
        public void close() {}
    }

    /** A terminal report accepted before recovery must only release its original assignment. */
    @Test
    void delayedTaskReleaseCannotRevokeRestoredProcess() throws Exception {
        prepareProbeDirectory();
        String cluster = "DelayedTaskRelease-" + UUID.randomUUID();
        SeaTunnelConfig config = getSeaTunnelConfig(cluster);
        HazelcastInstanceImpl master = SeaTunnelServerStarter.createMasterHazelcastInstance(config);
        HazelcastInstanceImpl worker = null;
        SeaTunnelClient client = null;
        ClientJobProxy job = null;
        try {
            worker = startProcessWorker(cluster);
            awaitClusterSize(master, 2);
            Common.setDeployMode(DeployMode.CLUSTER);
            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(TestUtils.getClusterName(cluster));
            client = new SeaTunnelClient(clientConfig);
            job =
                    submit(
                            client,
                            "checkpoint-isolation/worker_loss.conf",
                            "delayed-release",
                            config);
            awaitJobStatus(job, JobStatus.RUNNING);
            awaitEventCount(NEIGHBOUR_PROBE, CheckpointIsolationProbeLog.SNAPSHOT, 3);
            SeaTunnelServer server =
                    master.node.nodeEngine.getService(SeaTunnelServer.SERVICE_NAME);
            SeaTunnelServer owner = worker.node.nodeEngine.getService(SeaTunnelServer.SERVICE_NAME);
            long jobId = job.getJobId();
            JobMaster jobMaster = server.getCoordinatorService().getJobMaster(jobId);
            SubPlan pipeline = jobMaster.getPhysicalPlan().getPipelineList().get(0);
            List<PhysicalVertex> tasks = pipeline.getPhysicalVertexList();
            PhysicalVertex task = tasks.get(0);
            TaskGroupLocation group = task.getTaskGroupLocation();
            SlotProfile original = jobMaster.getOwnedSlotProfiles(group);
            String key = PhysicalVertex.executionIdKey(group);
            Long execution = (Long) jobMaster.getRunningJobStateIMap().get(key);
            TaskExecutionState failure =
                    new TaskExecutionState(group, ExecutionState.FAILED, "trigger pipeline retry")
                            .withExecutionId(execution);
            // Delay only the return to JobMaster. The real vertex drives the entire retry.
            PhysicalVertex delayed =
                    Mockito.mock(PhysicalVertex.class, AdditionalAnswers.delegatesTo(task));
            Mockito.doAnswer(
                            call -> {
                                tasks.set(0, task);
                                Assertions.assertTrue(
                                        task.tryUpdateStateByExecutionService(failure));
                                awaitEventCount(
                                        NEIGHBOUR_PROBE, CheckpointIsolationProbeLog.RESTORED, 1);
                                Awaitility.await()
                                        .atMost(60, TimeUnit.SECONDS)
                                        .until(
                                                () ->
                                                        task.getExecutionState()
                                                                == ExecutionState.RUNNING);
                                return true;
                            })
                    .when(delayed)
                    .tryUpdateStateByExecutionService(failure);
            tasks.set(0, delayed);
            jobMaster.updateTaskExecutionState(failure);

            SlotProfile restored = jobMaster.getOwnedSlotProfiles(group);
            Assertions.assertNotEquals(original.getSequence(), restored.getSequence());
            Assertions.assertNotEquals(execution, jobMaster.getRunningJobStateIMap().get(key));
            Assertions.assertNotNull(owner.getSlotService().getSlotContext(restored));
            long pid = lastWriterPid(NEIGHBOUR_PROBE);
            long checkpoint = latestCompletedId(server, jobId);
            Awaitility.await()
                    .atMost(60, TimeUnit.SECONDS)
                    .until(() -> latestCompletedId(server, jobId) > checkpoint);
            Assertions.assertEquals(pid, lastWriterPid(NEIGHBOUR_PROBE));
            Assertions.assertEquals(1, pipeline.getPipelineRestoreNum());
            Assertions.assertEquals(JobStatus.RUNNING, job.getJobStatus());
            job.cancelJob();
            awaitJobStatus(job, JobStatus.CANCELED);
            job = null;
        } finally {
            cancelQuietly(job);
            if (client != null) {
                client.close();
            }
            if (worker != null) {
                worker.shutdown();
            }
            master.shutdown();
        }
    }

    /** A half-written checkpoint must never replace the last durable sink state on retry. */
    @Test
    public void repeatedChildLossDuringSnapshotRestoresOnlyCompletedState() throws Exception {
        prepareProbeDirectory();
        String cluster = "SnapshotLoss-" + UUID.randomUUID();
        SeaTunnelConfig config = getSeaTunnelConfig(cluster);
        HazelcastInstanceImpl master = SeaTunnelServerStarter.createMasterHazelcastInstance(config);
        HazelcastInstanceImpl worker = null;
        SeaTunnelClient client = null;
        ClientJobProxy job = null;
        try {
            worker = startProcessWorker(cluster);
            awaitClusterSize(master, 2);
            Common.setDeployMode(DeployMode.CLUSTER);
            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(TestUtils.getClusterName(cluster));
            client = new SeaTunnelClient(clientConfig);
            job = submit(client, "checkpoint-isolation/worker_loss.conf", "snapshot-loss", config);
            SeaTunnelServer server =
                    master.node.nodeEngine.getService(SeaTunnelServer.SERVICE_NAME);
            SeaTunnelServer owner = worker.node.nodeEngine.getService(SeaTunnelServer.SERVICE_NAME);
            awaitJobStatus(job, JobStatus.RUNNING);
            awaitEventCount(NEIGHBOUR_PROBE, CheckpointIsolationProbeLog.SNAPSHOT, 3);
            JobMaster jobMaster = server.getCoordinatorService().getJobMaster(job.getJobId());
            TaskGroupLocation group =
                    jobMaster
                            .getPhysicalPlan()
                            .getPipelineList()
                            .get(0)
                            .getPhysicalVertexList()
                            .get(0)
                            .getTaskGroupLocation();
            String executionKey = PhysicalVertex.executionIdKey(group);
            for (int attempt = 1; attempt <= 2; attempt++) {
                Long previous = (Long) jobMaster.getRunningJobStateIMap().get(executionKey);
                Assertions.assertNotNull(previous);
                CancelTaskOperation delayedCancel = new CancelTaskOperation(group, previous);
                Files.createFile(CheckpointIsolationProbeLog.pauseMarker(NEIGHBOUR_PROBE, attempt));
                awaitEventCount(NEIGHBOUR_PROBE, CheckpointIsolationProbeLog.PAUSED, attempt);
                List<Event> before = events(NEIGHBOUR_PROBE);
                Event paused = before.get(before.size() - 1);
                Assertions.assertTrue(paused.is(CheckpointIsolationProbeLog.PAUSED));
                Assertions.assertEquals(attempt, writerIdentity(paused));
                long completed =
                        server.getCheckpointService()
                                .getLatestCheckpoint(Long.toString(job.getJobId()))
                                .get(0)
                                .getCheckpointId();
                Assertions.assertTrue(completed < paused.getCheckpointId());
                int committedRows =
                        before.stream()
                                .filter(
                                        e ->
                                                e.is(CheckpointIsolationProbeLog.SNAPSHOT)
                                                        && writerIdentity(e)
                                                                == writerIdentity(paused)
                                                        && e.getCheckpointId() == completed)
                                .mapToInt(JobCheckpointIsolationIT::probeRows)
                                .findFirst()
                                .orElseThrow();
                Assertions.assertTrue(committedRows > 0);
                Assertions.assertTrue(probeRows(paused) > committedRows, paused.getDetail());

                // Only target the direct child that identified itself at the snapshot gate.
                Matcher pid = Pattern.compile("pid=(\\d+)").matcher(paused.getDetail());
                Assertions.assertTrue(pid.find());
                long childPid = Long.parseLong(pid.group(1));
                ProcessHandle child =
                        ProcessHandle.current()
                                .children()
                                .filter(p -> p.pid() == childPid)
                                .findFirst()
                                .orElseThrow();
                Assertions.assertTrue(child.destroyForcibly());
                child.onExit().get(15, TimeUnit.SECONDS);
                awaitEventCount(NEIGHBOUR_PROBE, CheckpointIsolationProbeLog.RESTORED, attempt);
                awaitJobStatus(job, JobStatus.RUNNING);
                // Deliver the previous JVM's cancellation after the same group has restarted.
                // The replacement must keep checkpointing and still accept the real job cancel.
                Long replacement = (Long) jobMaster.getRunningJobStateIMap().get(executionKey);
                Assertions.assertNotNull(replacement);
                Assertions.assertNotEquals(previous, replacement);
                NodeEngineUtil.sendOperationToMemberNode(
                                master.node.getNodeEngine(),
                                delayedCancel,
                                worker.getCluster().getLocalMember().getAddress())
                        .get(30, TimeUnit.SECONDS);
                long generation = attempt + 1L;
                Awaitility.await()
                        .atMost(60, TimeUnit.SECONDS)
                        .until(
                                () ->
                                        events(NEIGHBOUR_PROBE).stream()
                                                        .filter(
                                                                e ->
                                                                        e.is(
                                                                                        CheckpointIsolationProbeLog
                                                                                                .SNAPSHOT)
                                                                                && writerIdentity(e)
                                                                                        == generation
                                                                                && e
                                                                                                .getCheckpointId()
                                                                                        > completed
                                                                                && probeRows(e)
                                                                                        > committedRows)
                                                        .count()
                                                >= 2);
                List<Event> after = events(NEIGHBOUR_PROBE);
                Assertions.assertEquals(attempt, count(after, CheckpointIsolationProbeLog.RESTORE));
                Event restored =
                        after.stream()
                                .filter(
                                        e ->
                                                e.is(CheckpointIsolationProbeLog.RESTORE)
                                                        && writerIdentity(e) == generation)
                                .findFirst()
                                .orElseThrow();
                Assertions.assertEquals(committedRows, probeRows(restored));
                Assertions.assertEquals(generation, lastWriterId(after));
                Assertions.assertEquals(
                        replacement, jobMaster.getRunningJobStateIMap().get(executionKey));
                Assertions.assertEquals(
                        "1",
                        owner.getSlotService().getWorkerProfile().processSummary().get("reserved"));
            }
            job.cancelJob();
            awaitJobStatus(job, JobStatus.CANCELED);
            awaitWriterClose(NEIGHBOUR_PROBE, 3L);
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            "1",
                                            owner.getSlotService()
                                                    .getWorkerProfile()
                                                    .processSummary()
                                                    .get("available")));
        } finally {
            cancelQuietly(job);
            if (client != null) {
                client.close();
            }
            if (worker != null) {
                worker.shutdown();
            }
            master.shutdown();
        }
    }

    /** No resubmission. Only the second worker can own the restored writer. */
    @Test
    public void testWorkerLossRestoresJobProcess() throws Exception {
        verifyWorkerLoss(1, LargeState.NONE);
    }

    @Test
    public void largeCheckpointRestoresInJobProcess() throws Exception {
        verifyWorkerLoss(1, LargeState.WRITER);
    }

    @Test
    public void largeCheckpointRestoresInThreadMode() throws Exception {
        verifyWorkerLoss(0, LargeState.WRITER);
    }

    @Test
    public void largeReaderSplitRestoresInJobProcess() throws Exception {
        verifyWorkerLoss(1, LargeState.READER);
    }

    @Test
    public void largeReaderSplitRestoresInThreadMode() throws Exception {
        verifyWorkerLoss(0, LargeState.READER);
    }

    /** The assignment RPC must finish before its enclosing split request can return. */
    @Test
    public void concurrentSplitRequestsLeaveRoomForAssignments() throws Exception {
        verifyConcurrentReaderCancellation(ThreadShareMode.OFF);
    }

    @Test
    public void cancelConcurrentReadersOnCooperativeChildWorkers() throws Exception {
        verifyConcurrentReaderCancellation(ThreadShareMode.ALL);
    }

    private void verifyConcurrentReaderCancellation(ThreadShareMode mode) throws Exception {
        prepareProbeDirectory();
        Files.createFile(SPLIT_REQUESTS);
        String source =
                Files.readString(
                                Paths.get(
                                        TestUtils.getResource(
                                                "checkpoint-isolation/worker_loss.conf")))
                        .replace("FakeSource {", "LargeSplitProbe {")
                        .replace(
                                EnvCommonOptions.PARALLELISM.key() + " = 1",
                                EnvCommonOptions.PARALLELISM.key() + " = " + CONCURRENT_READERS)
                        .replace(
                                EnvCommonOptions.JOB_RETRY_TIMES.key() + " = 3",
                                EnvCommonOptions.JOB_RETRY_TIMES.key() + " = 0")
                        .replace(
                                EnvCommonOptions.CHECKPOINT_INTERVAL.key() + " = 1000",
                                EnvCommonOptions.CHECKPOINT_INTERVAL.key() + " = 5000");
        Path conf = Files.writeString(PROBE_DIR.resolve("split-requests.conf"), source);
        String cluster = "SplitRequests-" + UUID.randomUUID();
        SeaTunnelConfig config = getSeaTunnelConfig(cluster);
        SeaTunnelConfig workerConfig = getSeaTunnelConfig(cluster);
        workerConfig.getEngineConfig().setWorkerResourceManager(WorkerExecutionMode.PROCESS);
        workerConfig.getEngineConfig().setJobProcessLimit(1);
        workerConfig.getEngineConfig().setTaskExecutionThreadShareMode(mode);
        // Exercise periodic IPC and the final handoff during concurrent reader cancellation.
        workerConfig.getEngineConfig().setJobMetricsBackupInterval(1);
        workerConfig.getEngineConfig().getSlotServiceConfig().setSlotNum(CONCURRENT_READERS + 2);
        HazelcastInstanceImpl master = SeaTunnelServerStarter.createMasterHazelcastInstance(config);
        HazelcastInstanceImpl worker = null;
        SeaTunnelClient client = null;
        ClientJobProxy job = null;
        try {
            worker = SeaTunnelServerStarter.createWorkerHazelcastInstance(workerConfig);
            awaitClusterSize(master, 2);
            Common.setDeployMode(DeployMode.CLUSTER);
            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(TestUtils.getClusterName(cluster));
            client = new SeaTunnelClient(clientConfig);
            job = submit(client, conf, "split-requests", config);
            ClientJobProxy running = job;
            SeaTunnelServer server =
                    master.node.nodeEngine.getService(SeaTunnelServer.SERVICE_NAME);
            Awaitility.await()
                    .atMost(JOB_STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .until(
                            () -> {
                                if (running.getJobStatus().isEndState()) {
                                    return true;
                                }
                                if (count(events(SPLIT_REQUESTS), "RETURNED")
                                        != CONCURRENT_READERS) {
                                    return false;
                                }
                                List<Event> snapshots = events(NEIGHBOUR_PROBE);
                                return allReadersCheckpointed(
                                        snapshots, latestCompletedId(server, running.getJobId()));
                            });
            List<Event> observed = events(SPLIT_REQUESTS);
            Assertions.assertEquals(JobStatus.RUNNING, job.getJobStatus(), observed.toString());
            Assertions.assertEquals(
                    IntStream.range(0, CONCURRENT_READERS).boxed().collect(Collectors.toList()),
                    observed.stream()
                            .filter(e -> e.is("RETURNED"))
                            .map(e -> Integer.parseInt(e.getDetail()))
                            .sorted()
                            .collect(Collectors.toList()));
            job.cancelJob();
            awaitJobStatus(job, JobStatus.CANCELED);
            // Each reader checkpointed one row. Cancellation must retain all final counters.
            JobMetrics history =
                    server.getCoordinatorService()
                            .getJobHistoryService()
                            .getJobMetrics(job.getJobId());
            Assertions.assertEquals(
                    CONCURRENT_READERS,
                    history.get(MetricNames.SOURCE_RECEIVED_COUNT).stream()
                            .mapToLong(metric -> ((Number) metric.value()).longValue())
                            .sum());
        } finally {
            cancelQuietly(job);
            if (client != null) {
                client.close();
            }
            if (worker != null) {
                worker.shutdown();
            }
            master.shutdown();
        }
    }

    private static long latestCompletedId(SeaTunnelServer server, long jobId) {
        return java.util.Optional.ofNullable(
                        server.getEngineContext()
                                .getStateStores()
                                .auxiliary()
                                .checkpointOverviewStateStore()
                                .get(jobId))
                .map(overview -> overview.getPipelines().get(1))
                .map(pipeline -> pipeline.getLatestCompleted())
                .map(completed -> completed.getCheckpointId())
                .orElse(-1L);
    }

    private static boolean allReadersCheckpointed(List<Event> snapshots, long checkpointId) {
        return snapshots.stream()
                        .filter(e -> e.is(CheckpointIsolationProbeLog.SNAPSHOT))
                        .filter(e -> e.getCheckpointId() == checkpointId && probeRows(e) == 1)
                        .mapToLong(JobCheckpointIsolationIT::writerIdentity)
                        .distinct()
                        .count()
                == CONCURRENT_READERS;
    }

    @Test
    public void parallelReadersRestoreWhileEnumeratorOpens() throws Exception {
        verifyWorkerLoss(1, LargeState.PARALLEL_READERS);
    }

    @Test
    public void parallelReadersRestoreInThreadMode() throws Exception {
        verifyWorkerLoss(0, LargeState.PARALLEL_READERS);
    }

    private enum LargeState {
        NONE,
        WRITER,
        READER,
        PARALLEL_READERS
    }

    private void verifyWorkerLoss(int processLimit, LargeState largeState) throws Exception {
        prepareProbeDirectory();
        Path sourceConfig =
                Paths.get(TestUtils.getResource("checkpoint-isolation/worker_loss.conf"));
        boolean parallel = largeState == LargeState.PARALLEL_READERS;
        if (parallel) {
            Files.createFile(RESTORE_SPLITS);
            Files.createFile(PROBE_DIR.resolve("driver-" + ProcessHandle.current().pid()));
            String config =
                    Files.readString(sourceConfig)
                            .replace("FakeSource {", "LargeSplitProbe {")
                            .replace(
                                    EnvCommonOptions.PARALLELISM.key() + " = 1",
                                    EnvCommonOptions.PARALLELISM.key() + " = " + RESTORING_READERS)
                            .replace(
                                    "env {",
                                    "env {\n  "
                                            + EnvCommonOptions.JOB_PROCESS_HEAP_MB.key()
                                            + " = "
                                            + RESTORE_HEAP_MB)
                            .replace(
                                    EnvCommonOptions.JOB_RETRY_TIMES.key() + " = 3",
                                    EnvCommonOptions.JOB_RETRY_TIMES.key() + " = 1")
                            .replace(
                                    EnvCommonOptions.CHECKPOINT_INTERVAL.key() + " = 1000",
                                    EnvCommonOptions.CHECKPOINT_INTERVAL.key() + " = 5000");
            sourceConfig = Files.writeString(PROBE_DIR.resolve("restore-splits.conf"), config);
        } else if (largeState == LargeState.WRITER) {
            Files.createFile(CheckpointIsolationProbeLog.largeStateMarker(NEIGHBOUR_PROBE));
        } else if (largeState == LargeState.READER) {
            String config =
                    Files.readString(sourceConfig).replace("FakeSource {", "LargeSplitProbe {");
            sourceConfig = Files.writeString(PROBE_DIR.resolve("large-split.conf"), config);
        }
        String cluster = "WorkerLoss-" + UUID.randomUUID();
        SeaTunnelConfig config = getSeaTunnelConfig(cluster);
        HazelcastInstanceImpl master = SeaTunnelServerStarter.createMasterHazelcastInstance(config);
        HazelcastInstanceImpl original = null;
        HazelcastInstanceImpl replacement = null;
        SeaTunnelClient client = null;
        ClientJobProxy job = null;
        try {
            // Start the parallel case in thread mode to isolate IPC pressure to recovery.
            int originalLimit = parallel ? 0 : processLimit;
            original = startWorker(cluster, originalLimit, parallel);
            awaitClusterSize(master, 2);
            Common.setDeployMode(DeployMode.CLUSTER);
            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(TestUtils.getClusterName(cluster));
            client = new SeaTunnelClient(clientConfig);
            job = submit(client, sourceConfig, "worker-loss", config);
            awaitJobStatus(job, JobStatus.RUNNING);
            int expectedSnapshots = parallel ? 3 * RESTORING_READERS : 3;
            awaitEventCount(
                    NEIGHBOUR_PROBE, CheckpointIsolationProbeLog.SNAPSHOT, expectedSnapshots);

            replacement = startWorker(cluster, processLimit, parallel);
            awaitClusterSize(master, 3);
            awaitTwoWorkers(master);
            SeaTunnelServer server =
                    master.node.nodeEngine.getService(SeaTunnelServer.SERVICE_NAME);
            // Stop one writer before its ACK. The previous checkpoint is now durable and
            // no later file can be published while we capture the recovery baseline.
            Path pause = CheckpointIsolationProbeLog.pauseMarker(NEIGHBOUR_PROBE, 1);
            Files.createFile(pause);
            awaitEventCount(NEIGHBOUR_PROBE, CheckpointIsolationProbeLog.PAUSED, 1);
            long checkpointId =
                    server.getCheckpointService()
                            .getLatestCheckpoint(Long.toString(job.getJobId()))
                            .get(0)
                            .getCheckpointId();
            Files.delete(pause);
            original.getLifecycleService().terminate();
            awaitClusterSize(master, 2);
            if (parallel) {
                awaitEventCount(RESTORE_SPLITS, "HEAP", 1);
                CheckpointIsolationProbeLog.append(RESTORE_SPLITS, "RELEASE", checkpointId, "open");
                verifyReturnedSplits(job, server, checkpointId, processLimit);
            } else {
                verifyRestoredState(job, largeState, checkpointId);
                if (processLimit > 0 && largeState != LargeState.NONE) {
                    // A local snapshot alone does not prove the replacement can send a large ACK
                    // back across the pipe and finish another checkpoint after recovery.
                    long jobId = job.getJobId();
                    Awaitility.await()
                            .atMost(JOB_STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                            .until(() -> latestCompletedId(server, jobId) > checkpointId);
                    Assertions.assertEquals(
                            1, count(events(NEIGHBOUR_PROBE), CheckpointIsolationProbeLog.RESTORE));
                }
            }
            // Check the replacement worker, not just the master's view of cancellation.
            SeaTunnelServer replacementServer =
                    replacement.node.nodeEngine.getService(SeaTunnelServer.SERVICE_NAME);
            TaskExecutionService tasks = replacementServer.getTaskExecutionService();
            List<TaskGroupLocation> groups = new ArrayList<>();
            for (SubPlan pipeline :
                    server.getCoordinatorService()
                            .getJobMaster(job.getJobId())
                            .getPhysicalPlan()
                            .getPipelineList()) {
                pipeline.getCoordinatorVertexList()
                        .forEach(v -> groups.add(v.getTaskGroupLocation()));
                pipeline.getPhysicalVertexList().forEach(v -> groups.add(v.getTaskGroupLocation()));
            }
            Assertions.assertFalse(groups.isEmpty());
            Assertions.assertTrue(groups.stream().allMatch(tasks::isGroupActive));
            job.cancelJob();
            awaitJobStatus(job, JobStatus.CANCELED);
            if (processLimit == 0) {
                for (TaskGroupLocation group : groups) {
                    Assertions.assertThrows(
                            TaskGroupContextNotFoundException.class,
                            () -> tasks.getActiveExecutionContext(group));
                }
            } else {
                Assertions.assertTrue(groups.stream().noneMatch(tasks::isGroupActive));
                // The terminal RPC can still be in flight when the client observes CANCELED.
                Awaitility.await()
                        .atMost(JOB_STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                        .untilAsserted(
                                () -> {
                                    for (TaskGroupLocation group : groups) {
                                        Assertions.assertEquals(
                                                Boolean.FALSE, tasks.probeTaskGroup(group));
                                    }
                                    Assertions.assertEquals(
                                            "0",
                                            replacementServer
                                                    .getSlotService()
                                                    .getWorkerProfile()
                                                    .processSummary()
                                                    .get("reserved"));
                                });
            }
        } finally {
            cancelQuietly(job);
            if (client != null) {
                client.close();
            }
            if (original != null && original.getLifecycleService().isRunning()) {
                original.shutdown();
            }
            if (replacement != null) {
                replacement.shutdown();
            }
            master.shutdown();
        }
    }

    private void verifyReturnedSplits(
            ClientJobProxy job, SeaTunnelServer server, long checkpointId, int processLimit)
            throws Exception {
        // Read the coordinator's completed ID. A storage directory scan can encounter a
        // partially written local file before its checkpoint commits.
        Awaitility.await()
                .atMost(JOB_STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .until(
                        () ->
                                job.getJobStatus().isEndState()
                                        || latestCompletedId(server, job.getJobId())
                                                > checkpointId);
        Assertions.assertEquals(JobStatus.RUNNING, job.getJobStatus());
        // Returning splits alone does not prove that the replacement received the start burst.
        Assertions.assertEquals(
                RESTORING_READERS,
                count(events(NEIGHBOUR_PROBE), CheckpointIsolationProbeLog.RESTORED));
        if (processLimit > 0) {
            // The replacement has one restore permit. Every writer must return before
            // another writer enters, even when all 33 data tasks are deployed together.
            int restoring = 0;
            for (Event event : events(NEIGHBOUR_PROBE)) {
                if (event.is(CheckpointIsolationProbeLog.RESTORE)) {
                    Assertions.assertEquals(1, ++restoring, event::toString);
                } else if (event.is(CheckpointIsolationProbeLog.RESTORED)) {
                    Assertions.assertEquals(0, --restoring, event::toString);
                }
            }
            Assertions.assertEquals(0, restoring);
        }
        Assertions.assertTrue(snapshotsAfterLast(NEIGHBOUR_PROBE) >= RESTORING_READERS);
        String heap =
                events(RESTORE_SPLITS).stream()
                        .filter(e -> e.is("HEAP"))
                        .findFirst()
                        .orElseThrow()
                        .getDetail();
        String expectedHeap = processLimit == 0 ? "thread" : "-Xmx" + RESTORE_HEAP_MB + "m";
        Assertions.assertEquals(expectedHeap, heap);
        Assertions.assertEquals(
                IntStream.range(0, RESTORING_READERS).boxed().collect(Collectors.toList()),
                events(RESTORE_SPLITS).stream()
                        .filter(e -> e.is("RETURNED"))
                        .map(e -> Integer.parseInt(e.getDetail()))
                        .sorted()
                        .collect(Collectors.toList()));
    }

    private void verifyRestoredState(ClientJobProxy job, LargeState largeState, long checkpointId)
            throws Exception {
        awaitEventCount(NEIGHBOUR_PROBE, CheckpointIsolationProbeLog.RESTORED, 1);
        awaitJobStatus(job, JobStatus.RUNNING);
        Awaitility.await()
                .atMost(JOB_STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .until(() -> snapshotsAfterLast(NEIGHBOUR_PROBE) >= 2);

        List<Event> observed = events(NEIGHBOUR_PROBE);
        Assertions.assertEquals(1, count(observed, CheckpointIsolationProbeLog.RESTORE));
        if (largeState == LargeState.READER) {
            Assertions.assertEquals(
                    List.of(checkpointId),
                    observed.stream()
                            .filter(event -> event.is("SPLIT_REASSIGNED"))
                            .map(Event::getCheckpointId)
                            .collect(Collectors.toList()),
                    observed.toString());
        }
        Event checkpoint =
                observed.stream()
                        .filter(
                                event ->
                                        event.is(CheckpointIsolationProbeLog.SNAPSHOT)
                                                && event.getCheckpointId() == checkpointId)
                        .findFirst()
                        .orElseThrow();
        Event restored =
                observed.stream()
                        .filter(event -> event.is(CheckpointIsolationProbeLog.RESTORE))
                        .findFirst()
                        .orElseThrow();
        int rows = probeRows(checkpoint);
        Assertions.assertTrue(rows > 0, checkpoint.getDetail());
        Assertions.assertEquals(rows, probeRows(restored));
        Assertions.assertTrue(
                observed.stream()
                        .filter(
                                event ->
                                        event.is(CheckpointIsolationProbeLog.SNAPSHOT)
                                                && event.getTimestamp() > restored.getTimestamp()
                                                && event.getCheckpointId() > checkpointId)
                        .anyMatch(event -> probeRows(event) > rows),
                observed.toString());
    }

    /** Keep the initial assignment small. Only a reader snapshot creates a large split. */
    @AutoService(Factory.class)
    public static final class LargeSplitSourceFactory extends FakeSourceFactory {
        @Override
        public String factoryIdentifier() {
            return "LargeSplitProbe";
        }

        @Override
        public Class<? extends SeaTunnelSource> getSourceClass() {
            return LargeSplitSource.class;
        }

        @Override
        @SuppressWarnings("unchecked")
        public <T, S extends SourceSplit, C extends Serializable> TableSource<T, S, C> createSource(
                TableSourceFactoryContext context) {
            return () -> (SeaTunnelSource<T, S, C>) new LargeSplitSource(context.getOptions());
        }
    }

    private static final class CheckpointSplit extends FakeSourceSplit {
        private final long checkpointId;

        CheckpointSplit(FakeSourceSplit split, long checkpointId) {
            super(split.getTableId(), split.getSplitId(), split.getRowNum());
            this.checkpointId = checkpointId;
        }
    }

    private static final class LargeSplitSource extends FakeSource {
        // Restore a non-aligned split and verify the checkpoint ID at the very end of its payload.
        private final int stateBytes =
                Files.exists(RESTORE_SPLITS) ? 2 * 1024 * 1024 : 40 * 1024 * 1024 + 1;
        private final MultipleTableFakeSourceConfig config;

        LargeSplitSource(ReadonlyConfig options) {
            super(options);
            this.config = new MultipleTableFakeSourceConfig(options);
        }

        @Override
        public SourceSplitEnumerator<FakeSourceSplit, FakeSourceState> createEnumerator(
                SourceSplitEnumerator.Context<FakeSourceSplit> context) {
            if (!Files.exists(SPLIT_REQUESTS)) {
                return super.createEnumerator(context);
            }
            String table = getProducedCatalogTables().get(0).getTableId().toTablePath().toString();
            return new FakeSourceSplitEnumerator(context, config, Set.of()) {
                private boolean first = true;

                @Override
                public void run() {
                    // Serve only requests from pollNext, with no unsolicited initial splits.
                }

                @Override
                public synchronized void handleSplitRequest(int reader) {
                    if (first) {
                        first = false;
                        // Simulate slow table chunk discovery. Count readers BEFORE IPC admission,
                        // so a bounded request window can still make progress.
                        awaitEventCount(SPLIT_REQUESTS, "REQUESTING", CONCURRENT_READERS);
                        try {
                            Thread.sleep(1000);
                        } catch (InterruptedException interrupted) {
                            Thread.currentThread().interrupt();
                            throw new IllegalStateException(interrupted);
                        }
                    }
                    context.assignSplit(reader, new FakeSourceSplit(table, reader, 1));
                }
            };
        }

        @Override
        public SourceSplitEnumerator<FakeSourceSplit, FakeSourceState> restoreEnumerator(
                SourceSplitEnumerator.Context<FakeSourceSplit> context, FakeSourceState state) {
            if (!Files.exists(RESTORE_SPLITS)) {
                return super.restoreEnumerator(context, state);
            }
            return new FakeSourceSplitEnumerator(context, config, state.getAssignedSplits()) {
                @Override
                public void open() {
                    String heap =
                            java.lang.management.ManagementFactory.getRuntimeMXBean()
                                    .getInputArguments().stream()
                                    .filter(arg -> arg.startsWith("-Xmx"))
                                    .findFirst()
                                    .orElse("unset");
                    if (Files.exists(
                            PROBE_DIR.resolve("driver-" + ProcessHandle.current().pid()))) {
                        heap = "thread";
                    }
                    CheckpointIsolationProbeLog.append(RESTORE_SPLITS, "HEAP", -1, heap);
                    awaitEventCount(RESTORE_SPLITS, "RELEASE", 1);
                }

                @Override
                public void addSplitsBack(List<FakeSourceSplit> splits, int reader) {
                    if (splits.isEmpty()) {
                        throw new IllegalStateException("No pending splits for reader " + reader);
                    }
                    super.addSplitsBack(splits, reader);
                    CheckpointIsolationProbeLog.append(
                            RESTORE_SPLITS, "RETURNED", -1, Integer.toString(reader));
                }
            };
        }

        @Override
        public SourceReader<SeaTunnelRow, FakeSourceSplit> createReader(
                SourceReader.Context readerContext) {
            if (Files.exists(SPLIT_REQUESTS)) {
                return new FakeSourceReader(readerContext, config, "split-requests") {
                    private boolean requested;
                    private volatile boolean assigned;

                    @Override
                    public void pollNext(Collector<SeaTunnelRow> output)
                            throws InterruptedException {
                        if (!requested) {
                            requested = true;
                            String index = Integer.toString(readerContext.getIndexOfSubtask());
                            CheckpointIsolationProbeLog.append(
                                    SPLIT_REQUESTS, "REQUESTING", -1, index);
                            readerContext.sendSplitRequest();
                            if (!assigned) {
                                throw new IllegalStateException(
                                        "Missing nested assignment for " + index);
                            }
                            CheckpointIsolationProbeLog.append(
                                    SPLIT_REQUESTS, "RETURNED", -1, index);
                            super.pollNext(output);
                        }
                    }

                    @Override
                    public void addSplits(List<FakeSourceSplit> splits) {
                        if (assigned
                                || splits.size() != 1
                                || splits.get(0).getSplitId()
                                        != readerContext.getIndexOfSubtask()) {
                            throw new IllegalStateException(
                                    "Unexpected split assignment " + splits);
                        }
                        super.addSplits(splits);
                        assigned = true;
                    }
                };
            }
            return new FakeSourceReader(readerContext, config, "large-split") {
                @Override
                public List<FakeSourceSplit> snapshotState(long checkpointId) throws Exception {
                    List<FakeSourceSplit> splits = super.snapshotState(checkpointId);
                    if (!splits.isEmpty()) {
                        splits.set(0, new CheckpointSplit(splits.get(0), checkpointId));
                    }
                    return splits;
                }

                @Override
                public void addSplits(List<FakeSourceSplit> splits) {
                    List<FakeSourceSplit> pending = new ArrayList<>(splits);
                    for (int i = 0; i < pending.size(); i++) {
                        FakeSourceSplit split = pending.get(i);
                        if (split instanceof CheckpointSplit) {
                            CheckpointIsolationProbeLog.append(
                                    NEIGHBOUR_PROBE,
                                    "SPLIT_REASSIGNED",
                                    ((CheckpointSplit) split).checkpointId,
                                    split.splitId());
                            // The enumerator can reorder splits. Avoid padding a second split
                            // if the restored one is still queued at the next checkpoint.
                            pending.set(
                                    i,
                                    new FakeSourceSplit(
                                            split.getTableId(),
                                            split.getSplitId(),
                                            split.getRowNum()));
                        }
                    }
                    super.addSplits(pending);
                }
            };
        }

        /**
         * Both the enumerator and the reader must receive the complete split, including its tail.
         */
        @Override
        public Serializer<FakeSourceSplit> getSplitSerializer() {
            return new DefaultSerializer<FakeSourceSplit>() {
                @Override
                public byte[] serialize(FakeSourceSplit split) throws IOException {
                    byte[] bytes = super.serialize(split);
                    if (split instanceof CheckpointSplit) {
                        bytes = Arrays.copyOf(bytes, stateBytes);
                        ByteBuffer.wrap(bytes)
                                .putLong(
                                        stateBytes - Long.BYTES,
                                        ((CheckpointSplit) split).checkpointId);
                    }
                    return bytes;
                }

                @Override
                public FakeSourceSplit deserialize(byte[] bytes) throws IOException {
                    FakeSourceSplit split = super.deserialize(bytes);
                    if (split instanceof CheckpointSplit
                            && (bytes.length != stateBytes
                                    || ByteBuffer.wrap(bytes).getLong(stateBytes - Long.BYTES)
                                            != ((CheckpointSplit) split).checkpointId)) {
                        throw new IOException("Incomplete reader split " + split.splitId());
                    }
                    return split;
                }
            };
        }
    }

    private static int probeRows(Event event) {
        Matcher rows = Pattern.compile(" rows=([0-9]+)$").matcher(event.getDetail());
        Assertions.assertTrue(rows.find(), event.getDetail());
        return Integer.parseInt(rows.group(1));
    }

    private static HazelcastInstanceImpl startProcessWorker(String cluster) {
        return startWorker(cluster, 1);
    }

    private static HazelcastInstanceImpl startWorker(String cluster, int processLimit) {
        return startWorker(cluster, processLimit, false);
    }

    private static HazelcastInstanceImpl startWorker(
            String cluster, int processLimit, boolean parallel) {
        SeaTunnelConfig worker = getSeaTunnelConfig(cluster);
        if (parallel) {
            worker.getEngineConfig().getSlotServiceConfig().setSlotNum(RESTORING_READERS + 2);
        }
        if (processLimit > 0) {
            worker.getEngineConfig().setWorkerResourceManager(WorkerExecutionMode.PROCESS);
            worker.getEngineConfig().setJobProcessLimit(processLimit);
            if (parallel) {
                // A 192 MiB child normally fits two restores. Give checkpoint frames more of
                // the IPC budget so eight maximum frames no longer fit and only one can restore.
                worker.getEngineConfig().getJobProcessIpcConfig().setControlInflightMb(16);
            }
        }
        return SeaTunnelServerStarter.createWorkerHazelcastInstance(worker);
    }

    private static void awaitTwoWorkers(HazelcastInstanceImpl node) {
        // Membership precedes the slot-service heartbeat. Wait for both slot pools.
        SeaTunnelServer master = node.node.nodeEngine.getService(SeaTunnelServer.SERVICE_NAME);
        Awaitility.await()
                .atMost(60, TimeUnit.SECONDS)
                .until(
                        () ->
                                master.getCoordinatorService()
                                                .getResourceManager()
                                                .getRegisterWorker()
                                                .size()
                                        == 2);
    }

    private enum Fault {
        CHECKPOINT_FAILURE,
        EXECUTOR_EXIT
    }

    @Test
    public void testCheckpointErrorInOneJobDoesNotPerturbAnotherJob() throws Exception {
        runIsolation(
                WorkerExecutionMode.STANDALONE,
                Fault.CHECKPOINT_FAILURE,
                ThreadShareMode.OFF,
                false);
    }

    @Test
    public void taskExecutorsIsolateJobsWithoutJoiningTheCluster() throws Exception {
        runIsolation(
                WorkerExecutionMode.PROCESS, Fault.CHECKPOINT_FAILURE, ThreadShareMode.ALL, false);
    }

    /** Four task groups occupy a 1+3 slot layout so one job must cross the worker boundary. */
    @Test
    public void testCheckpointIsolationWithJobProcesses() throws Exception {
        runIsolation(
                WorkerExecutionMode.PROCESS, Fault.CHECKPOINT_FAILURE, ThreadShareMode.OFF, true);
    }

    @Test
    public void cooperativeWriterClosesBeforeRestoreInJobProcess() throws Exception {
        runIsolation(
                WorkerExecutionMode.PROCESS, Fault.CHECKPOINT_FAILURE, ThreadShareMode.ALL, true);
    }

    /** Exercises the process watch without a graceful shutdown or a task-side error report. */
    @Test
    public void unexpectedExecutorExitRestoresOnlyTheAffectedJob() throws Exception {
        runIsolation(WorkerExecutionMode.PROCESS, Fault.EXECUTOR_EXIT, ThreadShareMode.OFF, false);
    }

    private void runIsolation(
            WorkerExecutionMode type, Fault fault, ThreadShareMode mode, boolean splitWorkers)
            throws Exception {
        int memberCount = splitWorkers ? 3 : 2;
        prepareProbeDirectory();

        String testClusterName = "JobCheckpointIsolationIT-" + UUID.randomUUID();
        HazelcastInstanceImpl masterNode = null;
        HazelcastInstanceImpl workerNode = null;
        HazelcastInstanceImpl secondWorker = null;
        SeaTunnelClient engineClient = null;
        ClientJobProxy faultyJob = null;
        ClientJobProxy neighbourJob = null;

        try {
            SeaTunnelConfig masterConfig = getSeaTunnelConfig(testClusterName);
            SeaTunnelConfig workerConfig =
                    type == WorkerExecutionMode.PROCESS
                            ? getSeaTunnelConfig(testClusterName)
                            : threadWorkerConfig(testClusterName);
            if (type == WorkerExecutionMode.PROCESS) {
                // A shared cluster configuration must not turn a master into a process worker.
                masterConfig
                        .getEngineConfig()
                        .setWorkerResourceManager(WorkerExecutionMode.PROCESS);
                workerConfig
                        .getEngineConfig()
                        .setWorkerResourceManager(WorkerExecutionMode.PROCESS);
                workerConfig.getEngineConfig().setJobProcessLimit(2);
                workerConfig.getEngineConfig().setTaskExecutionThreadShareMode(mode);
            }
            masterNode = SeaTunnelServerStarter.createMasterHazelcastInstance(masterConfig);
            if (splitWorkers) {
                workerConfig.getEngineConfig().getSlotServiceConfig().setSlotNum(1);
                SeaTunnelConfig other = getSeaTunnelConfig(testClusterName);
                other.getEngineConfig().getSlotServiceConfig().setSlotNum(3);
                other.getEngineConfig().setWorkerResourceManager(WorkerExecutionMode.PROCESS);
                other.getEngineConfig().setJobProcessLimit(2);
                other.getEngineConfig().setTaskExecutionThreadShareMode(mode);
                workerConfig
                        .getHazelcastConfig()
                        .setProperty("hazelcast.operation.generic.thread.count", "2");
                other.getHazelcastConfig()
                        .setProperty("hazelcast.operation.generic.thread.count", "2");
                secondWorker = SeaTunnelServerStarter.createWorkerHazelcastInstance(other);
            }
            workerNode = SeaTunnelServerStarter.createWorkerHazelcastInstance(workerConfig);
            awaitClusterSize(masterNode, memberCount);
            if (splitWorkers) {
                awaitTwoWorkers(masterNode);
            }

            SeaTunnelServer master =
                    masterNode.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
            SeaTunnelServer worker =
                    workerNode.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
            Assertions.assertEquals(SeaTunnelServer.class, master.getClass());
            Assertions.assertNull(master.getSlotService());
            if (type == WorkerExecutionMode.PROCESS) {
                Assertions.assertEquals(SeaTunnelProcessWorker.class, worker.getClass());
            } else {
                Assertions.assertEquals(SeaTunnelServer.class, worker.getClass());
            }

            Common.setDeployMode(DeployMode.CLUSTER);
            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(TestUtils.getClusterName(testClusterName));
            engineClient = new SeaTunnelClient(clientConfig);

            faultyJob =
                    submit(
                            engineClient,
                            FAULTY_CONF,
                            "job-checkpoint-isolation-faulty",
                            masterConfig);
            neighbourJob =
                    submit(
                            engineClient,
                            NEIGHBOUR_CONF,
                            "job-checkpoint-isolation-neighbour",
                            masterConfig);

            // Both jobs must be healthy and already checkpointing before the fault is armed.
            awaitJobStatus(faultyJob, JobStatus.RUNNING);
            awaitJobStatus(neighbourJob, JobStatus.RUNNING);
            awaitEventCount(FAULTY_PROBE, CheckpointIsolationProbeLog.SNAPSHOT, 2);
            awaitEventCount(NEIGHBOUR_PROBE, CheckpointIsolationProbeLog.SNAPSHOT, 2);

            long faultyPid = lastWriterPid(FAULTY_PROBE);
            long neighbourPid = lastWriterPid(NEIGHBOUR_PROBE);
            if (type == WorkerExecutionMode.PROCESS) {
                assertWriterHeap(FAULTY_PROBE, 256);
                assertWriterHeap(
                        NEIGHBOUR_PROBE, workerConfig.getEngineConfig().getJobProcessHeapMb());
                Assertions.assertNotEquals(faultyPid, neighbourPid);
                Assertions.assertNotEquals(ProcessHandle.current().pid(), faultyPid);
                Assertions.assertNotEquals(ProcessHandle.current().pid(), neighbourPid);
                Assertions.assertEquals(memberCount, masterNode.getCluster().getMembers().size());
            } else {
                Assertions.assertEquals(ProcessHandle.current().pid(), faultyPid);
                Assertions.assertEquals(faultyPid, neighbourPid);
            }

            if (fault == Fault.EXECUTOR_EXIT) {
                // Only terminate the child that wrote this test's probe and belongs to this JVM.
                ProcessHandle executor = ProcessHandle.of(faultyPid).orElseThrow();
                Assertions.assertEquals(ProcessHandle.current(), executor.parent().orElseThrow());
                Assertions.assertTrue(executor.destroyForcibly());
                executor.onExit().get(15, TimeUnit.SECONDS);
            } else {
                Files.createFile(ARM_MARKER);
                log.info("armed the injected checkpoint failure of the faulty job");
                awaitEventCount(FAULTY_PROBE, CheckpointIsolationProbeLog.FAIL, 1);
            }
            awaitEventCount(FAULTY_PROBE, CheckpointIsolationProbeLog.RESTORE, 1);
            long restoreGateStart =
                    firstTimestamp(FAULTY_PROBE, CheckpointIsolationProbeLog.RESTORE);

            // The restored writer leaves the gate only once the pipeline restore finished; from
            // here on the faulty job must be able to checkpoint again.
            awaitEventCount(FAULTY_PROBE, CheckpointIsolationProbeLog.RESTORED, 1);
            long restoreGateEnd =
                    firstTimestamp(FAULTY_PROBE, CheckpointIsolationProbeLog.RESTORED);
            ClientJobProxy faultyJobRef = faultyJob;
            Awaitility.await()
                    .atMost(JOB_STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(200, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(
                                        JobStatus.RUNNING,
                                        faultyJobRef.getJobStatus(),
                                        "the faulty job did not recover after " + fault);
                                Assertions.assertTrue(
                                        snapshotsAfterLast(FAULTY_PROBE) >= 2,
                                        "the restored faulty job did not resume checkpointing");
                            });

            List<Event> faultyEvents = events(FAULTY_PROBE);
            List<Event> neighbourEvents = events(NEIGHBOUR_PROBE);

            // A hard exit must reach the master through the watch alone.
            int expectedSnapshotFailures = fault == Fault.CHECKPOINT_FAILURE ? 1 : 0;
            Assertions.assertEquals(
                    expectedSnapshotFailures,
                    count(faultyEvents, CheckpointIsolationProbeLog.FAIL),
                    "unexpected snapshot failures for " + fault + ": " + faultyEvents);
            Assertions.assertEquals(1, count(faultyEvents, CheckpointIsolationProbeLog.RESTORE));
            Assertions.assertEquals(
                    2,
                    count(faultyEvents, CheckpointIsolationProbeLog.WRITER),
                    "the faulty job must have exactly one initial and one restored writer: "
                            + faultyEvents);

            long restoredPid = lastWriterPid(FAULTY_PROBE);
            if (type == WorkerExecutionMode.PROCESS) {
                assertWriterHeap(FAULTY_PROBE, 256);
                Assertions.assertNotEquals(faultyPid, restoredPid);
                Assertions.assertNotEquals(neighbourPid, restoredPid);
                Assertions.assertFalse(ProcessHandle.of(faultyPid).isPresent());
                Assertions.assertEquals(neighbourPid, lastWriterPid(NEIGHBOUR_PROBE));
                Assertions.assertEquals(memberCount, masterNode.getCluster().getMembers().size());
            }

            if (type == WorkerExecutionMode.PROCESS && fault == Fault.CHECKPOINT_FAILURE) {
                // The failed writer must close before the replacement is created.
                List<Event> writers =
                        faultyEvents.stream()
                                .filter(
                                        event ->
                                                event.is(CheckpointIsolationProbeLog.WRITER)
                                                        || event.is(
                                                                CheckpointIsolationProbeLog.CLOSE))
                                .collect(Collectors.toList());
                Assertions.assertEquals(3, writers.size(), faultyEvents.toString());
                Assertions.assertTrue(writers.get(1).is(CheckpointIsolationProbeLog.CLOSE));
                Assertions.assertEquals(
                        writerIdentity(writers.get(0)), writerIdentity(writers.get(1)));
            }

            // 2. The neighbour job never noticed the faulty job's checkpoint error.
            Assertions.assertEquals(
                    1,
                    count(neighbourEvents, CheckpointIsolationProbeLog.WRITER),
                    "the neighbour job's writer must never be re-created: " + neighbourEvents);
            Assertions.assertEquals(
                    0,
                    count(neighbourEvents, CheckpointIsolationProbeLog.FAIL)
                            + count(neighbourEvents, CheckpointIsolationProbeLog.RESTORE),
                    "the faulty job's checkpoint error leaked into the neighbour job: "
                            + neighbourEvents);

            // 3. The neighbour's checkpoint ids stay consecutive: no id was consumed, skipped or
            // reused on behalf of the other job.
            List<Long> neighbourCheckpointIds = checkpointIds(neighbourEvents);
            Assertions.assertTrue(
                    neighbourCheckpointIds.size() >= 2,
                    "the neighbour job must have completed several checkpoints: "
                            + neighbourEvents);
            for (int i = 1; i < neighbourCheckpointIds.size(); i++) {
                Assertions.assertEquals(
                        neighbourCheckpointIds.get(i - 1) + 1,
                        neighbourCheckpointIds.get(i),
                        "the neighbour job's checkpoint id sequence has a gap: "
                                + neighbourCheckpointIds);
            }

            // 4. The neighbour kept checkpointing while the faulty job was inside its restore gate.
            long neighbourSnapshotsDuringGate =
                    neighbourEvents.stream()
                            .filter(event -> event.is(CheckpointIsolationProbeLog.SNAPSHOT))
                            .filter(
                                    event ->
                                            event.getTimestamp() >= restoreGateStart
                                                    && event.getTimestamp() <= restoreGateEnd)
                            .count();
            Assertions.assertTrue(
                    neighbourSnapshotsDuringGate >= MIN_NEIGHBOUR_SNAPSHOTS_DURING_GATE,
                    "the neighbour job triggered only "
                            + neighbourSnapshotsDuringGate
                            + " checkpoints in the "
                            + (restoreGateEnd - restoreGateStart)
                            + "ms the faulty job spent restoring; its checkpoint stream must be"
                            + " independent of the other job. Neighbour events: "
                            + neighbourEvents);
            Assertions.assertEquals(
                    JobStatus.RUNNING,
                    neighbourJob.getJobStatus(),
                    "the neighbour job must still be RUNNING after the faulty job restored");

            // 5. Cancelling the faulty job must not stop the neighbour's checkpoint stream either.
            // The baseline is a fresh observation taken only after the faulty job is CANCELED: a
            // snapshot recorded before the cancellation cannot prove post-cancellation progress.
            faultyJob.cancelJob();
            awaitJobStatus(faultyJob, JobStatus.CANCELED);
            NeighbourSnapshotCursor cancelBaseline = neighbourCursor(events(NEIGHBOUR_PROBE));
            Awaitility.await()
                    .atMost(JOB_STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(200, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                List<Event> observed = events(NEIGHBOUR_PROBE);
                                List<Long> postCancelIds =
                                        checkpointIdsAfter(observed, cancelBaseline.snapshotCount);
                                Assertions.assertTrue(
                                        postCancelIds.size() >= 2,
                                        "the neighbour job completed only "
                                                + postCancelIds.size()
                                                + " checkpoints after the faulty job was CANCELED;"
                                                + " at least two consecutive post-cancellation"
                                                + " checkpoints are required, otherwise a single"
                                                + " checkpoint already in flight would hide a"
                                                + " scheduler stopped by the cancellation."
                                                + " Neighbour events: "
                                                + observed);
                                Assertions.assertEquals(
                                        cancelBaseline.lastCheckpointId + 1,
                                        postCancelIds.get(0).longValue(),
                                        "the neighbour job's first checkpoint after the faulty"
                                                + " job was CANCELED must continue its id"
                                                + " sequence: "
                                                + postCancelIds);
                                for (int i = 1; i < postCancelIds.size(); i++) {
                                    Assertions.assertEquals(
                                            postCancelIds.get(i - 1) + 1,
                                            postCancelIds.get(i),
                                            "the neighbour job's checkpoint id sequence has a gap"
                                                    + " after the faulty job was CANCELED: "
                                                    + postCancelIds);
                                }
                            });
            Assertions.assertEquals(
                    JobStatus.RUNNING,
                    neighbourJob.getJobStatus(),
                    "cancelling the faulty job must not affect the neighbour job");

            // The complete neighbour log, re-read after the cancellation phase, must still show a
            // single writer, no restore and an unbroken checkpoint id sequence.
            List<Event> neighbourEventsAfterCancel = events(NEIGHBOUR_PROBE);
            Assertions.assertEquals(
                    1,
                    count(neighbourEventsAfterCancel, CheckpointIsolationProbeLog.WRITER),
                    "the neighbour job's writer must never be re-created by the faulty job's"
                            + " cancellation: "
                            + neighbourEventsAfterCancel);
            Assertions.assertEquals(
                    0,
                    count(neighbourEventsAfterCancel, CheckpointIsolationProbeLog.FAIL)
                            + count(
                                    neighbourEventsAfterCancel,
                                    CheckpointIsolationProbeLog.RESTORE),
                    "the faulty job's cancellation leaked into the neighbour job: "
                            + neighbourEventsAfterCancel);
            List<Long> neighbourCheckpointIdsAfterCancel =
                    checkpointIds(neighbourEventsAfterCancel);
            Assertions.assertTrue(
                    neighbourCheckpointIdsAfterCancel.size() >= cancelBaseline.snapshotCount + 2,
                    "the neighbour job must keep checkpointing after the faulty job was CANCELED: "
                            + neighbourEventsAfterCancel);
            for (int i = 1; i < neighbourCheckpointIdsAfterCancel.size(); i++) {
                Assertions.assertEquals(
                        neighbourCheckpointIdsAfterCancel.get(i - 1) + 1,
                        neighbourCheckpointIdsAfterCancel.get(i),
                        "the neighbour job's checkpoint id sequence has a gap after the faulty job"
                                + " was CANCELED: "
                                + neighbourCheckpointIdsAfterCancel);
            }

            // 6. Both jobs finish their lifecycle cleanly. The faulty job's close must come from
            // the restored writer: the initial writer's close happened during the injected failure
            // and cannot prove that the cancellation closed the restored writer.
            neighbourJob.cancelJob();
            awaitJobStatus(neighbourJob, JobStatus.CANCELED);
            awaitWriterClose(FAULTY_PROBE, lastWriterId(faultyEvents));
            awaitEventCount(NEIGHBOUR_PROBE, CheckpointIsolationProbeLog.CLOSE, 1);
            if (type == WorkerExecutionMode.PROCESS) {
                Awaitility.await()
                        .atMost(15, TimeUnit.SECONDS)
                        .until(
                                () ->
                                        ProcessHandle.of(restoredPid).isEmpty()
                                                && ProcessHandle.of(neighbourPid).isEmpty());
            }
        } finally {
            cancelQuietly(faultyJob);
            cancelQuietly(neighbourJob);
            if (engineClient != null) {
                engineClient.close();
            }
            if (workerNode != null) {
                workerNode.shutdown();
            }
            if (secondWorker != null) {
                secondWorker.shutdown();
            }
            if (masterNode != null) {
                masterNode.shutdown();
            }
        }
    }

    private static ClientJobProxy submit(
            SeaTunnelClient engineClient,
            String confFile,
            String jobName,
            SeaTunnelConfig seaTunnelConfig)
            throws Exception {
        return submit(
                engineClient, Paths.get(TestUtils.getResource(confFile)), jobName, seaTunnelConfig);
    }

    private static ClientJobProxy submit(
            SeaTunnelClient engineClient,
            Path confFile,
            String jobName,
            SeaTunnelConfig seaTunnelConfig)
            throws Exception {
        JobConfig jobConfig = new JobConfig();
        jobConfig.setName(jobName);
        return engineClient
                .createExecutionContext(confFile.toString(), jobConfig, seaTunnelConfig)
                .execute();
    }

    private static SeaTunnelConfig threadWorkerConfig(String cluster) {
        // Verify the full rollback configuration with a real worker and running jobs.
        String yaml =
                String.join(
                        "\n",
                        "seatunnel:",
                        "  engine:",
                        "    "
                                + WorkerServerConfigOptions.WORKER_RESOURCE_MANAGER.key()
                                + ": standalone",
                        "    " + WorkerServerConfigOptions.JOB_PROCESS_CGROUP_ROOT.key() + ": ''",
                        "    " + WorkerServerConfigOptions.JOB_PROCESS_MEMORY_MB.key() + ": 0",
                        "    " + WorkerServerConfigOptions.JOB_PROCESS_CPU_MILLIS.key() + ": 0",
                        "    "
                                + WorkerServerConfigOptions.JOB_PROCESS_TOTAL_MEMORY_MB.key()
                                + ": 0",
                        "    "
                                + WorkerServerConfigOptions.JOB_PROCESS_TOTAL_CPU_MILLIS.key()
                                + ": 0",
                        "    "
                                + WorkerServerConfigOptions.JOB_PROCESS_MAX_CONCURRENT_STARTS.key()
                                + ": 0",
                        "    " + WorkerServerConfigOptions.JOB_PROCESS_MAX_SLOTS.key() + ": 0");
        return configureCluster(
                cluster,
                new YamlSeaTunnelConfigBuilder(
                                new ByteArrayInputStream(
                                        yaml.getBytes(java.nio.charset.StandardCharsets.UTF_8)))
                        .build());
    }

    private static SeaTunnelConfig getSeaTunnelConfig(String testClusterName) {
        return configureCluster(testClusterName, ConfigProvider.locateAndGetSeaTunnelConfig());
    }

    private static SeaTunnelConfig configureCluster(
            String testClusterName, SeaTunnelConfig seaTunnelConfig) {
        seaTunnelConfig
                .getHazelcastConfig()
                .setClusterName(TestUtils.getClusterName(testClusterName));
        EngineConfig engineConfig = seaTunnelConfig.getEngineConfig();
        engineConfig.getHttpConfig().setEnabled(false);

        // Fixed slots make the two jobs share a bounded, predictable capacity: the faulty job's
        // restore has to re-acquire its slot while the neighbour job keeps holding its own.
        SlotServiceConfig slotServiceConfig = engineConfig.getSlotServiceConfig();
        slotServiceConfig.setDynamicSlot(false);
        slotServiceConfig.setSlotNum(4);

        CheckpointConfig checkpointConfig = engineConfig.getCheckpointConfig();
        checkpointConfig.setCheckpointInterval(CHECKPOINT_INTERVAL_MS);
        checkpointConfig.setCheckpointTimeout(60_000L);
        return seaTunnelConfig;
    }

    private static void awaitClusterSize(HazelcastInstanceImpl node, int expectedMembers) {
        Awaitility.await()
                .atMost(60, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expectedMembers,
                                        node.getCluster().getMembers().size(),
                                        "the cluster did not reach the expected member count"));
    }

    private static void awaitJobStatus(ClientJobProxy jobProxy, JobStatus expectedStatus) {
        Awaitility.await()
                .failFast(
                        "Job ended before reaching " + expectedStatus,
                        () -> {
                            JobStatus current = jobProxy.getJobStatus();
                            return current.isEndState() && current != expectedStatus;
                        })
                .atMost(JOB_STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expectedStatus,
                                        jobProxy.getJobStatus(),
                                        "job did not reach " + expectedStatus));
    }

    private static void awaitEventCount(Path probeFile, String type, int atLeast) {
        Awaitility.await()
                .atMost(JOB_STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            int observed = count(events(probeFile), type);
                            Assertions.assertTrue(
                                    observed >= atLeast,
                                    "expected at least "
                                            + atLeast
                                            + " "
                                            + type
                                            + " events in "
                                            + probeFile
                                            + " but found "
                                            + observed
                                            + ": "
                                            + events(probeFile));
                        });
    }

    private static List<Event> events(Path probeFile) {
        return CheckpointIsolationProbeLog.read(probeFile);
    }

    private static int count(List<Event> events, String type) {
        return (int) events.stream().filter(event -> event.is(type)).count();
    }

    private static List<Long> checkpointIds(List<Event> events) {
        return events.stream()
                .filter(event -> event.is(CheckpointIsolationProbeLog.SNAPSHOT))
                .map(Event::getCheckpointId)
                .collect(Collectors.toList());
    }

    /** Snapshot cursor of a probe file: how many snapshots it holds and its last checkpoint id. */
    private static final class NeighbourSnapshotCursor {

        private final int snapshotCount;
        private final long lastCheckpointId;

        private NeighbourSnapshotCursor(int snapshotCount, long lastCheckpointId) {
            this.snapshotCount = snapshotCount;
            this.lastCheckpointId = lastCheckpointId;
        }
    }

    private static NeighbourSnapshotCursor neighbourCursor(List<Event> events) {
        List<Long> ids = checkpointIds(events);
        return new NeighbourSnapshotCursor(
                ids.size(), ids.isEmpty() ? -1L : ids.get(ids.size() - 1));
    }

    /** Checkpoint ids of the snapshots recorded after the first {@code firstIndex} snapshots. */
    private static List<Long> checkpointIdsAfter(List<Event> events, int firstIndex) {
        List<Long> ids = checkpointIds(events);
        return ids.subList(Math.min(firstIndex, ids.size()), ids.size());
    }

    /** Writer identity of the last writer created in the probe log, i.e. the restored writer. */
    private static long lastWriterId(List<Event> events) {
        return events.stream()
                .filter(event -> event.is(CheckpointIsolationProbeLog.WRITER))
                .mapToLong(JobCheckpointIsolationIT::writerIdentity)
                .max()
                .orElseThrow(
                        () ->
                                new IllegalStateException(
                                        "no writer event recorded in the probe log"));
    }

    private static long lastWriterPid(Path probe) {
        return writerAttribute(probe, "pid");
    }

    private static void assertWriterHeap(Path probe, int expectedMb) {
        long maxBytes = writerAttribute(probe, "heap");
        long expectedBytes = expectedMb * 1024L * 1024L;
        // Some collectors reserve survivor space outside Runtime.maxMemory().
        Assertions.assertTrue(
                maxBytes <= expectedBytes && maxBytes > expectedBytes * 0.8,
                "unexpected maximum heap " + maxBytes + " for " + probe);
    }

    private static long writerAttribute(Path probe, String attribute) {
        Event writer =
                events(probe).stream()
                        .filter(event -> event.is(CheckpointIsolationProbeLog.WRITER))
                        .reduce((previous, current) -> current)
                        .orElseThrow();
        Matcher matcher = Pattern.compile(attribute + "=(\\d+)").matcher(writer.getDetail());
        Assertions.assertTrue(matcher.find(), writer.getDetail());
        return Long.parseLong(matcher.group(1));
    }

    private static long writerIdentity(Event event) {
        Matcher matcher = WRITER_ID_PATTERN.matcher(event.getDetail());
        if (!matcher.find()) {
            throw new IllegalStateException("probe event has no writer identity: " + event);
        }
        return Long.parseLong(matcher.group(1));
    }

    /** Waits until the engine closed the writer with the given identity, not just any writer. */
    private static void awaitWriterClose(Path probeFile, long writerId) {
        Awaitility.await()
                .atMost(JOB_STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            List<Event> observed = events(probeFile);
                            boolean closed =
                                    observed.stream()
                                            .filter(
                                                    event ->
                                                            event.is(
                                                                    CheckpointIsolationProbeLog
                                                                            .CLOSE))
                                            .anyMatch(event -> writerIdentity(event) == writerId);
                            Assertions.assertTrue(
                                    closed,
                                    "the restored writer "
                                            + writerId
                                            + " of "
                                            + probeFile
                                            + " was not closed by the engine: "
                                            + observed);
                        });
    }

    private static long firstTimestamp(Path probeFile, String type) {
        return events(probeFile).stream()
                .filter(event -> event.is(type))
                .mapToLong(Event::getTimestamp)
                .findFirst()
                .orElseThrow(
                        () ->
                                new IllegalStateException(
                                        "no " + type + " event recorded in " + probeFile));
    }

    /** Number of checkpoint triggers recorded after the last restore gate of the faulty job. */
    private static long snapshotsAfterLast(Path probeFile) {
        List<Event> events = events(probeFile);
        long lastRestored =
                events.stream()
                        .filter(event -> event.is(CheckpointIsolationProbeLog.RESTORED))
                        .mapToLong(Event::getTimestamp)
                        .max()
                        .orElse(Long.MIN_VALUE);
        return events.stream()
                .filter(event -> event.is(CheckpointIsolationProbeLog.SNAPSHOT))
                .filter(event -> event.getTimestamp() >= lastRestored)
                .count();
    }

    private static void prepareProbeDirectory() {
        deleteRecursively(PROBE_DIR);
        try {
            Files.createDirectories(PROBE_DIR);
        } catch (IOException e) {
            throw new IllegalStateException("failed to prepare the probe directory", e);
        }
    }

    private static void deleteRecursively(Path path) {
        if (!Files.exists(path)) {
            return;
        }
        try {
            Files.walk(path)
                    .sorted((left, right) -> right.getNameCount() - left.getNameCount())
                    .filter(candidate -> !candidate.equals(path))
                    .forEach(
                            candidate -> {
                                try {
                                    Files.deleteIfExists(candidate);
                                } catch (IOException e) {
                                    throw new IllegalStateException(e);
                                }
                            });
            Files.deleteIfExists(path);
        } catch (IOException e) {
            throw new IllegalStateException("failed to clean " + path, e);
        }
    }

    private static void cancelQuietly(ClientJobProxy jobProxy) {
        if (jobProxy == null) {
            return;
        }
        try {
            jobProxy.cancelJob();
        } catch (Exception ignored) {
            // best effort cleanup, the assertion failures above are the interesting signal
        }
    }
}
