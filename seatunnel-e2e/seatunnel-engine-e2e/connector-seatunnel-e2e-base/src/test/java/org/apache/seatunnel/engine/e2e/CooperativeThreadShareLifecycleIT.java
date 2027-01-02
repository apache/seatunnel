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

import org.apache.seatunnel.common.config.Common;
import org.apache.seatunnel.common.config.DeployMode;
import org.apache.seatunnel.engine.client.SeaTunnelClient;
import org.apache.seatunnel.engine.client.job.ClientJobProxy;
import org.apache.seatunnel.engine.client.job.JobClient;
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.server.ThreadShareMode;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.job.JobPipelineCheckpointData;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.e2e.threadshare.CooperativeProbeSink;
import org.apache.seatunnel.engine.e2e.threadshare.CooperativeProbeSinkWriter;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import com.hazelcast.map.IMap;
import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/**
 * Guards the documented worker execution mode {@code task_execution_thread_share_mode = ALL}, in
 * which the tasks of a task group share the worker's cooperative threads instead of each owning a
 * dedicated one.
 *
 * <p><b>Contract under test.</b> With thread sharing enabled on a single in-process Zeta node with
 * a fixed two-slot pool, a one-parallelism pipeline must go through its whole lifecycle exactly as
 * it does with dedicated threads:
 *
 * <ol>
 *   <li>the tasks of the group are handed to the cooperative queue: the sink task's {@code init()}
 *       runs on the deploying coordinator thread and no row is ever written on that thread, while
 *       rows are written (the pipeline really processes data) and periodic checkpoints keep
 *       completing with strictly increasing ids;
 *   <li>a task failure restores the pipeline in place: a second deployment is created, the job
 *       never leaves {@code RUNNING} for it, the restored attempt resumes delivering rows and
 *       continues the checkpoint-id sequence;
 *   <li>{@code job.retry.times} is still consumed exactly: the next failure ends the job in {@code
 *       FAILED} with no further deployment;
 *   <li>a batch job runs to {@code FINISHED} and delivers exactly its rows through the batch final
 *       checkpoint;
 *   <li>a stop-with-savepoint, whose prepare-close handshake runs through the same task loop, ends
 *       the job in {@code SAVEPOINT_DONE};
 *   <li>every terminal state hands the whole fixed pool back.
 * </ol>
 *
 * <p>The companion test runs the same streaming job on the default {@code OFF} mode and pins the
 * opposite observation: every row is written on the single thread that also ran {@code init()},
 * i.e. the task's dedicated thread. That control proves the thread oracle distinguishes the two
 * execution models, so a regression that silently stops applying {@code ALL} fails this test
 * instead of passing as a plain lifecycle smoke test.
 *
 * <p><b>Why this is a boundary with real regression risk.</b> Every other E2E of this module runs
 * the worker in dedicated-thread mode. The deploy, cancel and tracker bookkeeping of {@code
 * TaskExecutionService} that both models share has changed repeatedly (execution-scoped context
 * isolation, the cancellation handshake, restore notifications, the close handshake), while the
 * cooperative worker has its own task loop, its own registration of running tasks and its own
 * time-slice hand-off. A change that is correct for a dedicated thread can break the cooperative
 * loop silently: a task that is not re-queued stops consuming rows, a cancellation that only
 * interrupts dedicated threads leaves a shared task running, a lost {@code ProgressState} hangs the
 * pipeline in {@code RUNNING}. None of that surfaces as a task error, which is exactly how the mode
 * would regress in production for the users who enabled it.
 *
 * <p><b>How the mode is enabled.</b> The worker's {@code TaskExecutionService} reloads the engine
 * configuration from {@code seatunnel.yaml} instead of reusing the master's in-memory {@code
 * SeaTunnelConfig}, so the mode cannot be set programmatically on the cluster config the way slot
 * options are. The test writes a {@code seatunnel.yaml} that sets the mode the documented way and
 * points {@code ConfigProvider} at it through {@code -Dseatunnel.config}, which both the master and
 * the worker read.
 */
@Slf4j
public class CooperativeThreadShareLifecycleIT {

    private static final String STREAM_CONF =
            "thread-share/stream_fake_to_cooperative_probe_sink.conf";
    private static final String BATCH_CONF =
            "thread-share/batch_fake_to_cooperative_probe_sink.conf";

    /** One slot for the enumerator task group and one for the source/sink task group. */
    private static final int SLOT_NUM = 2;

    /** {@code row.num} of the batch fixture. */
    private static final int BATCH_ROWS = 16;

    /** {@code job.retry.times} of the streaming fixture: one restore, two deployments. */
    private static final int STREAMING_DEPLOYMENTS = 2;

    private static final long STATE_TIMEOUT_SECONDS = 180;

    /** A terminal job must stay terminal and must not get another deployment. */
    private static final long TERMINAL_STABILITY_SECONDS = 5;

    @Test
    public void testDedicatedThreadRunsInitAndWritesByDefault() throws Exception {
        String testClusterName =
                "CooperativeThreadShareLifecycleIT_default_" + System.currentTimeMillis();
        SeaTunnelConfig clusterConfig = newClusterConfig(testClusterName);
        ClientConfig clientConfig = newClientConfig(testClusterName);
        HazelcastInstanceImpl node = null;
        SeaTunnelClient engineClient = null;
        try {
            node = SeaTunnelServerStarter.createHazelcastInstance(clusterConfig);
            SeaTunnelServer seaTunnelServer =
                    node.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
            awaitPoolSlicesUnassigned(seaTunnelServer);
            CooperativeProbeSink.reset();
            CooperativeProbeSinkWriter.reset();
            Common.setDeployMode(DeployMode.CLIENT);

            engineClient = new SeaTunnelClient(clientConfig);
            JobClient jobClient = engineClient.createJobClient();
            ClientJobProxy job = submit(engineClient, clusterConfig, STREAM_CONF, "default");
            long jobId = job.getJobId();

            awaitStatus(job, JobStatus.RUNNING);
            awaitCheckpointBeyond(jobClient, jobId, 0);
            CooperativeProbeSinkWriter writer = writerAt(0);
            Assertions.assertEquals(
                    1, writerCount(), "a job without a restore must create exactly one writer");
            // The first barrier can be acknowledged before the source has produced a row, so the
            // row count is awaited rather than read right after the checkpoint.
            awaitRows(writer, "the sink must write rows");

            // The dedicated thread ran init() (recorded by the sink's serializer lookup) and
            // every write(): one thread, and it is the init thread.
            Assertions.assertEquals(
                    1,
                    writer.getWriteThreads().size(),
                    "with dedicated threads all rows must be written on one thread, found: "
                            + writer.getWriteThreads());
            Assertions.assertTrue(
                    CooperativeProbeSink.INIT_THREADS.containsAll(writer.getWriteThreads()),
                    "the thread that wrote the rows must be the thread that ran init(), init"
                            + " threads: "
                            + CooperativeProbeSink.INIT_THREADS
                            + ", write threads: "
                            + writer.getWriteThreads());

            engineClient.cancelJob(jobId);
            awaitStatus(job, JobStatus.CANCELED);
            awaitPoolRestored(node, seaTunnelServer, jobId);
        } finally {
            CooperativeProbeSinkWriter.reset();
            CooperativeProbeSink.reset();
            close(engineClient, node);
        }
    }

    @Test
    public void testSharedThreadsRunTheWholeLifecycle() throws Exception {
        String testClusterName =
                "CooperativeThreadShareLifecycleIT_all_" + System.currentTimeMillis();
        Path configRoot = Files.createTempDirectory("seatunnel-thread-share-all-");
        String previousConfig = installThreadShareConfig(configRoot);
        HazelcastInstanceImpl node = null;
        SeaTunnelClient engineClient = null;
        try {
            // ConfigProvider now loads the thread-sharing seatunnel.yaml for the master, and
            // TaskExecutionService loads the same file for the worker.
            SeaTunnelConfig clusterConfig = newClusterConfig(testClusterName);
            Assertions.assertEquals(
                    ThreadShareMode.ALL,
                    clusterConfig.getEngineConfig().getTaskExecutionThreadShareMode(),
                    "the test configuration must enable thread sharing");
            ClientConfig clientConfig = newClientConfig(testClusterName);

            node = SeaTunnelServerStarter.createHazelcastInstance(clusterConfig);
            SeaTunnelServer seaTunnelServer =
                    node.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
            awaitPoolSlicesUnassigned(seaTunnelServer);
            CooperativeProbeSink.reset();
            CooperativeProbeSinkWriter.reset();
            Common.setDeployMode(DeployMode.CLIENT);

            engineClient = new SeaTunnelClient(clientConfig);
            JobClient jobClient = engineClient.createJobClient();

            // ---- 1. The first deployment runs on the cooperative threads and checkpoints.
            ClientJobProxy job = submit(engineClient, clusterConfig, STREAM_CONF, "stream");
            long jobId = job.getJobId();
            awaitStatus(job, JobStatus.RUNNING);
            long idBeforeFailure = awaitCheckpointBeyond(jobClient, jobId, 1);
            CooperativeProbeSinkWriter firstWriter = writerAt(0);
            Assertions.assertEquals(1, writerCount(), "only one deployment so far");
            awaitRows(firstWriter, "the first deployment must write rows");
            assertRowsNotWrittenOnInitThread(firstWriter, "first deployment");
            log.info(
                    "Job {} is RUNNING on shared threads with checkpoints up to {} and {} rows",
                    jobId,
                    idBeforeFailure,
                    firstWriter.getRows());

            // ---- 2. A task failure restores the pipeline in place on the cooperative threads.
            CooperativeProbeSinkWriter.ARMED.set(true);
            Awaitility.await()
                    .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(100, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            2,
                                            writerCount(),
                                            "the failed pipeline must be redeployed exactly once"));
            // The restored attempt is disarmed again before its first barrier is due, so it
            // survives long enough to be observed.
            CooperativeProbeSinkWriter.ARMED.set(false);
            Assertions.assertEquals(
                    JobStatus.RUNNING,
                    job.getJobStatus(),
                    "an in-place pipeline restore must not change the job status");
            CooperativeProbeSinkWriter restoredWriter = writerAt(1);
            awaitRows(restoredWriter, "the restored attempt must resume delivering rows");
            assertRowsNotWrittenOnInitThread(restoredWriter, "restored deployment");
            long idAfterRestore = awaitCheckpointBeyond(jobClient, jobId, idBeforeFailure);
            Assertions.assertEquals(
                    JobStatus.RUNNING, job.getJobStatus(), "the restored job keeps running");
            log.info(
                    "Job {} was restored on shared threads: checkpoints {} -> {}, rows {} -> {}",
                    jobId,
                    idBeforeFailure,
                    idAfterRestore,
                    firstWriter.getRows(),
                    firstWriter.getRows() + restoredWriter.getRows());

            // ---- 3. The retry budget is still consumed exactly: the next failure is final.
            CooperativeProbeSinkWriter.ARMED.set(true);
            awaitStatus(job, JobStatus.FAILED);
            Awaitility.await()
                    .atMost(TERMINAL_STABILITY_SECONDS + 10, TimeUnit.SECONDS)
                    .during(TERMINAL_STABILITY_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(500, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(
                                        JobStatus.FAILED,
                                        job.getJobStatus(),
                                        "a job that spent job.retry.times must stay FAILED");
                                Assertions.assertEquals(
                                        STREAMING_DEPLOYMENTS,
                                        writerCount(),
                                        "no deployment may follow the exhausted retry budget");
                            });
            awaitPoolRestored(node, seaTunnelServer, jobId);
            // The failure switch is test-global: disarm it before the following jobs.
            CooperativeProbeSinkWriter.ARMED.set(false);

            // ---- 4. A batch job finishes on the cooperative threads and delivers every row.
            int writersBeforeBatch = writerCount();
            ClientJobProxy batchJob = submit(engineClient, clusterConfig, BATCH_CONF, "batch");
            long batchJobId = batchJob.getJobId();
            awaitStatus(batchJob, JobStatus.FINISHED);
            CooperativeProbeSinkWriter batchWriter = writerAt(writersBeforeBatch);
            Assertions.assertEquals(
                    writersBeforeBatch + 1,
                    writerCount(),
                    "the batch job needs exactly one deployment");
            Assertions.assertEquals(
                    BATCH_ROWS,
                    batchWriter.getRows(),
                    "the batch final checkpoint must deliver every row of the source");
            assertRowsNotWrittenOnInitThread(batchWriter, "batch deployment");
            awaitPoolRestored(node, seaTunnelServer, batchJobId);

            // ---- 5. A stop-with-savepoint ends the job on the cooperative threads.
            int writersBeforeSavepoint = writerCount();
            ClientJobProxy savepointJob =
                    submit(engineClient, clusterConfig, STREAM_CONF, "savepoint");
            long savepointJobId = savepointJob.getJobId();
            awaitStatus(savepointJob, JobStatus.RUNNING);
            CooperativeProbeSinkWriter savepointWriter = writerAt(writersBeforeSavepoint);
            awaitRows(savepointWriter, "the job must process rows before the savepoint");
            engineClient.savePointJob(savepointJobId);
            awaitStatus(savepointJob, JobStatus.SAVEPOINT_DONE);
            assertRowsNotWrittenOnInitThread(savepointWriter, "savepoint deployment");
            awaitPoolRestored(node, seaTunnelServer, savepointJobId);
        } finally {
            CooperativeProbeSinkWriter.reset();
            CooperativeProbeSink.reset();
            close(engineClient, node);
            restoreSeaTunnelConfig(previousConfig);
            deleteRecursively(configRoot);
        }
    }

    /**
     * Writes a {@code seatunnel.yaml} that sets {@code task_execution_thread_share_mode: ALL} the
     * documented way and points {@code ConfigProvider} at it through {@code -Dseatunnel.config},
     * because the worker's {@code TaskExecutionService} reloads the engine configuration from that
     * file instead of reusing the in-memory {@code SeaTunnelConfig} of the master.
     *
     * @return the previous value of the system property, to be restored by the caller
     */
    private static String installThreadShareConfig(Path configRoot) throws IOException {
        Path configFile = Files.createDirectories(configRoot.resolve("conf"));
        Path seatunnelYaml = configFile.resolve("seatunnel.yaml");
        StringBuilder yaml = new StringBuilder();
        yaml.append("seatunnel:\n")
                .append("  engine:\n")
                .append("    history-job-expire-minutes: 1\n")
                .append("    backup-count: 1\n")
                .append("    task_execution_thread_share_mode: ALL\n")
                .append("    slot-service:\n")
                .append("      dynamic-slot: false\n")
                .append("      slot-num: ")
                .append(SLOT_NUM)
                .append("\n")
                .append("    checkpoint:\n")
                .append("      interval: 30000\n")
                .append("      timeout: 60000\n")
                .append("      storage:\n")
                .append("        type: localfile\n")
                .append("        max-retained: 3\n")
                .append("        plugin-config:\n")
                .append("          namespace: ")
                .append(configRoot.resolve("checkpoint"))
                .append("\n")
                .append("    http:\n")
                .append("      enable-http: false\n");
        Files.write(seatunnelYaml, yaml.toString().getBytes(StandardCharsets.UTF_8));

        String previous = System.getProperty(Constant.SYSPROP_SEATUNNEL_CONFIG);
        System.setProperty(Constant.SYSPROP_SEATUNNEL_CONFIG, seatunnelYaml.toString());
        return previous;
    }

    private static void restoreSeaTunnelConfig(String previous) {
        if (previous == null) {
            System.clearProperty(Constant.SYSPROP_SEATUNNEL_CONFIG);
        } else {
            System.setProperty(Constant.SYSPROP_SEATUNNEL_CONFIG, previous);
        }
    }

    private static void deleteRecursively(Path root) {
        if (root == null || !Files.exists(root)) {
            return;
        }
        try (java.util.stream.Stream<Path> paths = Files.walk(root)) {
            paths.sorted(java.util.Comparator.reverseOrder())
                    .forEach(path -> path.toFile().delete());
        } catch (IOException e) {
            log.warn("Could not delete the temporary configuration directory {}", root, e);
        }
    }

    private static SeaTunnelConfig newClusterConfig(String testClusterName) {
        SeaTunnelConfig clusterConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        clusterConfig
                .getHazelcastConfig()
                .setClusterName(TestUtils.getClusterName(testClusterName));
        clusterConfig.getEngineConfig().getHttpConfig().setEnabled(false);
        // A fixed pool makes the release of the pipeline's slots observable. The thread-sharing
        // configuration already carries it; the default configuration of the control test gets
        // it here.
        clusterConfig.getEngineConfig().getSlotServiceConfig().setDynamicSlot(false);
        clusterConfig.getEngineConfig().getSlotServiceConfig().setSlotNum(SLOT_NUM);
        return clusterConfig;
    }

    private static ClientConfig newClientConfig(String testClusterName) {
        ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
        clientConfig.setClusterName(TestUtils.getClusterName(testClusterName));
        return clientConfig;
    }

    private static ClientJobProxy submit(
            SeaTunnelClient engineClient,
            SeaTunnelConfig clusterConfig,
            String confFile,
            String suffix)
            throws Exception {
        JobConfig jobConfig = new JobConfig();
        jobConfig.setName("CooperativeThreadShareLifecycleIT-" + suffix);
        return engineClient
                .createExecutionContext(TestUtils.getResource(confFile), jobConfig, clusterConfig)
                .execute();
    }

    private static void close(SeaTunnelClient engineClient, HazelcastInstanceImpl node) {
        try {
            if (engineClient != null) {
                engineClient.close();
            }
        } finally {
            if (node != null) {
                node.shutdown();
            }
        }
    }

    private static int writerCount() {
        return CooperativeProbeSinkWriter.WRITERS.size();
    }

    private static CooperativeProbeSinkWriter writerAt(int index) {
        return new ArrayList<>(CooperativeProbeSinkWriter.WRITERS).get(index);
    }

    /**
     * The thread-share oracle of a deployment: its rows were written on worker threads other than
     * the one that ran {@code init()} of the sink task, because that init runs on the deploying
     * coordinator thread while the task's {@code call()} iterations run on cooperative threads.
     */
    private static void assertRowsNotWrittenOnInitThread(
            CooperativeProbeSinkWriter writer, String deployment) {
        Assertions.assertFalse(
                writer.getWriteThreads().isEmpty(),
                deployment + " must have written rows on a worker thread");
        Assertions.assertTrue(
                Collections.disjoint(writer.getWriteThreads(), CooperativeProbeSink.INIT_THREADS),
                deployment
                        + ": a cooperative task is initialized on the deploying thread and must"
                        + " never write on it, init threads: "
                        + CooperativeProbeSink.INIT_THREADS
                        + ", write threads: "
                        + writer.getWriteThreads());
    }

    /** Waits until the deployment's writer has written at least one row. */
    private static void awaitRows(CooperativeProbeSinkWriter writer, String reason) {
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertTrue(
                                        writer.getRows() > 0,
                                        reason
                                                + " (writer "
                                                + writer.getInstance()
                                                + " wrote "
                                                + writer.getRows()
                                                + " rows)"));
    }

    private static void awaitStatus(ClientJobProxy job, JobStatus expected) {
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expected,
                                        job.getJobStatus(),
                                        "Unexpected job status for job " + job.getJobId()));
    }

    /** Waits for a completed checkpoint with an id above {@code minIdExclusive} and returns it. */
    private static long awaitCheckpointBeyond(
            JobClient jobClient, long jobId, long minIdExclusive) {
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertTrue(
                                        latestCheckpointId(jobClient, jobId) > minIdExclusive,
                                        "job "
                                                + jobId
                                                + " has no completed checkpoint above "
                                                + minIdExclusive));
        return latestCheckpointId(jobClient, jobId);
    }

    private static long latestCheckpointId(JobClient jobClient, long jobId) {
        long latest = -1;
        for (JobPipelineCheckpointData checkpoint :
                jobClient.getCheckpointData(jobId, RestoreMode.CHECKPOINT)) {
            latest = Math.max(latest, checkpoint.getCheckpointId());
        }
        return latest;
    }

    private static void awaitPoolSlicesUnassigned(SeaTunnelServer seaTunnelServer) {
        Awaitility.await()
                .atMost(60, TimeUnit.SECONDS)
                .pollInterval(500, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        SLOT_NUM,
                                        unassignedSlotIds(seaTunnelServer).size(),
                                        "a fresh member must advertise the whole pool"));
    }

    /**
     * Waits until the whole fixed pool is allocatable again and no ownership record of the job
     * survives.
     */
    private static void awaitPoolRestored(
            HazelcastInstanceImpl node, SeaTunnelServer seaTunnelServer, long jobId) {
        IMap<PipelineLocation, ?> ownedSlotProfiles =
                node.getMap(Constant.IMAP_OWNED_SLOT_PROFILES);
        Awaitility.await()
                .atMost(60, TimeUnit.SECONDS)
                .pollInterval(500, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertEquals(
                                    SLOT_NUM,
                                    unassignedSlotIds(seaTunnelServer).size(),
                                    "a terminal job must hand back the whole fixed pool");
                            Assertions.assertEquals(
                                    0,
                                    assignedSlotCount(seaTunnelServer),
                                    "no slot may stay assigned");
                            Set<Long> ownedJobIds =
                                    ownedSlotProfiles.keySet().stream()
                                            .map(PipelineLocation::getJobId)
                                            .collect(Collectors.toCollection(TreeSet::new));
                            Assertions.assertFalse(
                                    ownedJobIds.contains(jobId),
                                    "the job must not keep any slot ownership record, owned job"
                                            + " ids: "
                                            + ownedJobIds);
                        });
    }

    private static Set<Integer> unassignedSlotIds(SeaTunnelServer seaTunnelServer) {
        SlotProfile[] unassignedSlots =
                seaTunnelServer.getSlotService().getWorkerProfile().getUnassignedSlots();
        if (unassignedSlots == null) {
            return new TreeSet<>();
        }
        return Arrays.stream(unassignedSlots)
                .map(SlotProfile::getSlotID)
                .collect(Collectors.toCollection(TreeSet::new));
    }

    private static int assignedSlotCount(SeaTunnelServer seaTunnelServer) {
        WorkerProfile workerProfile = seaTunnelServer.getSlotService().getWorkerProfile();
        SlotProfile[] assignedSlots = workerProfile.getAssignedSlots();
        return assignedSlots == null ? 0 : assignedSlots.length;
    }
}
