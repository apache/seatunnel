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
import org.apache.seatunnel.engine.checkpoint.storage.PipelineState;
import org.apache.seatunnel.engine.checkpoint.storage.api.CheckpointStorage;
import org.apache.seatunnel.engine.checkpoint.storage.exception.CheckpointStorageException;
import org.apache.seatunnel.engine.client.SeaTunnelClient;
import org.apache.seatunnel.engine.client.job.ClientJobProxy;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.server.CheckpointStorageConfig;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointOverview;
import org.apache.seatunnel.engine.core.checkpoint.PipelineCheckpointOverview;
import org.apache.seatunnel.engine.e2e.retention.RetentionLedgerStorage;
import org.apache.seatunnel.engine.e2e.retention.RetentionLedgerStorageFactory;
import org.apache.seatunnel.engine.server.CoordinatorService;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.checkpoint.monitor.CheckpointMonitorService;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import lombok.extern.slf4j.Slf4j;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * End-to-end guard for the checkpoint-retention bookkeeping the Zeta coordinator keeps for a
 * pipeline that has to recover from a checkpoint storage write failure.
 *
 * <p><b>Contract under test.</b> {@code CheckpointCoordinator#completePendingCheckpoint} records
 * the storage name {@code storeCheckPoint} returned for every durably stored checkpoint in the
 * coordinator's retention queue, and later rotation blocks hand exactly {@code
 * checkpoint.storage.max-retained} of those names to {@code
 * CheckpointStorage#deleteCheckpointByStorageNames(jobId, pipelineId, names)}. That queue is
 * therefore the engine's only record of which checkpoint files exist: a name may only enter it
 * <em>after</em> {@link CheckpointStorage#storeCheckPoint(PipelineState)} returned successfully. A
 * checkpoint that every task acknowledged but storage rejected must not be tracked as retained,
 * because (a) the following retention blocks would ask storage to delete a file that never existed
 * and (b) the queue would drift away from the set of files that actually exist, which is exactly
 * the storage-growth failure mode retention exists to prevent.
 *
 * <p>The fixture is a single in-process Zeta node with fixed slots ({@code dynamic-slot: false},
 * {@code slot-num: 6}) running one STREAMING {@code FakeSource -> Console} pipeline with {@code
 * checkpoint.interval = 500} and {@code checkpoint.storage.max-retained = 2}. The job's checkpoint
 * storage is a test-only {@link RetentionLedgerStorage}: a {@code LocalFileStorage} that (1)
 * rejects exactly one {@code storeCheckPoint} call and (2) records every successful write and every
 * retention delete block. The rejection makes the coordinator fail the checkpoint and restore the
 * pipeline, so the observed sequence crosses a generation boundary:
 *
 * <ol>
 *   <li>the rejected write must never appear in any retention delete block, i.e. every name handed
 *       to {@code deleteCheckpointByStorageNames} must be a name a successful {@code
 *       storeCheckPoint} returned;
 *   <li>retention must keep working after the failure - at least two delete requests are made, no
 *       request deletes more than {@code max-retained} names, the requests are strictly
 *       oldest-first and no name is deleted twice;
 *   <li>the delete blocks must match the backing store: a deleted id is no longer readable through
 *       the storage API, every still-retained id is, and the job namespace never holds more than
 *       one in-flight retention block's worth of extra files;
 *   <li>the injected failure must restore the pipeline (the streaming job stays RUNNING) and the
 *       job must still cancel cleanly into CANCELED with its checkpoint data deleted.
 * </ol>
 *
 * <p><b>Why this is a boundary with real regression risk.</b> Appending the name to the retention
 * queue before the storage write returns, as the coordinator did, lets the queue entry survive the
 * failure and be treated as a real recovery point by every later rotation. Nothing about the job's
 * status or the checkpoint overview shows the drift, and the name-based delete skips a missing file
 * silently ({@code Files.deleteIfExists}). Only a storage-side ledger that compares every delete
 * request against the writes that actually succeeded can catch the divergence.
 *
 * <p><b>Why the existing coverage does not reach it.</b> {@code
 * CheckpointStorageRetentionPruneTest} observes on-disk pruning while checkpoints are healthy, and
 * {@code FailedJobCheckpointRestoreIT} covers the failure/restore path itself. {@code
 * CheckpointStorageWriteFailureIT} does inject a storage write failure, but it follows the pipeline
 * restore and does not compare retention delete requests with the ids that were durably written.
 * The coordinator's unit tests build a mocked storage that never rejects a write. No test compares
 * retention delete requests with the set of ids that were durably written.
 *
 * <p>FakeSource is unbounded in STREAMING mode and the Console sink discards the rows, so this test
 * exercises only the engine's checkpoint scheduler, persistence and retention bookkeeping; no
 * transform, SQL, connector or format behaviour is involved.
 */
@Slf4j
public class CheckpointRetentionLedgerIT {

    private static final String CONF_FILE =
            "checkpoint-retention-ledger/stream_fake_to_console_retention_ledger.conf";

    /** The fixture produces exactly one pipeline, so retention requests can pin its id. */
    private static final int PIPELINE_ID = 1;

    /** Mirrors {@code checkpoint.storage.max-retained} configured below. */
    private static final int MAX_RETAINED = 2;

    /** Number of checkpoint writes the storage rejects before it starts accepting them. */
    private static final int INJECTED_STORE_FAILURES = 1;

    /**
     * Number of successful writes needed before two retention blocks have been requested. The
     * coordinator prunes when the ledger reaches {@code 2 * max-retained} entries and removes
     * {@code max-retained} of them, and the rejected id never enters the ledger, so the blocks fire
     * at the fourth and the sixth persisted checkpoint after the failure.
     */
    private static final int MIN_PERSISTED_CHECKPOINTS = 7;

    /** At least two delete blocks must be observed, so the failure is not at the queue boundary. */
    private static final int MIN_DELETE_REQUESTS = 2;

    /** Fixed slice count of the single hybrid node. */
    private static final int SLOT_NUM = 6;

    private static final long STATE_TIMEOUT_SECONDS = 180;

    private static final long CLEANUP_TIMEOUT_SECONDS = 60;

    @Test
    public void testRetentionTracksOnlyPersistedCheckpoints() throws Exception {
        String clusterName = "CheckpointRetentionLedgerIT_" + System.currentTimeMillis();
        Path namespace = Files.createTempDirectory("zeta-checkpoint-retention-ledger-");
        RetentionLedgerStorage.reset(INJECTED_STORE_FAILURES);

        HazelcastInstanceImpl node = null;
        SeaTunnelClient engineClient = null;
        ClientJobProxy job = null;
        try {
            SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
            seaTunnelConfig
                    .getHazelcastConfig()
                    .setClusterName(TestUtils.getClusterName(clusterName));
            // The REST endpoint is irrelevant for this contract and would only contend for the
            // fixed port with other test classes.
            seaTunnelConfig.getEngineConfig().getHttpConfig().setEnabled(false);
            seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setDynamicSlot(false);
            seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setSlotNum(SLOT_NUM);
            CheckpointStorageConfig storageConfig =
                    seaTunnelConfig.getEngineConfig().getCheckpointConfig().getStorage();
            storageConfig.setStorage(RetentionLedgerStorageFactory.IDENTIFIER);
            storageConfig.getStoragePluginConfig().put("namespace", namespace.toString());
            storageConfig.setMaxRetainedCheckpoints(MAX_RETAINED);

            node = SeaTunnelServerStarter.createHazelcastInstance(seaTunnelConfig);
            SeaTunnelServer server =
                    node.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
            Assertions.assertNotNull(
                    server, "SeaTunnelServer service is not available on the node");
            CoordinatorService coordinatorService = server.getCoordinatorService();
            CheckpointMonitorService checkpointMonitor = server.getCheckpointMonitorService();
            CheckpointStorage checkpointStorage =
                    server.getCheckpointService().getCheckpointStorage();
            Assertions.assertTrue(
                    checkpointStorage instanceof RetentionLedgerStorage,
                    "the test-only retention storage must be active, but the engine created "
                            + checkpointStorage.getClass());

            Common.setDeployMode(DeployMode.CLIENT);
            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(TestUtils.getClusterName(clusterName));
            engineClient = new SeaTunnelClient(clientConfig);

            JobConfig jobConfig = new JobConfig();
            jobConfig.setName("checkpoint-retention-ledger");
            job =
                    engineClient
                            .createExecutionContext(
                                    TestUtils.getResource(CONF_FILE), jobConfig, seaTunnelConfig)
                            .execute();
            final long jobId = job.getJobId();
            awaitJobStatus(coordinatorService, jobId, JobStatus.RUNNING);

            // ---- Phase 1: wait until the storage failure, its restore and two complete
            // retention blocks have all been observed. The ledgers are cumulative, so the
            // invariant below is asserted once against the full history instead of on every
            // poll: a phantom delete fails the test immediately and the evidence is never lost.
            Awaitility.await()
                    .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(200, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertFalse(
                                        RetentionLedgerStorage.rejectedCheckpointIds().isEmpty(),
                                        "the injected checkpoint storage failure must have been "
                                                + "exercised, but no write was rejected");
                                Assertions.assertTrue(
                                        RetentionLedgerStorage.storedCheckpointIds().size()
                                                >= MIN_PERSISTED_CHECKPOINTS,
                                        "waiting for "
                                                + MIN_PERSISTED_CHECKPOINTS
                                                + " persisted checkpoints, but only "
                                                + RetentionLedgerStorage.storedCheckpointIds()
                                                + " were written so far");
                                Assertions.assertTrue(
                                        RetentionLedgerStorage.deleteRequests().size()
                                                >= MIN_DELETE_REQUESTS,
                                        "waiting for "
                                                + MIN_DELETE_REQUESTS
                                                + " retention delete blocks, but only "
                                                + RetentionLedgerStorage.deleteRequests()
                                                + " were requested");
                                Assertions.assertTrue(
                                        pipelineOverview(checkpointMonitor, jobId)
                                                        .getCounts()
                                                        .getRestored()
                                                >= 1L,
                                        "the rejected checkpoint must have restored the pipeline: "
                                                + describe(checkpointMonitor, jobId));
                                Assertions.assertEquals(
                                        JobStatus.RUNNING,
                                        coordinatorService.getJobStatus(jobId),
                                        "a single storage write failure must not fail the job");
                            });

            // Retention must only ever delete checkpoint files that storage durably wrote. If
            // the coordinator records a name before storeCheckPoint() returns, a rejected write
            // leaves a phantom name that a later block hands to deleteCheckpointByStorageNames().
            // Both ledgers are cumulative and the coordinator keeps writing, so the two snapshots
            // cannot be taken atomically. Read the deletions first: every recorded delete is
            // causally after its own successful write, so a valid name present in the earlier
            // deletion snapshot must still be present in the later persisted snapshot. Reading the
            // writes first would let a later valid delete arrive without its write.
            List<RetentionLedgerStorage.DeleteRequest> deleteRequests =
                    new ArrayList<>(RetentionLedgerStorage.deleteRequests());
            List<Long> rejectedIds =
                    new ArrayList<>(RetentionLedgerStorage.rejectedCheckpointIds());
            Set<String> persistedNames =
                    new LinkedHashSet<>(RetentionLedgerStorage.storedStorageNames());
            for (RetentionLedgerStorage.DeleteRequest request : deleteRequests) {
                for (String storageName : request.getStorageNames()) {
                    Assertions.assertTrue(
                            persistedNames.contains(storageName),
                            "retention asked storage to delete the checkpoint file "
                                    + storageName
                                    + " which was never successfully persisted; persisted="
                                    + persistedNames
                                    + ", rejected="
                                    + rejectedIds
                                    + ", deleteRequests="
                                    + deleteRequests);
                }
            }
            assertDeleteBlocksAreOldestFirstAndUnique(deleteRequests);
            Assertions.assertTrue(
                    RetentionLedgerStorage.storeAttempts() > persistedNames.size(),
                    "the rejected write must still be visible as a store attempt");

            // ---- Phase 2: the delete blocks agree with what is actually readable in storage.
            Awaitility.await()
                    .atMost(60, TimeUnit.SECONDS)
                    .pollInterval(200, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                Set<Long> persistedSnapshot =
                                        new LinkedHashSet<>(
                                                RetentionLedgerStorage.storedCheckpointIds());
                                Set<Long> deleted = deletedCheckpointIds();
                                Set<Long> readable =
                                        readableCheckpointIds(checkpointStorage, jobId);
                                Assertions.assertTrue(
                                        Collections.disjoint(deleted, readable),
                                        "a checkpoint that retention deleted is still readable; "
                                                + "deleted="
                                                + deleted
                                                + ", readable="
                                                + readable);
                                Set<Long> retained = new LinkedHashSet<>(persistedSnapshot);
                                retained.removeAll(deleted);
                                Assertions.assertTrue(
                                        readable.containsAll(retained),
                                        "a retained checkpoint has no readable file; retained="
                                                + retained
                                                + ", readable="
                                                + readable);
                                Assertions.assertTrue(
                                        readable.size() <= 2 * MAX_RETAINED,
                                        "checkpoint files accumulate beyond one in-flight "
                                                + "retention block: readable="
                                                + readable);
                            });

            // ---- Phase 3: cancellation still wipes the job's checkpoint namespace.
            cancelJobBounded(engineClient, job);
            awaitJobStatus(coordinatorService, jobId, JobStatus.CANCELED);
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .pollInterval(200, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertTrue(
                                            getAllCheckpoints(checkpointStorage, jobId).isEmpty(),
                                            "cancelling the job must clean its checkpoint data"));
        } finally {
            try {
                cancelJobBounded(engineClient, job);
            } finally {
                try {
                    if (engineClient != null) {
                        engineClient.close();
                    }
                } catch (Throwable e) {
                    log.warn("Failed to close the engine client during cleanup", e);
                } finally {
                    try {
                        if (node != null) {
                            node.shutdown();
                        }
                    } catch (Throwable e) {
                        log.warn("Failed to shut down the member during cleanup", e);
                    } finally {
                        deleteRecursively(namespace);
                        RetentionLedgerStorage.reset(0);
                    }
                }
            }
        }
    }

    /**
     * A retention request must be non-empty and must never delete more than one configured block,
     * requests must be made oldest-first, and no storage name may be deleted twice. This is
     * asserted next to the persisted-name invariant so a "fix" that simply stops pruning cannot
     * pass the test. The exact cadence is deliberately not pinned: deleting one name as soon as the
     * queue exceeds the bound and deleting a full block at once are both valid retention policies.
     * The oldest-first and uniqueness checks compare the checkpoint ids derived from the recorded
     * names, because the queue order the coordinator maintains is completion order.
     */
    private static void assertDeleteBlocksAreOldestFirstAndUnique(
            List<RetentionLedgerStorage.DeleteRequest> deletes) {
        Set<Long> seen = new HashSet<>();
        long previousBlockMax = Long.MIN_VALUE;
        for (RetentionLedgerStorage.DeleteRequest request : deletes) {
            Assertions.assertEquals(
                    String.valueOf(PIPELINE_ID),
                    request.getPipelineId(),
                    "retention must only delete checkpoints of the reporting pipeline");
            Assertions.assertFalse(
                    request.getStorageNames().isEmpty(),
                    "a retention request must delete at least one checkpoint: " + request);
            Assertions.assertTrue(
                    request.getStorageNames().size() <= MAX_RETAINED,
                    "retention must never delete more than one configured block at a time: "
                            + request);
            List<Long> checkpointIds = request.getCheckpointIds();
            for (int i = 0; i < checkpointIds.size(); i++) {
                long checkpointId = checkpointIds.get(i);
                Assertions.assertTrue(
                        seen.add(checkpointId),
                        "the checkpoint file of "
                                + checkpointId
                                + " ("
                                + request.getStorageNames().get(i)
                                + ") was deleted twice; deleteRequests="
                                + deletes);
                Assertions.assertTrue(
                        checkpointId > previousBlockMax,
                        "retention must delete the oldest block first; checkpoint "
                                + checkpointId
                                + " ("
                                + request.getStorageNames().get(i)
                                + ") is not newer than the previous block's maximum "
                                + previousBlockMax
                                + "; deleteRequests="
                                + deletes);
            }
            previousBlockMax = Collections.max(checkpointIds);
        }
    }

    private static Set<Long> deletedCheckpointIds() {
        Set<Long> deleted = new LinkedHashSet<>();
        for (RetentionLedgerStorage.DeleteRequest request :
                RetentionLedgerStorage.deleteRequests()) {
            deleted.addAll(request.getCheckpointIds());
        }
        return deleted;
    }

    private static Set<Long> readableCheckpointIds(
            CheckpointStorage checkpointStorage, long jobId) {
        try {
            return checkpointStorage
                    .getCheckpointsByJobIdAndPipelineId(
                            String.valueOf(jobId), String.valueOf(PIPELINE_ID))
                    .stream()
                    .map(PipelineState::getCheckpointId)
                    .collect(Collectors.toCollection(LinkedHashSet::new));
        } catch (CheckpointStorageException e) {
            return Assertions.fail("Failed to list stored checkpoints of job " + jobId, e);
        }
    }

    private static List<PipelineState> getAllCheckpoints(
            CheckpointStorage checkpointStorage, long jobId) {
        try {
            return checkpointStorage.getAllCheckpoints(String.valueOf(jobId));
        } catch (CheckpointStorageException e) {
            return Assertions.fail("Failed to list checkpoints of job " + jobId, e);
        }
    }

    private static PipelineCheckpointOverview pipelineOverview(
            CheckpointMonitorService checkpointMonitor, long jobId) {
        Map<Integer, PipelineCheckpointOverview> pipelines =
                checkpointMonitor
                        .getOverview(jobId)
                        .map(CheckpointOverview::getPipelines)
                        .map(HashMap::new)
                        .orElseGet(HashMap::new);
        PipelineCheckpointOverview pipeline = pipelines.get(PIPELINE_ID);
        Assertions.assertNotNull(pipeline, "the job's pipeline must be reported: " + pipelines);
        return pipeline;
    }

    private static String describe(CheckpointMonitorService checkpointMonitor, long jobId) {
        return checkpointMonitor
                .getOverview(jobId)
                .map(CheckpointOverview::toString)
                .orElse("no checkpoint overview");
    }

    private static void awaitJobStatus(
            CoordinatorService coordinatorService, long jobId, JobStatus expectedStatus) {
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expectedStatus,
                                        coordinatorService.getJobStatus(jobId),
                                        "Unexpected job status for job " + jobId));
    }

    /**
     * Cancels the job on a bounded thread: a broken cluster must not be able to hang the test
     * through a client call that waits for a response without a timeout.
     */
    private static void cancelJobBounded(SeaTunnelClient engineClient, ClientJobProxy job) {
        if (engineClient == null || job == null) {
            return;
        }
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            executor.submit(
                            () -> {
                                try {
                                    engineClient.cancelJob(job.getJobId());
                                } catch (Throwable t) {
                                    log.warn("Job cancel request failed for {}", job.getJobId(), t);
                                }
                            })
                    .get(CLEANUP_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (Throwable e) {
            log.warn("Job cancel request did not complete for {}", job.getJobId(), e);
        } finally {
            executor.shutdownNow();
        }
    }

    private static void deleteRecursively(Path path) {
        if (path == null || !Files.exists(path)) {
            return;
        }
        try (Stream<Path> paths = Files.walk(path)) {
            List<Path> sorted =
                    paths.sorted(Comparator.reverseOrder()).collect(Collectors.toList());
            for (Path entry : new ArrayList<>(sorted)) {
                try {
                    Files.deleteIfExists(entry);
                } catch (Exception e) {
                    log.warn("Failed to delete {}", entry, e);
                }
            }
        } catch (Exception e) {
            log.warn("Failed to clean up checkpoint namespace {}", path, e);
        }
    }
}
