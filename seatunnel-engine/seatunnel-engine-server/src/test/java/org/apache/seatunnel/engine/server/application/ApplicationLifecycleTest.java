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

package org.apache.seatunnel.engine.server.application;

import org.apache.seatunnel.shade.com.typesafe.config.ConfigFactory;

import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.SeatunnelApplicationConfig;
import org.apache.seatunnel.engine.common.config.server.ApplicationOptions;
import org.apache.seatunnel.engine.common.config.server.CheckpointConfig;
import org.apache.seatunnel.engine.common.config.server.CheckpointStorageConfig;
import org.apache.seatunnel.engine.common.config.spec.ApplicationSpecification;
import org.apache.seatunnel.engine.common.config.spec.JobSpecification;
import org.apache.seatunnel.engine.common.config.spec.WorkerSpecification;
import org.apache.seatunnel.engine.common.job.JobResult;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.common.runtime.ApplicationStatus;
import org.apache.seatunnel.engine.common.runtime.DeployType;
import org.apache.seatunnel.engine.common.utils.PassiveCompletableFuture;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.dag.logical.LogicalDag;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.server.CoordinatorService;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.common.statestore.application.ApplicationJobStateStore;
import org.apache.seatunnel.engine.server.persistence.FileMapStoreFactory;
import org.apache.seatunnel.engine.server.resourcemanager.ApplicationResourceManager;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceEventHandler;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManagerDriver;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManagerFactory;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceID;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.MockedStatic;

import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import com.hazelcast.internal.serialization.Data;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/** Exercises application lifecycle against real master/worker engine instances and native jobs. */
@Timeout(120)
class ApplicationLifecycleTest {
    // The local-file storage plugin resolves every path from this directory and keeps no
    // process-scoped state, so each fixture owns its checkpoints without touching a shared
    // singleton (unlike the Hadoop storage plugin, which caches one filesystem per JVM).
    @TempDir static Path checkpoints;

    private static final String JOB =
            readJobConfig("/application_lifecycle_batch_fake_to_console.conf");

    @Test
    void executionTracksNativeCompletionWithoutOwningResources() throws Exception {
        SeaTunnelServer server = mock(SeaTunnelServer.class, RETURNS_DEEP_STUBS);
        CoordinatorService coordinator = server.getCoordinatorService();
        CompletableFuture<Void> submitted = new CompletableFuture<>();
        CompletableFuture<JobResult> nativeResult = new CompletableFuture<>();
        when(coordinator.submitJob(eq(73L), isNull(), eq(false)))
                .thenReturn(new PassiveCompletableFuture<>(submitted));
        when(coordinator.waitForJobComplete(73L))
                .thenReturn(new PassiveCompletableFuture<>(nativeResult));
        CompletableFuture<JobResult> execution =
                jobEnvironment(server).execute(new CompletableFuture<>());

        assertFalse(execution.isDone());
        verify(coordinator, never()).waitForJobComplete(73L);
        submitted.complete(null);
        assertFalse(execution.isDone());
        JobResult result = new JobResult(JobStatus.FINISHED, null);
        nativeResult.complete(result);
        assertSame(result, execution.get(5, TimeUnit.SECONDS));
        verify(coordinator, never()).getResourceManager();
        verify(coordinator, never()).cancelJob(73L);
    }

    @Test
    void cancellationBeforeSubmissionAcknowledgementCancelsTheAcceptedJob() throws Exception {
        SeaTunnelServer server = mock(SeaTunnelServer.class, RETURNS_DEEP_STUBS);
        CoordinatorService coordinator = server.getCoordinatorService();
        CompletableFuture<Void> submitted = new CompletableFuture<>();
        CompletableFuture<JobResult> nativeResult = new CompletableFuture<>();
        when(coordinator.submitJob(eq(73L), isNull(), eq(false)))
                .thenReturn(new PassiveCompletableFuture<>(submitted));
        when(coordinator.waitForJobComplete(73L))
                .thenReturn(new PassiveCompletableFuture<>(nativeResult));
        when(coordinator.cancelJob(73L))
                .thenReturn(
                        new PassiveCompletableFuture<>(CompletableFuture.completedFuture(null)));
        CompletableFuture<Void> cancellation = new CompletableFuture<>();
        CompletableFuture<JobResult> execution = jobEnvironment(server).execute(cancellation);

        cancellation.complete(null);
        verify(coordinator, never()).cancelJob(73L);
        submitted.complete(null);
        verify(coordinator).cancelJob(73L);
        assertFalse(execution.isDone(), "Cancellation acknowledgement is not job termination");
        nativeResult.complete(new JobResult(JobStatus.CANCELED, null));
        assertEquals(JobStatus.CANCELED, execution.get(5, TimeUnit.SECONDS).getStatus());
    }

    @Test
    void submissionFailureIsPropagatedWithoutWaitingForAnUnknownJob() {
        SeaTunnelServer server = mock(SeaTunnelServer.class, RETURNS_DEEP_STUBS);
        CoordinatorService coordinator = server.getCoordinatorService();
        CompletableFuture<Void> submitted = new CompletableFuture<>();
        when(coordinator.submitJob(eq(73L), isNull(), eq(false)))
                .thenReturn(new PassiveCompletableFuture<>(submitted));
        CompletableFuture<JobResult> execution =
                jobEnvironment(server).execute(new CompletableFuture<>());
        IllegalStateException failure = new IllegalStateException("submission rejected");
        submitted.completeExceptionally(failure);
        assertSame(failure, assertThrows(ExecutionException.class, execution::get).getCause());
        verify(coordinator, never()).waitForJobComplete(73L);
    }

    @Test
    void cancellationBeforeExecutionDoesNotSubmit() {
        SeaTunnelServer server = mock(SeaTunnelServer.class, RETURNS_DEEP_STUBS);
        ApplicationJobExecutionEnvironment environment = jobEnvironment(server);
        assertThrows(
                CancellationException.class,
                () -> environment.execute(CompletableFuture.completedFuture(null)));
        verify(server.getCoordinatorService(), never()).submitJob(eq(73L), any(), eq(false));
    }

    private ApplicationJobExecutionEnvironment jobEnvironment(SeaTunnelServer server) {
        ApplicationJobExecutionEnvironment environment =
                spy(
                        new ApplicationJobExecutionEnvironment(
                                new JobConfig(), ConfigFactory.empty(), server, 73L, null));
        doReturn(mock(LogicalDag.class)).when(environment).getLogicalDag();
        // Keep serialization outside these submission-order tests.
        when(server.getNodeEngine().toData(any())).thenReturn(null);
        return environment;
    }

    @Test
    void runsNativeBatchOnAnIsolatedWorkerAndCleansResources() throws Exception {
        LocalDriver driver = new LocalDriver();
        run(JOB, driver, 30000);
        assertEquals(ApplicationStatus.SUCCEEDED, driver.finalStatus);
        assertEquals(1, driver.requests);
        assertEquals(1, driver.releases);
        assertNotNull(driver.worker);
        assertFalse(driver.worker.getLifecycleService().isRunning());
        assertTrue(driver.closed);
    }

    private SeaTunnelServer applicationMaster(ApplicationResourceManager<?> resources)
            throws InterruptedException {
        SeaTunnelServer server = mock(SeaTunnelServer.class, RETURNS_DEEP_STUBS);
        when(server.awaitCoordinatorService(anyLong()).getResourceManager()).thenReturn(resources);
        when(resources.getApplicationId()).thenReturn("multi-job");
        when(resources.getFailureFuture()).thenReturn(new CompletableFuture<>());
        when(server.getClassLoaderService()).thenReturn(null);
        when(server.getSeaTunnelConfig()).thenReturn(engineConfig());
        when(server.getNodeEngine().toData(any())).thenReturn(mock(Data.class));
        return server;
    }

    @Test
    void preparesManyJobsConcurrentlyBeforeSubmittingAny() throws Exception {
        ApplicationResourceManager<?> resources = mock(ApplicationResourceManager.class);
        SeaTunnelServer server = applicationMaster(resources);
        CoordinatorService coordinator = server.getCoordinatorService();
        List<JobSpecification> jobs =
                LongStream.rangeClosed(1, 32)
                        .mapToObj(id -> new JobSpecification(id, JOB, null))
                        .collect(Collectors.toList());
        ApplicationSpecification specification =
                specification(JOB, 30000).toBuilder().jobs(jobs).build();
        CountDownLatch concurrent = new CountDownLatch(2);
        AtomicInteger prepared = new AtomicInteger();
        AtomicInteger active = new AtomicInteger();
        AtomicInteger peak = new AtomicInteger();
        Data payload = mock(Data.class);
        when(server.getNodeEngine().toData(any()))
                .thenAnswer(
                        invocation -> {
                            peak.accumulateAndGet(active.incrementAndGet(), Math::max);
                            concurrent.countDown();
                            assertTrue(
                                    concurrent.await(10, TimeUnit.SECONDS),
                                    "DAG preparation is serialized");
                            active.decrementAndGet();
                            prepared.incrementAndGet();
                            return payload;
                        });
        when(coordinator.submitJob(anyLong(), eq(payload), eq(false)))
                .thenAnswer(
                        invocation -> {
                            assertEquals(jobs.size(), prepared.get());
                            return new PassiveCompletableFuture<>(
                                    CompletableFuture.completedFuture(null));
                        });
        when(coordinator.waitForJobComplete(anyLong()))
                .thenReturn(
                        new PassiveCompletableFuture<>(
                                CompletableFuture.completedFuture(
                                        new JobResult(JobStatus.FINISHED))));
        new ApplicationJobManager(server, specification).run();
        assertTrue(peak.get() >= 2 && peak.get() <= 8);
        verify(coordinator, times(jobs.size())).submitJob(anyLong(), eq(payload), eq(false));
        verify(resources).finish(eq(ApplicationStatus.SUCCEEDED), any());
    }

    @Test
    void missingCheckpointInterruptsSlowPreparationWithoutSubmittingAnyJob() throws Exception {
        ApplicationResourceManager<?> resources = mock(ApplicationResourceManager.class);
        SeaTunnelServer server = applicationMaster(resources);
        ApplicationSpecification specification =
                specification(JOB, 30000)
                        .toBuilder()
                        .jobs(
                                List.of(
                                        new JobSpecification(11, JOB, 1L),
                                        new JobSpecification(12, JOB, 2L)))
                        .build();
        CountDownLatch reading = new CountDownLatch(1);
        CountDownLatch interrupted = new CountDownLatch(1);
        when(server.getCheckpointService()
                        .getLatestCheckpointData(anyString(), eq(RestoreMode.CHECKPOINT)))
                .thenAnswer(
                        invocation -> {
                            if ("1".equals(invocation.getArgument(0))) {
                                reading.countDown();
                                try {
                                    new CountDownLatch(1).await(15, TimeUnit.SECONDS);
                                    throw new AssertionError("The slow read was not interrupted");
                                } catch (InterruptedException e) {
                                    interrupted.countDown();
                                    throw e;
                                }
                            }
                            assertTrue(reading.await(10, TimeUnit.SECONDS));
                            return List.of();
                        });
        IllegalArgumentException failure =
                assertThrows(
                        IllegalArgumentException.class,
                        () -> new ApplicationJobManager(server, specification).run());
        assertTrue(failure.getMessage().contains("restoreSourceJobId=2"));
        assertTrue(interrupted.await(5, TimeUnit.SECONDS));
        verify(server.getCoordinatorService(), never()).submitJob(anyLong(), any(), eq(false));
        verifyNoInteractions(server.getEngineContext().getStateStores().applicationJobStateStore());
        verify(resources).stopApplicationWorkers();
        verify(resources).finish(eq(ApplicationStatus.FAILED), any());
        verify(resources).close();
    }

    @Test
    void laterJobFailureCancelsUnfinishedJobBeforeReleasingSharedWorkers() throws Exception {
        ApplicationResourceManager<?> resources = mock(ApplicationResourceManager.class);
        SeaTunnelServer server = applicationMaster(resources);
        CoordinatorService coordinator = server.getCoordinatorService();
        ApplicationSpecification specification =
                specification(JOB, 30000)
                        .toBuilder()
                        .jobs(
                                List.of(
                                        new JobSpecification(71, JOB, null),
                                        new JobSpecification(72, JOB, null)))
                        .build();
        CompletableFuture<JobResult> streaming = new CompletableFuture<>();
        when(coordinator.submitJob(anyLong(), any(), eq(false)))
                .thenReturn(
                        new PassiveCompletableFuture<>(CompletableFuture.completedFuture(null)));
        when(coordinator.waitForJobComplete(71L))
                .thenReturn(new PassiveCompletableFuture<>(streaming));
        when(coordinator.waitForJobComplete(72L))
                .thenReturn(
                        new PassiveCompletableFuture<>(
                                CompletableFuture.completedFuture(
                                        new JobResult(JobStatus.FAILED, "sink failed"))));
        when(coordinator.cancelJob(71L))
                .thenAnswer(
                        invocation -> {
                            streaming.complete(new JobResult(JobStatus.CANCELED));
                            return new PassiveCompletableFuture<>(
                                    CompletableFuture.completedFuture(null));
                        });
        Exception failure =
                assertThrows(
                        IllegalStateException.class,
                        () -> new ApplicationJobManager(server, specification).run());
        assertTrue(failure.getMessage().contains("72"));
        assertTrue(failure.getMessage().contains("sink failed"));
        assertEquals(JobStatus.CANCELED, streaming.getNow(null).getStatus());
        verify(resources).stopApplicationWorkers();
        verify(resources).finish(eq(ApplicationStatus.FAILED), any());
        verify(resources).close();
    }

    @Test
    void freshAndCheckpointSubmissionsNeverReadPreviousApplications() throws Exception {
        ApplicationJobStateStore store = mock(ApplicationJobStateStore.class);
        ApplicationSpecification submission =
                specification(JOB, 30000)
                        .toBuilder()
                        .jobs(
                                List.of(
                                        new JobSpecification(11L, JOB, null),
                                        new JobSpecification(12L, JOB, 42L)))
                        .build();
        List<JobSpecification> jobs = ApplicationJobManager.resolveJobs(submission, store);
        assertSame(submission.getJobs(), jobs);
        assertNull(jobs.get(0).getRestoreJobId());
        assertEquals(Long.valueOf(42), jobs.get(1).getRestoreJobId());
        verifyNoInteractions(store);
    }

    @Test
    void recoversByIdWithoutNamesAndSkipsOnlyFinishedJobs() throws Exception {
        ApplicationJobStateStore store = mock(ApplicationJobStateStore.class);
        ApplicationSpecification spec =
                specification(JOB, 30000)
                        .toBuilder()
                        .jobs(
                                List.of(
                                        new JobSpecification(11L, JOB, null),
                                        new JobSpecification(12L, JOB, null),
                                        new JobSpecification(
                                                13L, "env { token = ${RUNTIME_SECRET} }", null)))
                        .build();
        when(store.getJobs("previous")).thenReturn(spec.getJobs());
        when(store.getResult("previous", 12L)).thenReturn(JobStatus.FINISHED);
        when(store.getResult("previous", 13L)).thenReturn(JobStatus.SAVEPOINT_DONE);
        ApplicationSpecification restart =
                spec.toBuilder()
                        .restoreApplicationId("previous")
                        .jobs(List.of(new JobSpecification(21L, JOB, null)))
                        .build();
        List<JobSpecification> jobs = ApplicationJobManager.resolveJobs(restart, store);
        assertEquals(3, jobs.size());
        assertEquals(Long.valueOf(11), jobs.get(0).getRestoreJobId());
        assertTrue(jobs.get(0).getJobId() != 11L);
        assertEquals(Long.valueOf(13), jobs.get(1).getRestoreJobId());
        assertEquals(13L, jobs.get(1).getJobId());
        assertEquals("env { token = ${RUNTIME_SECRET} }", jobs.get(1).getJobConfig());
        assertEquals(21L, jobs.get(2).getJobId());
        assertNull(jobs.get(2).getRestoreJobId());
        when(store.getResult("previous", 11L)).thenReturn(JobStatus.FINISHED);
        when(store.getResult("previous", 13L)).thenReturn(JobStatus.FINISHED);
        assertEquals(restart.getJobs(), ApplicationJobManager.resolveJobs(restart, store));
        ApplicationSpecification emptyRestart = restart.toBuilder().jobs(List.of()).build();
        assertThrows(
                IllegalArgumentException.class,
                () -> ApplicationJobManager.resolveJobs(emptyRestart, store));
        assertThrows(
                IOException.class,
                () ->
                        ApplicationJobManager.resolveJobs(
                                restart.toBuilder().restoreApplicationId("missing").build(),
                                store));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        ApplicationJobManager.resolveJobs(
                                restart.toBuilder()
                                        .jobs(List.of(new JobSpecification(12L, JOB, null)))
                                        .build(),
                                store));
        JobSpecification repeated = spec.getJobs().get(0);
        when(store.getJobs("previous")).thenReturn(List.of(repeated, repeated));
        IOException duplicate =
                assertThrows(
                        IOException.class, () -> ApplicationJobManager.resolveJobs(restart, store));
        assertTrue(duplicate.getMessage().contains("Duplicate job 11"));
    }

    @Test
    void runsTwoNativeBatchJobsOnTheSameWorker() throws Exception {
        LocalDriver driver = new LocalDriver("multi-batch");
        ApplicationSpecification spec =
                specification(JOB, 30000, Map.of(ApplicationOptions.WORKER_SLOTS.key(), "6"))
                        .toBuilder()
                        .jobs(
                                List.of(
                                        new JobSpecification(81, JOB, null),
                                        new JobSpecification(82, JOB, null)))
                        .build();
        runApplication("multi-batch", spec, driver, engineConfig());
        assertEquals(ApplicationStatus.SUCCEEDED, driver.finalStatus);
        assertEquals(1, driver.requests);
        assertEquals(1, driver.releases);
        assertTrue(driver.closed);
    }

    @Test
    void cleanupFailureKeepsTheSuccessfulOutcome() throws Exception {
        LocalDriver driver =
                new LocalDriver() {
                    @Override
                    public CompletableFuture<Void> releaseWorker(ResourceID registration) {
                        super.releaseWorker(registration);
                        CompletableFuture<Void> result = new CompletableFuture<>();
                        result.completeExceptionally(
                                new IllegalStateException("release acknowledgment failed"));
                        return result;
                    }
                };
        // The native job already committed; a cleanup failure must not turn the published
        // application status into FAILED, which would make orchestrators re-run the batch.
        run(JOB, driver, 30000);
        assertEquals(ApplicationStatus.SUCCEEDED, driver.finalStatus);
        assertTrue(driver.closed);
    }

    @Test
    void errorDuringExecutionKeepsTheOriginalFailureAndCleansUp() throws Exception {
        SeaTunnelServer server = mock(SeaTunnelServer.class);
        CoordinatorService coordinator = mock(CoordinatorService.class);
        ApplicationResourceManager<?> resources = mock(ApplicationResourceManager.class);
        when(server.awaitCoordinatorService(anyLong())).thenReturn(coordinator);
        when(coordinator.getResourceManager()).thenReturn(resources);
        StackOverflowError failure = new StackOverflowError("worker registration failed");
        doThrow(failure).when(resources).awaitWorkerRegistration();

        ApplicationJobManager manager =
                new ApplicationJobManager(server, specification(JOB, 30000));
        // A JVM Error must reach the caller unchanged instead of a synthetic "job did not
        // complete" failure, and resource cleanup must still run.
        assertSame(failure, assertThrows(StackOverflowError.class, manager::run));
        verify(resources).stopApplicationWorkers();
        verify(resources)
                .finish(
                        eq(ApplicationStatus.FAILED),
                        eq("java.lang.StackOverflowError: worker registration failed"));
        verify(resources).close();
    }

    @Test
    void malformedJobFailsAndCleansWorker() throws Exception {
        LocalDriver driver = new LocalDriver();
        ApplicationSpecification valid = specification(JOB, 30000);
        ApplicationSpecification malformed = valid.toBuilder().jobConfig("not valid {").build();
        assertThrows(
                Exception.class,
                () -> runApplication("test-application", malformed, driver, engineConfig()));
        assertEquals(ApplicationStatus.FAILED, driver.finalStatus);
        // The malformed job fails before the asynchronously provisioned worker finishes joining,
        // so cleanup closes the driver instead of releasing a worker registration; releasing a
        // registered worker is covered by the other failure tests.
        assertTrue(driver.closed, "The failed application must close its resource driver");
        assertTrue(
                driver.worker == null || !driver.worker.getLifecycleService().isRunning(),
                "The failed application must not leave a running worker behind");
    }

    @Test
    void executionFailureKeepsCleanupFailureSuppressed() throws Exception {
        LocalDriver driver =
                new LocalDriver("failed-with-cleanup") {
                    @Override
                    public CompletableFuture<Void> releaseWorker(ResourceID registration) {
                        super.releaseWorker(registration);
                        CompletableFuture<Void> failed = new CompletableFuture<>();
                        failed.completeExceptionally(
                                new IllegalStateException("cleanup acknowledgment failed"));
                        return failed;
                    }
                };
        ApplicationSpecification restore =
                specification(JOB, 30000).toBuilder().restoreJobId(42L).build();
        Exception failure =
                assertThrows(
                        Exception.class,
                        () ->
                                runApplication(
                                        "failed-with-cleanup", restore, driver, engineConfig()));
        assertTrue(failure.getMessage().contains("No checkpoint found"));
        assertTrue(
                java.util.Arrays.stream(failure.getSuppressed())
                        .anyMatch(
                                suppressed ->
                                        suppressed
                                                .getMessage()
                                                .contains("cleanup acknowledgment failed")));
        assertEquals(ApplicationStatus.FAILED, driver.finalStatus);
        assertTrue(driver.closed);
    }

    @Test
    void missingCheckpointFailsWithoutExecutingFreshJob() throws Exception {
        ApplicationSpecification restore =
                specification(JOB, 30000)
                        .toBuilder()
                        .jobs(
                                List.of(
                                        new JobSpecification(41L, JOB, null),
                                        new JobSpecification(43L, JOB, 42L)))
                        .build();
        LocalDriver driver = new LocalDriver("missing-checkpoint");
        Exception failure =
                assertThrows(
                        Exception.class,
                        () ->
                                runApplication(
                                        "missing-checkpoint", restore, driver, engineConfig()));
        assertTrue(failure.getMessage().contains("No checkpoint found"));
        assertEquals(ApplicationStatus.FAILED, driver.finalStatus);
        assertEquals(1, driver.releases);
        assertTrue(driver.closed);
    }

    @Test
    @DisabledOnOs(
            value = OS.WINDOWS,
            disabledReason = "Local Hadoop checkpoint storage requires winutils on Windows")
    void restoresPersistentCheckpointAfterOriginalApplicationStops() throws Exception {
        String streamingJob =
                readJobConfig("/application_lifecycle_streaming_fake_to_console.conf");
        ApplicationSpecification source = specification(streamingJob, 30000);
        List<Long> sourceCheckpoints =
                runUntilCheckpoints(source, checkpoints, ApplicationStatus.FAILED);
        long lastSourceCheckpoint = Collections.max(sourceCheckpoints);

        ApplicationSpecification restored =
                specification(streamingJob, 30000)
                        .toBuilder()
                        .restoreJobId(source.getJobId())
                        .build();
        List<Long> restoredCheckpoints =
                runUntilCheckpoints(restored, checkpoints, ApplicationStatus.CANCELED);
        assertTrue(
                Collections.min(restoredCheckpoints) > lastSourceCheckpoint,
                "The new application must continue the persisted checkpoint sequence");
        assertFalse(checkpointIds(checkpoints.resolve(Long.toString(source.getJobId()))).isEmpty());
    }

    @Test
    @Timeout(180)
    @DisabledOnOs(
            value = OS.WINDOWS,
            disabledReason = "Local Hadoop checkpoint storage requires winutils on Windows")
    void restoresBothUnnamedStreamingJobsUsingOnlyThePreviousApplicationId() throws Exception {
        String stream = readJobConfig("/application_lifecycle_streaming_fake_to_console.conf");
        Map<String, String> options = Map.of(ApplicationOptions.WORKER_SLOTS.key(), "6");
        ApplicationSpecification first =
                specification(stream, 30000, options)
                        .toBuilder()
                        .jobs(
                                List.of(
                                        new JobSpecification(101L, stream, null),
                                        new JobSpecification(102L, stream, null)))
                        .build();
        runStreams("streams", first, 2, ApplicationStatus.FAILED);
        ApplicationSpecification restored =
                specification(stream, 30000, options)
                        .toBuilder()
                        .jobs(List.of())
                        .restoreApplicationId("streams")
                        .build();
        List<JobSpecification> jobs =
                runStreams("resumed", restored, 2, ApplicationStatus.CANCELED);
        for (int i = 0; i < 2; i++) {
            JobSpecification job = jobs.get(i);
            assertEquals(first.getJobs().get(i).getJobId(), job.getRestoreJobId().longValue());
            List<Long> oldIds =
                    checkpointIds(checkpoints.resolve(job.getRestoreJobId().toString()));
            List<Long> newIds = checkpointIds(checkpoints.resolve(Long.toString(job.getJobId())));
            assertTrue(
                    Collections.min(newIds) > Collections.max(oldIds),
                    "Each job must resume its own checkpoint sequence");
        }
    }

    @Test
    @Timeout(180)
    @DisabledOnOs(
            value = OS.WINDOWS,
            disabledReason = "Local Hadoop checkpoint storage requires winutils on Windows")
    void resumesSavepointsAndStartsAnAdditionalJob() throws Exception {
        String stream = readJobConfig("/application_lifecycle_streaming_fake_to_console.conf");
        Map<String, String> options = Map.of(ApplicationOptions.WORKER_SLOTS.key(), "9");
        ApplicationSpecification first =
                specification(stream, 30000, options)
                        .toBuilder()
                        .jobs(
                                List.of(
                                        new JobSpecification(111L, stream, null),
                                        new JobSpecification(112L, stream, null)))
                        .build();
        runStreams("savepoints", first, 2, ApplicationStatus.SUCCEEDED);
        ApplicationSpecification restored =
                specification(stream, 30000, options)
                        .toBuilder()
                        .jobs(List.of(new JobSpecification(113L, stream, null)))
                        .restoreApplicationId("savepoints")
                        .build();
        List<JobSpecification> jobs =
                runStreams("appended", restored, 3, ApplicationStatus.CANCELED);
        assertEquals(Long.valueOf(111), jobs.get(0).getRestoreJobId());
        assertEquals(Long.valueOf(112), jobs.get(1).getRestoreJobId());
        assertNull(jobs.get(2).getRestoreJobId());
        assertEquals(
                List.of(111L, 112L, 113L),
                jobs.stream().map(JobSpecification::getJobId).collect(Collectors.toList()));
    }

    private boolean allJobsCheckpointed(List<JobSpecification> jobs, int count) throws IOException {
        if (jobs.size() != count) {
            return false;
        }
        for (JobSpecification job : jobs) {
            if (checkpointIds(checkpoints.resolve(Long.toString(job.getJobId()))).size() < 2) {
                return false;
            }
        }
        return true;
    }

    private List<Long> runUntilCheckpoints(
            ApplicationSpecification specification,
            Path checkpointRoot,
            ApplicationStatus expectedStatus)
            throws Exception {
        runStreams("checkpoint-" + specification.getJobId(), specification, 1, expectedStatus);
        return checkpointIds(checkpointRoot.resolve(Long.toString(specification.getJobId())));
    }

    private List<JobSpecification> runStreams(
            String id,
            ApplicationSpecification specification,
            int count,
            ApplicationStatus expected)
            throws Exception {
        LocalDriver driver = new LocalDriver(id);
        AtomicReference<Exception> outcome = new AtomicReference<>();
        Thread application =
                new Thread(
                        () -> {
                            try {
                                SeaTunnelConfig config = engineConfig();
                                FileMapStoreFactory.configureApplicationPersistence(
                                        config.getHazelcastConfig(),
                                        checkpoints.resolve("imap").toString(),
                                        specification.getRestoreApplicationId() != null);
                                runApplication(id, specification, driver, config);
                            } catch (Exception failure) {
                                outcome.set(failure);
                            }
                        });
        List<JobSpecification> jobs = List.of();
        application.start();
        try {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
            while (!allJobsCheckpointed(jobs, count)
                    && application.isAlive()
                    && System.nanoTime() < deadline) {
                TimeUnit.MILLISECONDS.sleep(100);
                if (jobs.isEmpty() && driver.server != null) {
                    jobs =
                            driver.server
                                    .getEngineContext()
                                    .getStateStores()
                                    .applicationJobStateStore()
                                    .getJobs(id);
                }
            }
            if (outcome.get() != null) {
                throw outcome.get();
            }
            assertTrue(
                    allJobsCheckpointed(jobs, count),
                    "Application did not persist two completed checkpoints");
            ApplicationJobStateStore state =
                    driver.server.getEngineContext().getStateStores().applicationJobStateStore();
            for (JobSpecification job : jobs) {
                assertNull(
                        state.getResult(id, job.getJobId()),
                        "A reused Job ID must not inherit a previous application's successful result");
            }
            if (expected == ApplicationStatus.FAILED) {
                driver.events.onWorkerTerminated(
                        new ResourceID("local-worker"), "simulated platform failure");
                application.join(30000);
            } else if (expected == ApplicationStatus.SUCCEEDED) {
                for (JobSpecification job : jobs) {
                    driver.server
                            .getCoordinatorService()
                            .savePoint(job.getJobId())
                            .get(20, TimeUnit.SECONDS);
                }
                application.join(30000);
            }
        } finally {
            application.interrupt();
            application.join(30000);
        }
        assertFalse(application.isAlive());
        assertEquals(expected, driver.finalStatus, String.valueOf(outcome.get()));
        assertEquals(expected == ApplicationStatus.SUCCEEDED, outcome.get() == null);
        assertTrue(driver.closed);
        return jobs;
    }

    private List<Long> checkpointIds(Path directory) throws IOException {
        if (!Files.isDirectory(directory)) {
            return Collections.emptyList();
        }
        try (Stream<Path> files = Files.list(directory)) {
            return files.map(path -> path.getFileName().toString())
                    .filter(name -> name.endsWith(".ser"))
                    .map(
                            name ->
                                    Long.parseLong(
                                            name.substring(
                                                    name.lastIndexOf('-') + 1, name.length() - 4)))
                    .collect(Collectors.toList());
        }
    }

    @Test
    void serverEntryPointOnlyCreatesTheConfiguredServer() {
        try (MockedStatic<SeaTunnelServerStarter> starter =
                mockStatic(SeaTunnelServerStarter.class)) {
            starter.when(() -> SeaTunnelServerStarter.main(any(String[].class)))
                    .thenCallRealMethod();
            SeaTunnelServerStarter.main(new String[0]);
            starter.verify(SeaTunnelServerStarter::createHazelcastInstance);
            starter.verify(() -> SeaTunnelServerStarter.main(any(String[].class)));
            starter.verifyNoMoreInteractions();
        }
    }

    @Test
    void applicationWorkerIsStoppedByItsOwner() throws Exception {
        String applicationId = "worker-lifecycle-" + UUID.randomUUID();
        String clusterName = SeatunnelApplicationConfig.clusterName(applicationId);
        SeaTunnelConfig masterConfig = engineConfig();
        SeatunnelApplicationConfig.configure(masterConfig, clusterName, null, 2);
        HazelcastInstance master = SeaTunnelServerStarter.createHazelcastInstance(masterConfig);
        HazelcastInstance worker = null;
        try {
            String address =
                    master.getCluster().getLocalMember().getAddress().getHost()
                            + ":"
                            + master.getCluster().getLocalMember().getAddress().getPort();
            SeaTunnelConfig workerConfig = engineConfig();
            worker = startWorker(clusterName, address, 2, workerConfig);
            assertEquals(
                    "true",
                    workerConfig
                            .getHazelcastConfig()
                            .getProperty("hazelcast.shutdownhook.enabled"));
            assertEquals(
                    "GRACEFUL",
                    workerConfig.getHazelcastConfig().getProperty("hazelcast.shutdownhook.policy"));
            assertTrue(worker.getCluster().getLocalMember().isLiteMember());
            assertEquals(2, worker.getCluster().getMembers().size());
            assertEquals(2, workerConfig.getEngineConfig().getSlotServiceConfig().getSlotNum());
            assertTrue(worker.getLifecycleService().isRunning());
            assertTrue(master.getLifecycleService().isRunning());
            assertTrue(worker.getLifecycleService().isRunning());
            worker.shutdown();
            assertFalse(worker.getLifecycleService().isRunning());
            assertTrue(master.getLifecycleService().isRunning());
        } finally {
            if (worker != null) {
                worker.shutdown();
            }
            master.shutdown();
        }
    }

    @Test
    void allocationFailureIsReportedAndDriverIsClosed() throws Exception {
        LocalDriver driver =
                new LocalDriver() {
                    @Override
                    public CompletableFuture<ResourceID> requestWorker(
                            WorkerSpecification specification) {
                        CompletableFuture<ResourceID> failed = new CompletableFuture<>();
                        failed.completeExceptionally(
                                new IllegalStateException("allocation rejected"));
                        return failed;
                    }
                };
        Exception failure = assertThrows(Exception.class, () -> run(JOB, driver, 30000));
        assertTrue(failure.getMessage().contains("allocation rejected"));
        assertTrue(driver.closed);
    }

    @Test
    void canceledAllocationThatLaunchesLateIsDrainedBeforeMasterStops() throws Exception {
        CompletableFuture<ResourceID> pending = new CompletableFuture<>();
        AtomicReference<Supplier<String>> masterAddress = new AtomicReference<>();
        AtomicReference<ResourceEventHandler<ResourceID>> events = new AtomicReference<>();
        AtomicReference<HazelcastInstance> lateWorker = new AtomicReference<>();
        AtomicBoolean joinedExistingMaster = new AtomicBoolean();
        AtomicBoolean futureWasCanceledBeforeLaunch = new AtomicBoolean();
        LocalDriver driver =
                new LocalDriver() {
                    @Override
                    public void initialize(
                            ResourceEventHandler<ResourceID> publisher,
                            ScheduledExecutorService mainThreadExecutor,
                            Executor ioExecutor,
                            Supplier<String> address) {
                        super.initialize(publisher, mainThreadExecutor, ioExecutor, address);
                        masterAddress.set(address);
                        events.set(publisher);
                    }

                    @Override
                    public CompletableFuture<ResourceID> requestWorker(
                            WorkerSpecification specification) {
                        events.get()
                                .onError(
                                        new IllegalStateException(
                                                "stop while allocation is pending"));
                        return pending;
                    }

                    @Override
                    public void stopWorkers() {
                        futureWasCanceledBeforeLaunch.set(pending.isCancelled());
                        // Model a create accepted by the platform just before its future was
                        // canceled.
                        HazelcastInstance worker =
                                startWorker(
                                        SeatunnelApplicationConfig.clusterName("test-application"),
                                        masterAddress.get().get(),
                                        2,
                                        engineConfig());
                        lateWorker.set(worker);
                        joinedExistingMaster.set(
                                worker.getCluster().getMembers().stream()
                                        .anyMatch(member -> !member.isLiteMember()));
                        pending.complete(new ResourceID("late-worker"));
                        worker.shutdown();
                    }

                    @Override
                    public void close() {
                        super.close();
                        if (lateWorker.get() != null) {
                            lateWorker.get().shutdown();
                        }
                    }
                };
        Exception failure = assertThrows(Exception.class, () -> run(JOB, driver, 30000));
        assertTrue(failure.getMessage().contains("stop while allocation is pending"));
        assertTrue(futureWasCanceledBeforeLaunch.get());
        assertTrue(
                joinedExistingMaster.get(),
                "Master must remain available until pending allocations are drained");
        assertFalse(lateWorker.get().getLifecycleService().isRunning());
        assertTrue(driver.closed);
    }

    @Test
    void driverInitializationIsBoundedByTheStartupTimeout() throws Exception {
        AtomicBoolean initializationStopped = new AtomicBoolean();
        LocalDriver driver =
                new LocalDriver() {
                    @Override
                    public void initialize(
                            ResourceEventHandler<ResourceID> events,
                            ScheduledExecutorService mainThreadExecutor,
                            Executor ioExecutor,
                            Supplier<String> masterAddress) {
                        try {
                            new CountDownLatch(1).await();
                        } catch (InterruptedException e) {
                            initializationStopped.set(true);
                            Thread.currentThread().interrupt();
                        }
                    }
                };
        Exception failure = assertThrows(Exception.class, () -> run(JOB, driver, 500));
        assertTrue(failure.getMessage().contains("Timed out"));
        assertTrue(initializationStopped.get());
        assertTrue(driver.closed);
        assertEquals(ApplicationStatus.FAILED, driver.finalStatus);
    }

    @Test
    void pendingAllocationTimesOutAndIsCanceled() throws Exception {
        CompletableFuture<ResourceID> pending = new CompletableFuture<>();
        LocalDriver driver =
                new LocalDriver() {
                    @Override
                    public CompletableFuture<ResourceID> requestWorker(
                            WorkerSpecification specification) {
                        return pending;
                    }
                };
        Exception failure = assertThrows(Exception.class, () -> run(JOB, driver, 5000));
        assertTrue(failure.getMessage().contains("Timed out"));
        assertTrue(pending.isCancelled());
        assertTrue(driver.closed);
    }

    @Test
    void interruptedApplicationPublishesCanceledAndCleansPendingAllocation() throws Exception {
        CountDownLatch requested = new CountDownLatch(1);
        CompletableFuture<ResourceID> pending = new CompletableFuture<>();
        LocalDriver driver =
                new LocalDriver("interrupted") {
                    @Override
                    public CompletableFuture<ResourceID> requestWorker(
                            WorkerSpecification specification) {
                        requested.countDown();
                        return pending;
                    }
                };
        ApplicationSpecification specification = specification(JOB, 30000);
        AtomicBoolean interruptRestored = new AtomicBoolean();
        AtomicReference<Exception> outcome = new AtomicReference<>();
        Thread application =
                new Thread(
                        () -> {
                            try {
                                runApplication(
                                        "interrupted", specification, driver, engineConfig());
                            } catch (Exception failure) {
                                outcome.set(failure);
                                interruptRestored.set(Thread.currentThread().isInterrupted());
                            }
                        });
        application.start();
        try {
            assertTrue(requested.await(30, TimeUnit.SECONDS));
            application.interrupt();
            application.join(30000);
            assertFalse(application.isAlive());
            assertTrue(outcome.get() instanceof InterruptedException);
            assertTrue(interruptRestored.get());
            assertEquals(ApplicationStatus.CANCELED, driver.finalStatus);
            assertTrue(pending.isCancelled());
            assertTrue(driver.closed);
        } finally {
            application.interrupt();
            application.join(30000);
        }
    }

    private void run(String config, LocalDriver driver, long timeout) throws Exception {
        runApplication("test-application", specification(config, timeout), driver, engineConfig());
    }

    private void runApplication(
            String id,
            ApplicationSpecification specification,
            LocalDriver driver,
            SeaTunnelConfig config)
            throws Exception {
        String clusterName = SeatunnelApplicationConfig.clusterName(id);
        assertEquals(clusterName, driver.clusterName);
        SeatunnelApplicationConfig.configure(
                config, clusterName, null, specification.getWorkerSpecification().getSlots());
        SeatunnelApplicationConfig.configureCheckpointRetention(config);
        config.getHazelcastConfig()
                .getNetworkConfig()
                .setPort(specification.getMasterPort())
                .setPortAutoIncrement(false);
        HazelcastInstanceImpl master =
                SeaTunnelServerStarter.createHazelcastInstance(
                        config,
                        null,
                        new ResourceManagerFactory(
                                DeployType.KUBERNETES, id, specification, driver));
        SeaTunnelServer server =
                master.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
        try {
            driver.server = server;
            new ApplicationJobManager(server, specification).run();
            assertTrue(
                    master.getLifecycleService().isRunning(),
                    "The manager must leave master shutdown to its caller");
        } finally {
            boolean interrupted = Thread.interrupted();
            try {
                if (server.getCoordinatorService().getInitializedResourceManager() == null) {
                    driver.close();
                }
            } finally {
                master.shutdown();
                if (interrupted) {
                    Thread.currentThread().interrupt();
                }
            }
        }
    }

    private ApplicationSpecification specification(String config, long timeout) throws Exception {
        return specification(config, timeout, Collections.emptyMap());
    }

    private ApplicationSpecification specification(
            String config, long timeout, Map<String, String> additionalOptions) throws Exception {
        Map<String, String> options = new HashMap<>();
        try (ServerSocket socket = new ServerSocket(0)) {
            options.put(
                    ApplicationOptions.MASTER_PORT.key(), Integer.toString(socket.getLocalPort()));
        }
        options.put(ApplicationOptions.STARTUP_TIMEOUT_MILLIS.key(), Long.toString(timeout));
        options.putAll(additionalOptions);
        options.put(ApplicationOptions.NAME.key(), "application-test");
        return SeatunnelApplicationConfig.parse(config, options);
    }

    private static SeaTunnelConfig engineConfig() {
        SeaTunnelConfig config = new SeaTunnelConfig();
        CheckpointStorageConfig storage = new CheckpointStorageConfig();
        storage.setStorage("localfile");
        Map<String, String> storageOptions = new HashMap<>();
        storageOptions.put("namespace", checkpoints.toString());
        storage.setStoragePluginConfig(storageOptions);
        CheckpointConfig checkpoint = new CheckpointConfig();
        checkpoint.setStorage(storage);
        config.getEngineConfig().setCheckpointConfig(checkpoint);
        config.getEngineConfig().setStateCleanupDelayMillis(0);
        config.getHazelcastConfig().getNetworkConfig().setPort(0);
        // Both members are in this JVM. Avoid advertising a host VPN interface to the worker.
        config.getHazelcastConfig()
                .getNetworkConfig()
                .getInterfaces()
                .setEnabled(true)
                .addInterface("127.0.0.1");
        config.getHazelcastConfig().setProperty("hazelcast.operation.thread.count", "2");
        config.getHazelcastConfig().setProperty("hazelcast.operation.generic.thread.count", "2");
        config.getHazelcastConfig().setProperty("hazelcast.io.input.thread.count", "1");
        config.getHazelcastConfig().setProperty("hazelcast.io.output.thread.count", "1");
        config.getHazelcastConfig().setProperty("hazelcast.event.thread.count", "2");
        config.getHazelcastConfig().setProperty("hazelcast.partition.count", "17");
        config.getHazelcastConfig().setProperty("hazelcast.logging.type", "slf4j");
        return config;
    }

    /** Reads a job configuration that the tests submit verbatim. */
    private static String readJobConfig(String confFile) {
        try {
            return Files.readString(Paths.get(testResource(confFile)));
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
    }

    /** @return absolute path of one job configuration in this module's test resources */
    private static String testResource(String name) {
        return System.getProperty("user.dir") + "/src/test/resources/" + name;
    }

    private static HazelcastInstanceImpl startWorker(
            String clusterName, String address, int slots, SeaTunnelConfig config) {
        SeatunnelApplicationConfig.configure(config, clusterName, address, slots);
        config.getHazelcastConfig().getNetworkConfig().setPortAutoIncrement(true);
        config.getHazelcastConfig().setProperty("hazelcast.shutdownhook.enabled", "true");
        config.getHazelcastConfig().setProperty("hazelcast.shutdownhook.policy", "GRACEFUL");
        return SeaTunnelServerStarter.createHazelcastInstance(
                config, null, new ResourceManagerFactory());
    }

    private static class LocalDriver implements ResourceManagerDriver<ResourceID> {
        private final String clusterName;
        private Supplier<String> masterAddress;
        private ResourceEventHandler<ResourceID> events;
        private HazelcastInstance worker;
        private volatile SeaTunnelServer server;
        private int requests;
        private int releases;
        private boolean closed;
        private ApplicationStatus finalStatus;

        private LocalDriver() {
            this("test-application");
        }

        private LocalDriver(String applicationId) {
            this.clusterName = SeatunnelApplicationConfig.clusterName(applicationId);
        }

        @Override
        public void initialize(
                ResourceEventHandler<ResourceID> events,
                ScheduledExecutorService mainThreadExecutor,
                Executor ioExecutor,
                Supplier<String> masterAddress) {
            this.masterAddress = masterAddress;
            this.events = events;
        }

        @Override
        public CompletableFuture<ResourceID> requestWorker(WorkerSpecification specification) {
            requests++;
            worker =
                    startWorker(
                            clusterName,
                            masterAddress.get(),
                            specification.getSlots(),
                            engineConfig());
            return CompletableFuture.completedFuture(new ResourceID("local-worker"));
        }

        @Override
        public CompletableFuture<Void> releaseWorker(ResourceID registration) {
            releases++;
            worker.shutdown();
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public void finish(ApplicationStatus status, String diagnostics) {
            finalStatus = status;
        }

        @Override
        public void close() {
            closed = true;
            if (worker != null) {
                worker.shutdown();
            }
        }
    }
}
