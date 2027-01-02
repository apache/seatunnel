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

import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.server.ThreadShareMode;
import org.apache.seatunnel.engine.core.classloader.DefaultClassLoaderService;
import org.apache.seatunnel.engine.server.CoordinatorService;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.TaskExecutionService;
import org.apache.seatunnel.engine.server.exception.TaskGroupContextNotFoundException;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.ProgressState;
import org.apache.seatunnel.engine.server.execution.Task;
import org.apache.seatunnel.engine.server.execution.TaskDeployState;
import org.apache.seatunnel.engine.server.execution.TaskExecutionContext;
import org.apache.seatunnel.engine.server.execution.TaskGroupContext;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskGroupType;
import org.apache.seatunnel.engine.server.execution.WorkerJobTable;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.service.slot.SlotService;
import org.apache.seatunnel.engine.server.service.slot.WrongTargetSlotException;
import org.apache.seatunnel.engine.server.task.TaskGroupImmutableInformation;
import org.apache.seatunnel.engine.server.task.operation.CancelTaskOperation;
import org.apache.seatunnel.engine.server.task.operation.CheckTaskGroupIsExecutingOperation;
import org.apache.seatunnel.engine.server.task.operation.CleanTaskGroupContextOperation;
import org.apache.seatunnel.engine.server.task.operation.DeployTaskOperation;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Configuration;
import org.apache.logging.log4j.core.config.LoggerConfig;
import org.apache.logging.log4j.core.config.Property;
import org.apache.logging.log4j.core.layout.PatternLayout;

import org.awaitility.Awaitility;
import org.jetbrains.annotations.NotNull;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import com.hazelcast.internal.serialization.Data;
import com.hazelcast.spi.impl.NodeEngine;
import com.hazelcast.spi.impl.operationservice.Operation;

import java.io.File;
import java.io.IOException;
import java.net.URL;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static java.util.Collections.emptySet;

/**
 * Verifies rollback before tracker publication on a real master and worker. The companion {@link
 * TaskDeploymentClassLoaderLeakIT} covers synchronous failures during deserialization. Here {@link
 * ContextInjectionFailureTask} fails in {@link Task#setTaskExecutionContext(TaskExecutionContext)}
 * after all classpaths have been resolved. {@link Task#init()} would be too late because it runs
 * after publication in every thread sharing mode.
 *
 * <p>The direct worker entry point acknowledges the request and reports the preparation failure
 * asynchronously through {@code NotifyTaskStatusOperation}. The master responds with {@code
 * JobNotFoundException} for the synthetic job, ending the worker's notification retries.
 *
 * <p>An asynchronous callback keeps the control job alive after the worker reports completion. A
 * second group of that job finishes and returns its slot to another job. A replay of the old
 * deployment must be rejected even though the callback still holds the original job's loader.
 */
public class TaskDeploymentPrePublicationClassLoaderLeakIT {

    /**
     * Number of repeated pre-publication deployment failures. Each attempt uses its own job id,
     * jars and {@link TaskGroupLocation}, so a pre-fix leak (one retained reference per task per
     * attempt) would show up as a reference count that never returns to zero and a live classloader
     * count that grows by two on every attempt.
     */
    private static final int FAILED_DEPLOYMENT_ATTEMPTS = 5;

    /**
     * Upper bound for the asynchronous part of a deployment: the completion callback on the
     * worker's executor, the {@code NotifyTaskStatusOperation} round trip to the master and, on a
     * freshly started master, the 1s retry the worker performs while the master is still finishing
     * its job restore. Generous on purpose so the test fails on a real defect, not on CI load.
     */
    private static final long ASYNC_REPORT_TIMEOUT_SECONDS = 60;

    // Allow for both terminal reports and deployment RPCs while the callback is held.
    private static final long CALLBACK_WATCHDOG_SECONDS = TimeUnit.MINUTES.toSeconds(4);

    /**
     * Source of distinct job ids for every deployed group, seeded from the wall clock so ids never
     * collide with a previous run of this test in the same JVM.
     */
    private static final AtomicLong JOB_ID_SEQUENCE =
            new AtomicLong(System.currentTimeMillis() * 1000L);

    /**
     * Deploys one valid control group and then {@value #FAILED_DEPLOYMENT_ATTEMPTS} groups that
     * fail before their {@link TaskGroupContext} is published, asserting for every failed attempt
     * that {@code deployTask} reported success synchronously, that no context was ever published,
     * that every classloader reference the attempt acquired was released before {@code deployTask}
     * returned, and that the failure was afterwards reported to the master as {@code FAILED}
     * through the real notification RPC.
     */
    @Test
    public void testFailureBeforeContextPublicationReleasesClassLoadersAndReportsFailure()
            throws Exception {
        String testClusterName =
                "TaskDeploymentPrePublicationClassLoaderLeakIT_"
                        + "testFailureBeforeContextPublicationReleasesClassLoadersAndReportsFailure";
        HazelcastInstanceImpl masterNode = null;
        HazelcastInstanceImpl workerNode = null;

        SeaTunnelConfig masterNodeConfig = getSeaTunnelConfig(testClusterName);
        SeaTunnelConfig workerNodeConfig = getSeaTunnelConfig(testClusterName);

        try (EngineLogCapture engineLog = EngineLogCapture.install()) {
            masterNode = SeaTunnelServerStarter.createMasterHazelcastInstance(masterNodeConfig);
            workerNode = SeaTunnelServerStarter.createWorkerHazelcastInstance(workerNodeConfig);

            HazelcastInstanceImpl finalWorkerNode = workerNode;
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            2, finalWorkerNode.getCluster().getMembers().size()));

            // deployTask runs on the worker in production (the master issues it as an RPC), so
            // both the control group and the failing groups are deployed against the worker's own
            // TaskExecutionService, and the classloader bookkeeping inspected is the worker's.
            NodeEngine workerNodeEngine = workerNode.node.getNodeEngine();
            SeaTunnelServer workerServer =
                    workerNodeEngine.getService(SeaTunnelServer.SERVICE_NAME);
            TaskExecutionService taskExecutionService = workerServer.getTaskExecutionService();
            DefaultClassLoaderService classLoaderService =
                    (DefaultClassLoaderService) workerServer.getClassLoaderService();

            int baselineClassLoaderCount = classLoaderService.queryClassLoaderCount();

            runControlDeployment(
                    workerServer,
                    classLoaderService,
                    masterNode.node.getNodeEngine(),
                    engineLog,
                    baselineClassLoaderCount);

            for (int attempt = 0; attempt < FAILED_DEPLOYMENT_ATTEMPTS; attempt++) {
                runOnePrePublicationFailureAttempt(
                        taskExecutionService,
                        classLoaderService,
                        workerNodeEngine,
                        engineLog,
                        attempt,
                        baselineClassLoaderCount);
            }
        } finally {
            if (workerNode != null) {
                workerNode.shutdown();
            }
            if (masterNode != null) {
                masterNode.shutdown();
            }
        }
    }

    /**
     * Holds a task and an asynchronous callback on separate gates. Finishing the task must report
     * {@code FINISHED} and close callback admission while the running callback still has access to
     * the classloader. Releasing the last callback must bring the reference count back to baseline.
     */
    private void runControlDeployment(
            SeaTunnelServer worker,
            DefaultClassLoaderService classLoaderService,
            NodeEngine master,
            EngineLogCapture engineLog,
            int baselineClassLoaderCount)
            throws Exception {
        TaskExecutionService taskExecutionService = worker.getTaskExecutionService();
        WorkerJobTable jobs = taskExecutionService.getJobTable();
        File controlTaskJar = File.createTempFile("pre-publication-control", ".jar");
        controlTaskJar.deleteOnExit();
        long controlJobId = JOB_ID_SEQUENCE.incrementAndGet();
        long controlTaskId = 1L;
        CountDownLatch completionGate = GatedTask.registerGate(controlJobId);
        CountDownLatch callbackStarted = new CountDownLatch(1);
        CompletableFuture<Void> releaseCallback = new CompletableFuture<>();
        try {
            Set<URL> controlTaskJars = Collections.singleton(controlTaskJar.toURI().toURL());
            TaskGroupLocation location = new TaskGroupLocation(controlJobId, 1, 1);
            TaskGroupImmutableInformation taskGroupImmutableInformation =
                    new TaskGroupImmutableInformation(
                            controlJobId,
                            1,
                            TaskGroupType.DEFAULT,
                            location,
                            "control-" + controlJobId,
                            Collections.singletonList(
                                    master.getSerializationService()
                                            .toData(new GatedTask(controlTaskId, controlJobId))),
                            Collections.singletonList(controlTaskJars),
                            Collections.singletonList(emptySet()));

            TaskDeployState taskDeployState =
                    taskExecutionService.deployTask(taskGroupImmutableInformation);

            Assertions.assertTrue(
                    taskDeployState.isSuccess(), "The control deployment must succeed");
            Assertions.assertTrue(jobs.containsJob(controlJobId));
            // Ownership was transferred: the published context holds exactly the classloader the
            // service cached for this job, and that classloader carries the one reference
            // deployTask acquired for the task.
            TaskGroupContext publishedContext =
                    taskExecutionService.getActiveExecutionContext(location);
            ClassLoader cachedClassLoader =
                    classLoaderService
                            .queryClassLoaderById(controlJobId, controlTaskJars)
                            .orElseThrow(
                                    () ->
                                            new AssertionError(
                                                    "The control group's classloader must be cached while the group runs"));
            Assertions.assertSame(
                    cachedClassLoader,
                    publishedContext.getClassLoader(controlTaskId),
                    "The published context must own the classloader acquired during deployment");
            Assertions.assertEquals(
                    1,
                    classLoaderService.queryClassLoaderReferenceCount(
                            controlJobId, controlTaskJars),
                    "A running group must hold exactly the one reference deployTask acquired");
            Assertions.assertEquals(
                    baselineClassLoaderCount + 1,
                    classLoaderService.queryClassLoaderCount(),
                    "A running group must add exactly one live classloader to the service");

            taskExecutionService.asyncExecuteFunction(
                    publishedContext,
                    () -> {
                        callbackStarted.countDown();
                        releaseCallback
                                .orTimeout(CALLBACK_WATCHDOG_SECONDS, TimeUnit.SECONDS)
                                .join();
                    });
            Assertions.assertTrue(
                    callbackStarted.await(ASYNC_REPORT_TIMEOUT_SECONDS, TimeUnit.SECONDS),
                    "The callback must start before the task finishes");
            completionGate.countDown();
            awaitReportedToMaster(engineLog, location, ExecutionState.FINISHED, controlJobId);

            Assertions.assertTrue(taskExecutionService.isTaskGroupEnded(location));
            Assertions.assertSame(
                    publishedContext, taskExecutionService.getExecutionContext(location));
            Assertions.assertThrows(
                    TaskGroupContextNotFoundException.class,
                    () -> taskExecutionService.getActiveExecutionContext(location),
                    "A finished group must leave the active contexts");
            Assertions.assertTrue(jobs.containsJob(controlJobId));
            replayAfterSlotHandoff(master, worker, controlJobId, controlTaskJars, engineLog);
            Assertions.assertTrue(jobs.containsJob(controlJobId));
            Assertions.assertSame(
                    cachedClassLoader, publishedContext.getClassLoader(controlTaskId));
            Assertions.assertEquals(
                    1,
                    classLoaderService.queryClassLoaderReferenceCount(
                            controlJobId, controlTaskJars),
                    "The running callback still needs the deployment's classloader");

            Assertions.assertTrue(releaseCallback.complete(null), "The held callback timed out");
            Awaitility.await()
                    .atMost(ASYNC_REPORT_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertFalse(jobs.containsJob(controlJobId));
                                Assertions.assertNull(
                                        publishedContext.getClassLoader(controlTaskId));
                                assertClassLoaderFullyReleased(
                                        classLoaderService,
                                        "control",
                                        controlJobId,
                                        "control",
                                        controlTaskJars);
                                Assertions.assertEquals(
                                        baselineClassLoaderCount,
                                        classLoaderService.queryClassLoaderCount(),
                                        "The last callback must release the control group classloader");
                            });
        } finally {
            releaseCallback.complete(null);
            completionGate.countDown();
            GatedTask.unregisterGate(controlJobId);
            controlTaskJar.delete();
        }
    }

    /**
     * Replays a serialized deployment after reassignment of the only fixed slot. When the original
     * job reacquires it, delayed commands must still address the first execution, even though the
     * replacement uses the same worker, slot number and task group location.
     */
    private static void replayAfterSlotHandoff(
            NodeEngine master,
            SeaTunnelServer worker,
            long jobId,
            Set<URL> jars,
            EngineLogCapture engineLog)
            throws Exception {
        TaskExecutionService tasks = worker.getTaskExecutionService();
        SlotService slots = worker.getSlotService();
        TaskGroupLocation location = new TaskGroupLocation(jobId, 1, 2);
        TaskGroupImmutableInformation sibling =
                new TaskGroupImmutableInformation(
                        jobId,
                        2L,
                        TaskGroupType.DEFAULT,
                        location,
                        "slot-handoff",
                        Collections.singletonList(
                                master.getSerializationService().toData(new PassiveTask(2L))),
                        Collections.singletonList(jars),
                        Collections.singletonList(emptySet()));
        SlotProfile slot = slots.requestSlot(jobId, new ResourceProfile()).getSlotProfile();
        Assertions.assertNotNull(slot);
        Callable<TaskDeployState> deploy;
        try {
            Data task = master.getSerializationService().toData(sibling);
            Data request =
                    master.getSerializationService().toData(new DeployTaskOperation(slot, task));
            deploy = () -> send(master, slot, master.getSerializationService().toObject(request));
            Assertions.assertTrue(deploy.call().isSuccess());
            awaitReportedToMaster(engineLog, location, ExecutionState.FINISHED, jobId);
        } finally {
            slots.releaseSlot(jobId, slot);
        }

        long nextJobId = JOB_ID_SEQUENCE.incrementAndGet();
        SlotProfile next = slots.requestSlot(nextJobId, new ResourceProfile()).getSlotProfile();
        Assertions.assertNotNull(next);
        try {
            Assertions.assertEquals(slot.getSlotID(), next.getSlotID());
            Assertions.assertNotEquals(slot.getSequence(), next.getSequence());
            TaskGroupContext finished = tasks.getExecutionContext(location);
            ExecutionException rejection =
                    Assertions.assertThrows(ExecutionException.class, deploy::call);
            Assertions.assertInstanceOf(WrongTargetSlotException.class, rejection.getCause());
            Assertions.assertSame(finished, tasks.getExecutionContext(location));
            Assertions.assertTrue(tasks.getJobTable().containsJob(nextJobId));
        } finally {
            slots.releaseSlot(nextJobId, next);
        }
        Assertions.assertFalse(tasks.getJobTable().containsJob(nextJobId));

        SlotProfile reused = slots.requestSlot(jobId, new ResourceProfile()).getSlotProfile();
        Assertions.assertNotNull(reused);
        long previousId = sibling.getExecutionId();
        long replacementId = JOB_ID_SEQUENCE.incrementAndGet();
        CountDownLatch gate = GatedTask.registerGate(replacementId);
        try {
            Assertions.assertEquals(slot.getSlotID(), reused.getSlotID());
            Assertions.assertNotEquals(slot.getSequence(), reused.getSequence());
            TaskGroupImmutableInformation replacement =
                    new TaskGroupImmutableInformation(
                            jobId,
                            replacementId,
                            TaskGroupType.DEFAULT,
                            location,
                            "slot-reused",
                            Collections.singletonList(
                                    master.getSerializationService()
                                            .toData(new GatedTask(2L, replacementId))),
                            Collections.singletonList(jars),
                            Collections.singletonList(emptySet()));
            TaskDeployState accepted =
                    send(
                            master,
                            reused,
                            new DeployTaskOperation(
                                    reused, master.getSerializationService().toData(replacement)));
            Assertions.assertTrue(accepted.isSuccess());
            TaskGroupContext current = tasks.getActiveExecutionContext(location);
            Assertions.assertEquals(replacementId, current.getExecutionId());
            boolean previousRunning =
                    send(
                            master,
                            slot,
                            new CheckTaskGroupIsExecutingOperation(location, previousId));
            Assertions.assertFalse(previousRunning);
            boolean cancelled = send(master, slot, new CancelTaskOperation(location, previousId));
            Assertions.assertFalse(cancelled);
            boolean replacementRunning =
                    send(
                            master,
                            reused,
                            new CheckTaskGroupIsExecutingOperation(location, replacementId));
            Assertions.assertTrue(replacementRunning);

            // The previous execution has already logged FINISHED at this location. Wait for the
            // replacement's exact context to move from the active map to the retained map.
            gate.countDown();
            Awaitility.await()
                    .atMost(ASYNC_REPORT_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .until(
                            () ->
                                    tasks.isTaskGroupEnded(location)
                                            && tasks.getExecutionContext(location) == current);
            send(master, slot, new CleanTaskGroupContextOperation(location, previousId));
            Assertions.assertSame(current, tasks.getExecutionContext(location));
            send(master, reused, new CleanTaskGroupContextOperation(location, replacementId));
            Assertions.assertThrows(
                    TaskGroupContextNotFoundException.class,
                    () -> tasks.getExecutionContext(location));
        } finally {
            gate.countDown();
            GatedTask.unregisterGate(replacementId);
            slots.releaseSlot(jobId, reused);
        }
    }

    /**
     * Sends the command over Hazelcast to the worker named by the captured assignment.
     *
     * @param master node issuing the command
     * @param slot original allocation used to address the worker
     * @param operation deployment or execution command
     * @param <T> expected response type
     * @return the worker's response
     * @throws Exception if the command fails or times out
     */
    private static <T> T send(NodeEngine master, SlotProfile slot, Operation operation)
            throws Exception {
        return NodeEngineUtil.<T>sendOperationToMemberNode(master, operation, slot.getWorker())
                .get(30, TimeUnit.SECONDS);
    }

    /**
     * Deploys one two-task group in which both tasks deserialize normally, each acquiring its own
     * classloader reference, and the second task then throws from {@link
     * Task#setTaskExecutionContext(TaskExecutionContext)} while {@code deployLocalTask} wires the
     * tasks up, before the {@link TaskGroupContext} is published. Verifies synchronous success from
     * {@code deployTask}, no published or finished context, both references released before {@code
     * deployTask} returned, no residue in the service's live classloader count, and an asynchronous
     * {@code FAILED} report that reaches the master and terminates on the master's {@code
     * JobNotFoundException}.
     *
     * <p>The classloader assertions need no polling: the release runs inside {@code
     * deployLocalTask}'s catch block, on the deploying thread, before {@code deployTask} returns.
     * Only the report is asynchronous.
     */
    private void runOnePrePublicationFailureAttempt(
            TaskExecutionService taskExecutionService,
            DefaultClassLoaderService classLoaderService,
            NodeEngine nodeEngine,
            EngineLogCapture engineLog,
            int attempt,
            int baselineClassLoaderCount)
            throws IOException {
        File validTaskJar = File.createTempFile("pre-publication-" + attempt + "-valid", ".jar");
        File failingTaskJar =
                File.createTempFile("pre-publication-" + attempt + "-failing", ".jar");
        validTaskJar.deleteOnExit();
        failingTaskJar.deleteOnExit();
        try {
            Set<URL> validTaskJars = Collections.singleton(validTaskJar.toURI().toURL());
            Set<URL> failingTaskJars = Collections.singleton(failingTaskJar.toURI().toURL());
            long attemptJobId = JOB_ID_SEQUENCE.incrementAndGet();
            TaskGroupLocation location = new TaskGroupLocation(attemptJobId, 1, 1);
            String failureMessage =
                    "simulated failure before TaskGroupContext publication, attempt " + attempt;

            TaskGroupImmutableInformation taskGroupImmutableInformation =
                    new TaskGroupImmutableInformation(
                            attemptJobId,
                            1,
                            TaskGroupType.DEFAULT,
                            location,
                            "pre-publication-failure-" + attempt,
                            Arrays.asList(
                                    nodeEngine
                                            .getSerializationService()
                                            .toData(new PassiveTask(1L)),
                                    // Deserializes fine, then throws from setTaskExecutionContext
                                    // inside deployLocalTask, after both classloaders were acquired
                                    // and the TaskGroup was constructed.
                                    nodeEngine
                                            .getSerializationService()
                                            .toData(
                                                    new ContextInjectionFailureTask(
                                                            2L, failureMessage))),
                            Arrays.asList(validTaskJars, failingTaskJars),
                            Arrays.asList(emptySet(), emptySet()));

            TaskDeployState taskDeployState =
                    taskExecutionService.deployTask(taskGroupImmutableInformation);

            // The worker acknowledges the request and reports the failure asynchronously.
            Assertions.assertTrue(
                    taskDeployState.isSuccess(),
                    "Attempt "
                            + attempt
                            + " must be reported as a successful deployment: a failure before "
                            + "context publication only surfaces asynchronously");
            Assertions.assertThrows(
                    TaskGroupContextNotFoundException.class,
                    () -> taskExecutionService.getActiveExecutionContext(location),
                    "A group that failed before publication must never appear as active");
            Assertions.assertThrows(
                    TaskGroupContextNotFoundException.class,
                    () -> taskExecutionService.getExecutionContext(location),
                    "A group that failed before publication must not appear as finished either");
            Assertions.assertFalse(taskExecutionService.getJobTable().containsJob(attemptJobId));
            assertClassLoaderFullyReleased(
                    classLoaderService, "attempt " + attempt, attemptJobId, "valid", validTaskJars);
            assertClassLoaderFullyReleased(
                    classLoaderService,
                    "attempt " + attempt,
                    attemptJobId,
                    "failing",
                    failingTaskJars);
            Assertions.assertEquals(
                    baselineClassLoaderCount,
                    classLoaderService.queryClassLoaderCount(),
                    "Total live classloader count must return to baseline after attempt "
                            + attempt
                            + "; growth here means a previous attempt's classloaders leaked");

            awaitReportedToMaster(engineLog, location, ExecutionState.FAILED, attemptJobId);
            Assertions.assertTrue(
                    engineLog.contains(
                            TaskExecutionService.class.getName(),
                            "Task " + location + " complete with error",
                            failureMessage),
                    "The error reported for attempt "
                            + attempt
                            + " must be the injected pre-publication failure");
        } finally {
            validTaskJar.delete();
            failingTaskJar.delete();
        }
    }

    /**
     * Waits until the asynchronous completion of the group with the given location has been
     * observed at both ends of the real notification path: the worker completed the group with the
     * expected state and handed it to {@code notifyTaskStatusToMaster}, the master's {@code
     * CoordinatorService} received that state for that location, and the worker stopped retrying
     * once the master answered that the synthetic job is not running.
     */
    private static void awaitReportedToMaster(
            EngineLogCapture engineLog,
            TaskGroupLocation location,
            ExecutionState expectedState,
            long jobId) {
        Awaitility.await()
                .atMost(ASYNC_REPORT_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertTrue(
                                    engineLog.contains(
                                            TaskExecutionService.class.getName(),
                                            "Task "
                                                    + location
                                                    + " complete with state "
                                                    + expectedState),
                                    "The worker must complete "
                                            + location
                                            + " with "
                                            + expectedState);
                            Assertions.assertTrue(
                                    engineLog.contains(
                                            CoordinatorService.class.getName(),
                                            "Received task end from execution "
                                                    + location
                                                    + ", state "
                                                    + expectedState),
                                    "The master must receive "
                                            + expectedState
                                            + " for "
                                            + location
                                            + " through NotifyTaskStatusOperation");
                            Assertions.assertTrue(
                                    engineLog.contains(
                                            TaskExecutionService.class.getName(),
                                            "can't find job",
                                            "Job " + jobId + " not running"),
                                    "The worker must stop retrying the report for job "
                                            + jobId
                                            + " once the master answers JobNotFoundException");
                        });
    }

    /**
     * Asserts that the reference acquired for one task's jars was released back to zero and that,
     * with classloader cache mode disabled, the classloader instance itself was evicted from {@link
     * DefaultClassLoaderService}'s cache rather than merely decremented and kept.
     */
    private static void assertClassLoaderFullyReleased(
            DefaultClassLoaderService classLoaderService,
            String attemptLabel,
            long jobId,
            String taskLabel,
            Set<URL> taskJars) {
        Assertions.assertEquals(
                0,
                classLoaderService.queryClassLoaderReferenceCount(jobId, taskJars),
                "Classloader reference acquired for the "
                        + taskLabel
                        + " task in "
                        + attemptLabel
                        + " must be released");
        Assertions.assertFalse(
                classLoaderService.queryClassLoaderById(jobId, taskJars).isPresent(),
                "Classloader created for the "
                        + taskLabel
                        + " task in "
                        + attemptLabel
                        + " must be evicted once its last reference is released");
    }

    /**
     * Builds the per-node engine config for this test: a unique cluster name so parallel test runs
     * do not collide, classloader cache mode disabled so a fully released classloader is actually
     * evicted, a single fixed slot for deterministic reassignment, blocking thread share mode so
     * {@link GatedTask} may block inside {@code call()} without stalling a shared cooperative
     * worker thread, and the embedded HTTP server disabled since this test never calls the REST
     * API.
     */
    @NotNull private static SeaTunnelConfig getSeaTunnelConfig(String testClusterName) {
        SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        seaTunnelConfig
                .getHazelcastConfig()
                .setClusterName(TestUtils.getClusterName(testClusterName));
        seaTunnelConfig.getEngineConfig().setClassloaderCacheMode(false);
        seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setDynamicSlot(false);
        seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setSlotNum(1);
        seaTunnelConfig.getEngineConfig().setTaskExecutionThreadShareMode(ThreadShareMode.OFF);
        seaTunnelConfig.getEngineConfig().getHttpConfig().setEnabled(false);
        return seaTunnelConfig;
    }

    /** Completes immediately when deployed alone. Also used before a failing sibling task. */
    private static class PassiveTask implements Task {

        private final Long taskId;

        PassiveTask(Long taskId) {
            this.taskId = taskId;
        }

        @Override
        public ProgressState call() {
            return ProgressState.DONE;
        }

        @Override
        public Long getTaskID() {
            return taskId;
        }
    }

    /**
     * {@link Task} that deserializes normally but throws from {@link
     * #setTaskExecutionContext(TaskExecutionContext)}, the hook {@code deployLocalTask} invokes for
     * every task after the {@code TaskGroup} exists and before the {@link TaskGroupContext} is
     * published. This makes rollback independent of the configured thread sharing mode.
     */
    private static class ContextInjectionFailureTask implements Task {

        private final Long taskId;

        /** Distinct per attempt so the report observed at the master can be tied to the attempt. */
        private final String failureMessage;

        ContextInjectionFailureTask(Long taskId, String failureMessage) {
            this.taskId = taskId;
            this.failureMessage = failureMessage;
        }

        @Override
        public void setTaskExecutionContext(TaskExecutionContext taskExecutionContext) {
            throw new IllegalStateException(failureMessage);
        }

        /** Never invoked in this test; the group fails before any task starts executing. */
        @Override
        public ProgressState call() {
            return ProgressState.DONE;
        }

        @Override
        public Long getTaskID() {
            return taskId;
        }
    }

    /**
     * Valid {@link Task} for the control deployment. Its {@code call()} blocks on a gate the test
     * owns, so the test can inspect the worker's bookkeeping while the group is provably still
     * running, then open the gate to let the group finish through the ordinary completion path.
     *
     * <p>The gate registry is static because the task instance the worker executes is a
     * deserialized copy of the one the test built; the connector classloader delegates {@code
     * org.apache.seatunnel.} classes to its parent, so both copies share this class and its
     * statics.
     */
    private static class GatedTask implements Task {

        /** A distinct gate for each control or replacement deployment. */
        private static final ConcurrentMap<Long, CountDownLatch> GATES = new ConcurrentHashMap<>();

        private final Long taskId;

        /** Selects the gate this task blocks on after worker-side deserialization. */
        private final long gateKey;

        GatedTask(Long taskId, long gateKey) {
            this.taskId = taskId;
            this.gateKey = gateKey;
        }

        static CountDownLatch registerGate(long gateKey) {
            CountDownLatch gate = new CountDownLatch(1);
            GATES.put(gateKey, gate);
            return gate;
        }

        static void unregisterGate(long gateKey) {
            GATES.remove(gateKey);
        }

        /**
         * Blocks until the test opens the gate, then finishes. Runs on a dedicated blocking worker
         * thread because the test forces {@link ThreadShareMode#OFF}; an interrupt from worker
         * shutdown ends the task the same way it ends any blocking connector task.
         */
        @Override
        public ProgressState call() throws Exception {
            CountDownLatch gate = GATES.get(gateKey);
            if (gate != null) {
                gate.await();
            }
            return ProgressState.DONE;
        }

        @Override
        public Long getTaskID() {
            return taskId;
        }
    }

    /**
     * Captures what the worker's {@link TaskExecutionService} and the master's {@link
     * CoordinatorService} log, so the asynchronous report can be observed at both ends of the real
     * RPC without stubbing anything. The engine routes Hazelcast's {@code ILogger} to Log4j2, and
     * master and worker share this JVM's Log4j2 context, so a single appender sees both nodes.
     * Dedicated {@code INFO}-level logger configurations are registered for the two loggers so the
     * assertions do not depend on the level the surrounding Log4j2 configuration happens to give
     * them; they stay additive, so the regular console output is unchanged, and they are removed
     * again by {@link #close()}.
     */
    private static final class EngineLogCapture extends AbstractAppender implements AutoCloseable {

        private static final String[] CAPTURED_LOGGERS = {
            TaskExecutionService.class.getName(), CoordinatorService.class.getName()
        };

        private final LoggerContext loggerContext;

        /** One entry per captured event: logger name, message and the cause chain, if any. */
        private final List<String> lines = new CopyOnWriteArrayList<>();

        private EngineLogCapture(LoggerContext loggerContext) {
            super(
                    "TaskDeploymentPrePublicationClassLoaderLeakIT-capture",
                    null,
                    PatternLayout.createDefaultLayout(),
                    false,
                    Property.EMPTY_ARRAY);
            this.loggerContext = loggerContext;
        }

        static EngineLogCapture install() {
            LoggerContext loggerContext = (LoggerContext) LogManager.getContext(false);
            EngineLogCapture capture = new EngineLogCapture(loggerContext);
            capture.start();
            Configuration configuration = loggerContext.getConfiguration();
            for (String loggerName : CAPTURED_LOGGERS) {
                LoggerConfig loggerConfig = new LoggerConfig(loggerName, Level.INFO, true);
                loggerConfig.addAppender(capture, Level.INFO, null);
                configuration.addLogger(loggerName, loggerConfig);
            }
            loggerContext.updateLoggers();
            return capture;
        }

        @Override
        public void append(LogEvent event) {
            StringBuilder line =
                    new StringBuilder(event.getLoggerName())
                            .append(' ')
                            .append(event.getMessage().getFormattedMessage());
            for (Throwable thrown = event.getThrown(); thrown != null; thrown = thrown.getCause()) {
                line.append(" | ").append(thrown);
            }
            lines.add(line.toString());
        }

        /**
         * Whether the given logger has emitted an event whose message or cause chain contains all
         * of the given fragments.
         */
        boolean contains(String loggerName, String... fragments) {
            String loggerPrefix = loggerName + " ";
            return lines.stream()
                    .anyMatch(
                            line ->
                                    line.startsWith(loggerPrefix)
                                            && Arrays.stream(fragments).allMatch(line::contains));
        }

        @Override
        public void close() {
            Configuration configuration = loggerContext.getConfiguration();
            for (String loggerName : CAPTURED_LOGGERS) {
                configuration.removeLogger(loggerName);
            }
            loggerContext.updateLoggers();
            stop();
        }
    }
}
