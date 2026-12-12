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
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.TaskExecutionService;
import org.apache.seatunnel.engine.server.exception.TaskGroupContextNotFoundException;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.ProgressState;
import org.apache.seatunnel.engine.server.execution.Task;
import org.apache.seatunnel.engine.server.execution.TaskDeployState;
import org.apache.seatunnel.engine.server.execution.TaskGroupContext;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskGroupType;
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.ReleaseSlotOperation;
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.RequestSlotOperation;
import org.apache.seatunnel.engine.server.resourcemanager.resource.CPU;
import org.apache.seatunnel.engine.server.resourcemanager.resource.Memory;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.service.slot.SlotAndWorkerProfile;
import org.apache.seatunnel.engine.server.task.TaskGroupImmutableInformation;
import org.apache.seatunnel.engine.server.task.operation.DeployTaskOperation;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import org.awaitility.Awaitility;
import org.jetbrains.annotations.NotNull;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.cluster.Address;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import com.hazelcast.internal.serialization.Data;
import com.hazelcast.spi.impl.NodeEngine;

import java.io.File;
import java.io.IOException;
import java.lang.reflect.Field;
import java.net.URL;
import java.util.Arrays;
import java.util.Collections;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static java.util.Collections.emptySet;

/**
 * Regression test for the classloader leak on failed task deployment fixed by <a
 * href="https://github.com/apache/seatunnel/pull/11812">#11812</a> ("[Fix][Zeta] Release
 * classloaders after failed task deployment"). Before that fix, {@code
 * TaskExecutionService#deployTask} acquired one classloader reference per task in a {@code
 * TaskGroup} before deserializing that task; if a later task in the same group failed to
 * deserialize, the references already acquired for the earlier tasks in that same attempt were
 * silently dropped instead of released, so the reference count leaked further on every failed
 * deployment attempt without ever being reclaimed.
 *
 * <p>This is complementary to {@link org.apache.seatunnel.engine.e2e.classloader.ClassLoaderITBase}
 * and its subclasses, which already prove that classloader/thread counts stay bounded across
 * repeated SUCCESSFUL job restarts (submit, run to completion, resubmit). Those tests never
 * exercise a failed deployment, so they cannot see this bug. This test targets the complementary
 * gap: repeated FAILED deployment attempts within a single multi-task {@code TaskGroup}, which is
 * exactly the circumstance #11812 fixed. Constructing that failure on demand needs a
 * deliberately-broken task definition, which is easiest with white-box control, so this test - like
 * {@code TaskExecutionServiceTest} in seatunnel-engine-server - calls {@link
 * TaskExecutionService#deployTask} directly instead of going through a client job submission. It
 * differs from that unit test by running on a real clustered worker node (matching the {@code
 * SeaTunnelServerStarter}-based house style of {@link SplitClusterPendingJobLifecycleFailoverIT})
 * and by repeating the failure {@value #FAILED_DEPLOYMENT_ATTEMPTS} times to prove the leak does
 * not reappear or accumulate across attempts, which the single-shot unit test does not cover.
 *
 * <p>{@link #testPostPublicationDeployFailureAllowsRealSameLocationRedeploy} extends this worker
 * deployment leak suite to the complementary post-publication failure site of <a
 * href="https://github.com/apache/seatunnel/issues/12164">#12164</a>. The cases above fail while
 * {@code deployTask} is still deserializing or wiring the group, before a {@link TaskGroupContext}
 * is visible; that case fails after the context is published and its first blocking task is already
 * running, and proves that the failed generation can be rolled back, that only its own classloader
 * references are released, that a running task is closed once, and that a later deploy of the same
 * {@link TaskGroupLocation} really executes.
 */
public class TaskDeploymentClassLoaderLeakIT {

    /**
     * Number of repeated failed deployment attempts. Matches the iteration count {@code
     * ClassLoaderITBase} uses for its repeated-restart assertions, so a pre-fix linear leak (one
     * extra retained classloader per attempt) would be unambiguous well before the loop ends.
     */
    private static final int FAILED_DEPLOYMENT_ATTEMPTS = 10;

    /**
     * Reproduces #11812 by repeatedly deploying a 3-task {@code TaskGroup} in which the first two
     * tasks deserialize normally - each acquiring its own classloader reference, standing in for
     * the "earlier tasks" in the bug report - while the third task's serialized payload is not a
     * {@code Task} at all, so converting it throws a {@code ClassCastException} inside {@code
     * deployTask}'s deserialization loop, standing in for the "later task" whose deserialization
     * fails. This is the same mechanism #11812's own accompanying unit test uses ({@code
     * TaskExecutionServiceTest#testDeployTaskReleasesClassLoadersWhenDeserializationFails}); it is
     * reused here because it is a genuine deserialization failure - not a synthetically thrown
     * exception - and is the only production-realistic way to force a specific task in a group to
     * fail deserialization on demand.
     *
     * <p>Each attempt uses its own fresh jobId, per-task jars and {@link TaskGroupLocation}, so a
     * live classloader still present after an attempt can only be explained by that attempt's own
     * references leaking, not by state shared with a previous or concurrent attempt. Classloader
     * cache mode is disabled (unlike the engine's default) so a fully released classloader is
     * actually evicted from {@link DefaultClassLoaderService}'s cache instead of merely having its
     * reference count decremented while remaining cached forever; this makes the service's total
     * live classloader count ({@link DefaultClassLoaderService#queryClassLoaderCount()}) a second,
     * coarser leak signal on top of the exact per-attempt reference count, mirroring the
     * bounded-growth style of assertion {@code ClassLoaderITBase} uses for the repeated-restart
     * scenario. No daemon-thread assertion is made here: unlike a job that actually runs, a {@code
     * TaskGroup} that fails during deserialization never reaches {@code taskGroup.init()}, so no
     * sink/source thread is ever spawned on this failure path.
     */
    @Test
    public void testFailedMultiTaskDeploymentDoesNotLeakClassLoaders() throws IOException {
        String testClusterName =
                "TaskDeploymentClassLoaderLeakIT_"
                        + "testFailedMultiTaskDeploymentDoesNotLeakClassLoaders";
        HazelcastInstanceImpl masterNode = null;
        HazelcastInstanceImpl workerNode = null;

        SeaTunnelConfig masterNodeConfig = getSeaTunnelConfig(testClusterName);
        SeaTunnelConfig workerNodeConfig = getSeaTunnelConfig(testClusterName);

        try {
            masterNode = SeaTunnelServerStarter.createMasterHazelcastInstance(masterNodeConfig);
            workerNode = SeaTunnelServerStarter.createWorkerHazelcastInstance(workerNodeConfig);

            HazelcastInstanceImpl finalWorkerNode = workerNode;
            Awaitility.await()
                    .atMost(10, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            2, finalWorkerNode.getCluster().getMembers().size()));

            // deployTask runs on the worker in production (the master issues it as an RPC), so
            // the failure must be reproduced against the worker's own TaskExecutionService.
            NodeEngine workerNodeEngine = workerNode.node.getNodeEngine();
            SeaTunnelServer workerServer =
                    workerNodeEngine.getService(SeaTunnelServer.SERVICE_NAME);
            TaskExecutionService taskExecutionService = workerServer.getTaskExecutionService();
            DefaultClassLoaderService classLoaderService =
                    (DefaultClassLoaderService) workerServer.getClassLoaderService();

            int baselineClassLoaderCount = classLoaderService.queryClassLoaderCount();

            for (int attempt = 0; attempt < FAILED_DEPLOYMENT_ATTEMPTS; attempt++) {
                runOneFailedDeploymentAttempt(
                        taskExecutionService,
                        classLoaderService,
                        workerNodeEngine,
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
     * Regression for the post-publication deploy-failure rollback added for <a
     * href="https://github.com/apache/seatunnel/issues/12164">#12164</a>, on a real worker.
     *
     * <p>{@link #testFailedMultiTaskDeploymentDoesNotLeakClassLoaders} and {@link
     * TaskDeploymentPrePublicationClassLoaderLeakIT} fail before a {@link TaskGroupContext} is
     * published (during deserialization or task wiring). This case fails after publication: the
     * group's context is active and its first blocking task is running inside {@code call()} when
     * the next blocking submit is rejected. Before the rollback fix that rejected attempt left its
     * {@code executionContexts} entry behind, so a later deploy of the same {@link
     * TaskGroupLocation} took the master-failover skip branch, returned success and executed
     * nothing.
     *
     * <p>Both deploys go through the master's real dispatch: {@link RequestSlotOperation} allocates
     * a slot on the worker, then {@link DeployTaskOperation} is invoked on that worker and runs
     * {@link TaskExecutionService#deployTask(Data)}. The rejection itself is still injected through
     * the package-visible executor override the component test uses; this suite lives in another
     * package, so it reaches that documented hook by reflection. The gate the override waits on
     * keeps the failure deterministic: the first blocking task has already entered {@code call()}
     * when the second submit is rejected, so the rollback is observed with a running task of the
     * failed generation. The slot is released before the same location is redeployed, matching the
     * master's retry boundary.
     *
     * <p>Asserts the integration contract at the worker boundary:
     *
     * <ul>
     *   <li>the stale active context is gone, so a later {@link DeployTaskOperation} for the same
     *       location really redeploys and runs - asserted by execution, not by the returned {@link
     *       TaskDeployState#isSuccess()};
     *   <li>only the failed generation's classloader references are released. The redeploy uses a
     *       different jar set, so a leaked failed-generation reference stays at one while the
     *       redeploy holds its own one; releasing the wrong generation would zero the redeploy's
     *       count or leave the failed generation's count behind after the redeploy finishes;
     *   <li>the task that was running when publication failed is closed exactly once by its worker,
     *       and the blocking task that was never submitted is closed exactly once by the rollback;
     *   <li>the failure reaches the real master through {@code NotifyTaskStatusOperation}, and the
     *       worker stops retrying after the master's {@code JobNotFoundException}.
     * </ul>
     */
    @Test
    public void testPostPublicationDeployFailureAllowsRealSameLocationRedeploy() throws Exception {
        String testClusterName =
                "TaskDeploymentClassLoaderLeakIT_"
                        + "testPostPublicationDeployFailureAllowsRealSameLocationRedeploy";
        HazelcastInstanceImpl masterNode = null;
        HazelcastInstanceImpl workerNode = null;
        ExecutorService rejectingExecutor = null;
        File failedFirstTaskJar = null;
        File failedSecondTaskJar = null;
        File redeployFirstTaskJar = null;
        File redeploySecondTaskJar = null;
        TaskExecutionService taskExecutionService = null;
        TaskGroupLocation location = null;

        SeaTunnelConfig masterNodeConfig = getSeaTunnelConfig(testClusterName);
        SeaTunnelConfig workerNodeConfig = getSeaTunnelConfig(testClusterName);
        // Blocking mode keeps the probe on its own worker thread, so it can be observed running
        // inside call() while the deploying thread rejects the next submission.
        masterNodeConfig.getEngineConfig().setTaskExecutionThreadShareMode(ThreadShareMode.OFF);
        workerNodeConfig.getEngineConfig().setTaskExecutionThreadShareMode(ThreadShareMode.OFF);

        try (EngineLogCapture engineLog = EngineLogCapture.install()) {
            masterNode = SeaTunnelServerStarter.createMasterHazelcastInstance(masterNodeConfig);
            workerNode = SeaTunnelServerStarter.createWorkerHazelcastInstance(workerNodeConfig);

            HazelcastInstanceImpl finalWorkerNode = workerNode;
            Awaitility.await()
                    .atMost(10, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            2, finalWorkerNode.getCluster().getMembers().size()));

            // deployTask runs on the worker in production (the master issues it as an RPC), so the
            // failure is reproduced against the worker's own TaskExecutionService and the
            // classloader bookkeeping inspected is the worker's.
            NodeEngine workerNodeEngine = workerNode.node.getNodeEngine();
            SeaTunnelServer workerServer =
                    workerNodeEngine.getService(SeaTunnelServer.SERVICE_NAME);
            taskExecutionService = workerServer.getTaskExecutionService();
            final TaskExecutionService deploymentService = taskExecutionService;
            DefaultClassLoaderService classLoaderService =
                    (DefaultClassLoaderService) workerServer.getClassLoaderService();
            int baselineClassLoaderCount = classLoaderService.queryClassLoaderCount();

            long jobId = System.currentTimeMillis() * 1000L + 12218L;
            location = new TaskGroupLocation(jobId, 1, 1);
            final TaskGroupLocation deploymentLocation = location;

            failedFirstTaskJar = File.createTempFile("post-publication-failed-first", ".jar");
            failedSecondTaskJar = File.createTempFile("post-publication-failed-second", ".jar");
            redeployFirstTaskJar = File.createTempFile("post-publication-redeploy-first", ".jar");
            redeploySecondTaskJar = File.createTempFile("post-publication-redeploy-second", ".jar");
            failedFirstTaskJar.deleteOnExit();
            failedSecondTaskJar.deleteOnExit();
            redeployFirstTaskJar.deleteOnExit();
            redeploySecondTaskJar.deleteOnExit();
            Set<URL> failedFirstTaskJars =
                    Collections.singleton(failedFirstTaskJar.toURI().toURL());
            Set<URL> failedSecondTaskJars =
                    Collections.singleton(failedSecondTaskJar.toURI().toURL());
            Set<URL> redeployFirstTaskJars =
                    Collections.singleton(redeployFirstTaskJar.toURI().toURL());
            Set<URL> redeploySecondTaskJars =
                    Collections.singleton(redeploySecondTaskJar.toURI().toURL());

            PostPublicationProbeRegistry.reset();
            CountDownLatch firstTaskEnteredCall = new CountDownLatch(1);
            CountDownLatch firstTaskInterruptedCall = new CountDownLatch(1);
            CountDownLatch firstTaskGate = new CountDownLatch(1);
            CountDownLatch rejectedTaskEnteredCall = new CountDownLatch(1);
            PostPublicationProbeRegistry.registerTask(1L, firstTaskEnteredCall, firstTaskGate);
            PostPublicationProbeRegistry.registerInterruptSignal(1L, firstTaskInterruptedCall);
            PostPublicationProbeRegistry.registerTask(2L, rejectedTaskEnteredCall, null);

            AtomicInteger acceptedBlockingSubmits = new AtomicInteger();
            rejectingExecutor =
                    new ThreadPoolExecutor(
                            2, 2, 0L, TimeUnit.MILLISECONDS, new LinkedBlockingQueue<>()) {
                        @Override
                        public Future<?> submit(Runnable task) {
                            if (acceptedBlockingSubmits.getAndIncrement() < 1) {
                                return super.submit(task);
                            }
                            // Wait until the accepted probe is provably inside call(), then reject
                            // the next submission exactly as engine shutdown/restore would.
                            try {
                                if (!firstTaskEnteredCall.await(30, TimeUnit.SECONDS)) {
                                    throw new RejectedExecutionException(
                                            "the first blocking probe never entered call()");
                                }
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                                throw new RejectedExecutionException(e);
                            }
                            throw new RejectedExecutionException(
                                    "simulated executor rejection after the first blocking submit");
                        }
                    };
            setBlockingTaskExecutorOverride(taskExecutionService, rejectingExecutor);

            TaskGroupImmutableInformation failedDeployment =
                    new TaskGroupImmutableInformation(
                            jobId,
                            1,
                            TaskGroupType.DEFAULT,
                            location,
                            "post-publication-failure",
                            Arrays.asList(
                                    workerNodeEngine
                                            .getSerializationService()
                                            .toData(new RunningProbeTask(1L)),
                                    workerNodeEngine
                                            .getSerializationService()
                                            .toData(new NeverSubmittedProbeTask(2L))),
                            Arrays.asList(failedFirstTaskJars, failedSecondTaskJars),
                            Arrays.asList(emptySet(), emptySet()));

            TaskDeployState failedDeployState =
                    dispatchDeployTask(masterNode, workerNode, failedDeployment);
            Assertions.assertTrue(
                    failedDeployState.isSuccess(),
                    "A failure after context publication is reported asynchronously, so the real "
                            + "DeployTaskOperation still returns success");
            Assertions.assertTrue(
                    firstTaskEnteredCall.await(30, TimeUnit.SECONDS),
                    "The published context must really start the first blocking worker");
            Assertions.assertThrows(
                    TaskGroupContextNotFoundException.class,
                    () -> deploymentService.getActiveExecutionContext(deploymentLocation),
                    "Post-publication rollback must remove the failed generation's active context");

            // Redeploy the same location through the real entry point. The failed attempt must not
            // leave an executionContexts entry that sends this into the master-failover skip
            // branch. Release the failed generation's slot first, as the master does before retry.
            setBlockingTaskExecutorOverride(taskExecutionService, null);

            CountDownLatch firstRedeployGate = new CountDownLatch(1);
            CountDownLatch secondRedeployGate = new CountDownLatch(1);
            CountDownLatch redeployEnteredCall = new CountDownLatch(2);
            PostPublicationProbeRegistry.registerTask(3L, redeployEnteredCall, firstRedeployGate);
            PostPublicationProbeRegistry.registerTask(4L, redeployEnteredCall, secondRedeployGate);

            TaskGroupImmutableInformation redeployment =
                    new TaskGroupImmutableInformation(
                            jobId,
                            2,
                            TaskGroupType.DEFAULT,
                            location,
                            "post-publication-redeploy",
                            Arrays.asList(
                                    workerNodeEngine
                                            .getSerializationService()
                                            .toData(new SelfClosingGatedTask(3L)),
                                    workerNodeEngine
                                            .getSerializationService()
                                            .toData(new SelfClosingGatedTask(4L))),
                            Arrays.asList(redeployFirstTaskJars, redeploySecondTaskJars),
                            Arrays.asList(emptySet(), emptySet()));

            TaskDeployState redeployState =
                    dispatchDeployTask(masterNode, workerNode, redeployment);
            Assertions.assertTrue(
                    redeployState.isSuccess(),
                    "The redeploy must be accepted by the real DeployTaskOperation");
            Assertions.assertTrue(
                    redeployEnteredCall.await(30, TimeUnit.SECONDS),
                    "The redeploy for the same location must actually execute; the pre-fix "
                            + "master-failover skip branch returned success without running anything");

            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            1,
                                            PostPublicationProbeRegistry.closeCount(1L),
                                            "The task that was running when publication failed must "
                                                    + "be closed exactly once by its worker"));
            Assertions.assertTrue(
                    firstTaskInterruptedCall.await(30, TimeUnit.SECONDS),
                    "Post-publication rollback must interrupt the task it leaves running");
            Assertions.assertEquals(
                    0,
                    PostPublicationProbeRegistry.enteredCallCount(2L),
                    "The blocking task rejected before submission must never enter call()");
            Assertions.assertEquals(
                    1,
                    PostPublicationProbeRegistry.closeCount(2L),
                    "The blocking task rejected before submission must be closed exactly once by "
                            + "the rollback");

            // The two generations use different jars, so each count belongs to one generation.
            // The failed generation must already be at zero while the redeploy still holds one.
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(
                                        0,
                                        classLoaderService.queryClassLoaderReferenceCount(
                                                jobId, failedFirstTaskJars),
                                        "Only the failed generation's first-task classloader "
                                                + "reference must be released");
                                Assertions.assertEquals(
                                        0,
                                        classLoaderService.queryClassLoaderReferenceCount(
                                                jobId, failedSecondTaskJars),
                                        "Only the failed generation's second-task classloader "
                                                + "reference must be released");
                                Assertions.assertEquals(
                                        1,
                                        classLoaderService.queryClassLoaderReferenceCount(
                                                jobId, redeployFirstTaskJars),
                                        "The redeployed generation's first-task reference must "
                                                + "still be held");
                                Assertions.assertEquals(
                                        1,
                                        classLoaderService.queryClassLoaderReferenceCount(
                                                jobId, redeploySecondTaskJars),
                                        "The redeployed generation's second-task reference must "
                                                + "still be held");
                            });
            TaskGroupContext redeployedContext =
                    deploymentService.getActiveExecutionContext(deploymentLocation);
            Assertions.assertSame(
                    classLoaderService
                            .queryClassLoaderById(jobId, redeployFirstTaskJars)
                            .orElseThrow(
                                    () ->
                                            new AssertionError(
                                                    "The redeployed generation must hold the "
                                                            + "classloader it acquired")),
                    redeployedContext.getClassLoader(3L),
                    "The redeployed context must own the first task's classloader");
            Assertions.assertSame(
                    classLoaderService
                            .queryClassLoaderById(jobId, redeploySecondTaskJars)
                            .orElseThrow(
                                    () ->
                                            new AssertionError(
                                                    "The redeployed generation must hold the "
                                                            + "classloader it acquired")),
                    redeployedContext.getClassLoader(4L),
                    "The redeployed context must own the second task's classloader");

            EngineLogCapture.awaitReportedToMaster(
                    engineLog, location, ExecutionState.FAILED, jobId);

            firstRedeployGate.countDown();
            secondRedeployGate.countDown();
            Awaitility.await()
                    .atMost(EngineLogCapture.ASYNC_REPORT_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertThrows(
                                        TaskGroupContextNotFoundException.class,
                                        () ->
                                                deploymentService.getActiveExecutionContext(
                                                        deploymentLocation),
                                        "A finished redeployed generation must leave the active "
                                                + "contexts");
                                Assertions.assertEquals(
                                        0,
                                        classLoaderService.queryClassLoaderReferenceCount(
                                                jobId, failedFirstTaskJars),
                                        "The failed generation's first-task reference must stay "
                                                + "released");
                                Assertions.assertEquals(
                                        0,
                                        classLoaderService.queryClassLoaderReferenceCount(
                                                jobId, failedSecondTaskJars),
                                        "The failed generation's second-task reference must stay "
                                                + "released");
                                Assertions.assertEquals(
                                        0,
                                        classLoaderService.queryClassLoaderReferenceCount(
                                                jobId, redeployFirstTaskJars),
                                        "The redeployed generation's first-task reference must be "
                                                + "released when it finishes");
                                Assertions.assertEquals(
                                        0,
                                        classLoaderService.queryClassLoaderReferenceCount(
                                                jobId, redeploySecondTaskJars),
                                        "The redeployed generation's second-task reference must be "
                                                + "released when it finishes");
                                Assertions.assertEquals(
                                        1,
                                        PostPublicationProbeRegistry.closeCount(3L),
                                        "A redeployed task that closes itself must not be closed a "
                                                + "second time");
                                Assertions.assertEquals(
                                        1,
                                        PostPublicationProbeRegistry.closeCount(4L),
                                        "A redeployed task that closes itself must not be closed a "
                                                + "second time");
                                Assertions.assertEquals(
                                        baselineClassLoaderCount,
                                        classLoaderService.queryClassLoaderCount(),
                                        "Both generations' classloaders must be gone once the "
                                                + "redeployed generation finishes");
                            });
            EngineLogCapture.awaitReportedToMaster(
                    engineLog, location, ExecutionState.FINISHED, jobId);
        } finally {
            PostPublicationProbeRegistry.openAllGates();
            if (taskExecutionService != null) {
                setBlockingTaskExecutorOverride(taskExecutionService, null);
                if (location != null) {
                    try {
                        taskExecutionService.cancelTaskGroup(location);
                    } catch (Exception ignored) {
                        // The location may already be gone if the redeploy finished.
                    }
                }
            }
            if (rejectingExecutor != null) {
                rejectingExecutor.shutdownNow();
            }
            if (workerNode != null) {
                workerNode.shutdown();
            }
            if (masterNode != null) {
                masterNode.shutdown();
            }
            deleteQuietly(failedFirstTaskJar);
            deleteQuietly(failedSecondTaskJar);
            deleteQuietly(redeployFirstTaskJar);
            deleteQuietly(redeploySecondTaskJar);
        }
    }

    /**
     * Dispatches one deployment the way the master does: request a slot from the worker, then
     * invoke {@link DeployTaskOperation} on that worker so {@link
     * TaskExecutionService#deployTask(Data)} runs inside the operation rather than as a direct
     * service call.
     *
     * <p>The slot is released before this method returns. Post-publication failure reports
     * asynchronously, so the release does not wait for the task to finish; it only frees the slot
     * the next deploy of the same location will request again.
     */
    private static TaskDeployState dispatchDeployTask(
            HazelcastInstanceImpl masterNode,
            HazelcastInstanceImpl workerNode,
            TaskGroupImmutableInformation deployment)
            throws Exception {
        NodeEngine masterNodeEngine = masterNode.node.getNodeEngine();
        Address workerAddress = workerNode.getCluster().getLocalMember().getAddress();
        ResourceProfile resourceProfile = new ResourceProfile(CPU.of(0), Memory.of(0));
        SlotAndWorkerProfile slotAndWorker =
                masterNodeEngine
                        .getSerializationService()
                        .<SlotAndWorkerProfile>toObject(
                                NodeEngineUtil.sendOperationToMemberNode(
                                                masterNodeEngine,
                                                new RequestSlotOperation(
                                                        deployment.getJobId(), resourceProfile),
                                                workerAddress)
                                        .get());
        SlotProfile slotProfile = slotAndWorker.getSlotProfile();
        Assertions.assertNotNull(slotProfile, "The worker must allocate a slot for the deploy");
        Assertions.assertEquals(
                workerAddress,
                slotProfile.getWorker(),
                "DeployTaskOperation must target the worker that owns the slot");
        try {
            Data serializedDeployment =
                    masterNodeEngine.getSerializationService().toData(deployment);
            return masterNodeEngine
                    .getSerializationService()
                    .<TaskDeployState>toObject(
                            NodeEngineUtil.sendOperationToMemberNode(
                                            masterNodeEngine,
                                            new DeployTaskOperation(
                                                    slotProfile, serializedDeployment),
                                            slotProfile.getWorker())
                                    .get());
        } finally {
            NodeEngineUtil.sendOperationToMemberNode(
                            masterNodeEngine,
                            new ReleaseSlotOperation(deployment.getJobId(), slotProfile),
                            slotProfile.getWorker())
                    .get();
        }
    }

    private static void deleteQuietly(File file) {
        if (file != null) {
            file.delete();
        }
    }

    /**
     * Builds and deploys one intentionally-failing 3-task {@code TaskGroup} and asserts that every
     * classloader reference it acquired was released, and that the service's total live classloader
     * count returned to the pre-loop baseline - proving that this attempt leaves no residue for the
     * next attempt to accumulate on top of.
     *
     * <p>{@code deployTask}'s deserialization loop is synchronous, and the fix releases leaked
     * references from within the same catch block before returning, so every assertion below
     * observes state immediately after {@code deployTask} returns with no polling required.
     */
    private void runOneFailedDeploymentAttempt(
            TaskExecutionService taskExecutionService,
            DefaultClassLoaderService classLoaderService,
            NodeEngine nodeEngine,
            int attempt,
            int baselineClassLoaderCount)
            throws IOException {
        File firstTaskJar = File.createTempFile("deploy-failure-" + attempt + "-first", ".jar");
        File secondTaskJar = File.createTempFile("deploy-failure-" + attempt + "-second", ".jar");
        File poisonTaskJar = File.createTempFile("deploy-failure-" + attempt + "-poison", ".jar");
        firstTaskJar.deleteOnExit();
        secondTaskJar.deleteOnExit();
        poisonTaskJar.deleteOnExit();
        try {
            Set<URL> firstTaskJars = Collections.singleton(firstTaskJar.toURI().toURL());
            Set<URL> secondTaskJars = Collections.singleton(secondTaskJar.toURI().toURL());
            Set<URL> poisonTaskJars = Collections.singleton(poisonTaskJar.toURI().toURL());
            // Distinct per attempt so a released reference from this attempt can never be
            // mistaken for state a previous attempt already cleaned up.
            long attemptJobId = System.currentTimeMillis() * 1000 + attempt;
            TaskGroupLocation location = new TaskGroupLocation(attemptJobId, 1, 1);

            TaskGroupImmutableInformation taskGroupImmutableInformation =
                    new TaskGroupImmutableInformation(
                            attemptJobId,
                            1,
                            TaskGroupType.INTERMEDIATE_BLOCKING_QUEUE,
                            location,
                            "testFailedMultiTaskDeploymentDoesNotLeakClassLoaders-" + attempt,
                            Arrays.asList(
                                    nodeEngine
                                            .getSerializationService()
                                            .toData(new NoOpValidTask(1L)),
                                    nodeEngine
                                            .getSerializationService()
                                            .toData(new NoOpValidTask(2L)),
                                    // Not a Task: deploying this throws ClassCastException while
                                    // deserializing the third task, after the first two tasks'
                                    // classloaders have already been acquired above.
                                    nodeEngine.getSerializationService().toData("not a task")),
                            Arrays.asList(firstTaskJars, secondTaskJars, poisonTaskJars),
                            Arrays.asList(emptySet(), emptySet(), emptySet()));

            TaskDeployState taskDeployState =
                    taskExecutionService.deployTask(taskGroupImmutableInformation);

            Assertions.assertFalse(
                    taskDeployState.isSuccess(),
                    "Deployment attempt "
                            + attempt
                            + " must fail: the third task cannot deserialize");
            Assertions.assertThrows(
                    TaskGroupContextNotFoundException.class,
                    () -> taskExecutionService.getActiveExecutionContext(location),
                    "A failed deployment attempt must never publish a TaskGroupContext");
            assertClassLoaderFullyReleased(
                    classLoaderService, attempt, attemptJobId, "first", firstTaskJars);
            assertClassLoaderFullyReleased(
                    classLoaderService, attempt, attemptJobId, "second", secondTaskJars);
            assertClassLoaderFullyReleased(
                    classLoaderService, attempt, attemptJobId, "poison", poisonTaskJars);
            Assertions.assertEquals(
                    baselineClassLoaderCount,
                    classLoaderService.queryClassLoaderCount(),
                    "Total live classloader count must return to baseline after attempt "
                            + attempt
                            + "; growth here means a previous attempt's classloader leaked");
        } finally {
            firstTaskJar.delete();
            secondTaskJar.delete();
            poisonTaskJar.delete();
        }
    }

    /**
     * Asserts that the classloader reference acquired for one task's jars during this attempt was
     * released back to zero, which - with cache mode disabled - also implies the classloader
     * instance itself was evicted from {@link DefaultClassLoaderService}'s cache.
     */
    private void assertClassLoaderFullyReleased(
            DefaultClassLoaderService classLoaderService,
            int attempt,
            long attemptJobId,
            String taskLabel,
            Set<URL> taskJars) {
        Assertions.assertEquals(
                0,
                classLoaderService.queryClassLoaderReferenceCount(attemptJobId, taskJars),
                "Classloader reference acquired for the "
                        + taskLabel
                        + " task in attempt "
                        + attempt
                        + " must be released after the deployment fails");
    }

    /**
     * Builds the per-node engine config for this test: a unique cluster name so parallel test runs
     * do not collide, classloader cache mode disabled so a released classloader is actually evicted
     * rather than staying cached forever (see the test Javadoc), and the embedded HTTP server
     * disabled since this test never calls the REST API.
     */
    @NotNull private static SeaTunnelConfig getSeaTunnelConfig(String testClusterName) {
        SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        seaTunnelConfig
                .getHazelcastConfig()
                .setClusterName(TestUtils.getClusterName(testClusterName));
        seaTunnelConfig.getEngineConfig().setClassloaderCacheMode(false);
        seaTunnelConfig.getEngineConfig().getHttpConfig().setEnabled(false);
        return seaTunnelConfig;
    }

    /**
     * Minimal valid {@link Task} standing in for an "earlier task" that deserializes successfully
     * in a multi-task {@code TaskGroup}. Its {@code call()} behavior is never exercised: the group
     * always fails during deployment, before {@code taskGroup.init()} or any task execution is ever
     * reached.
     */
    private static class NoOpValidTask implements Task {

        private final Long taskId;

        NoOpValidTask(Long taskId) {
            this.taskId = taskId;
        }

        /** Never invoked in this test; deployment always fails before execution starts. */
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
     * Installs or clears the executor used for blocking-task submission.
     *
     * <p>{@code TaskExecutionService#blockingTaskExecutorOverride} is package-visible so component
     * tests in the server package can inject a rejecting executor without replacing the
     * service-wide worker pool. This suite lives in another package, so it reaches the same
     * documented hook by reflection instead of adding production-only test plumbing.
     */
    private static void setBlockingTaskExecutorOverride(
            TaskExecutionService taskExecutionService, ExecutorService override) throws Exception {
        Field field = TaskExecutionService.class.getDeclaredField("blockingTaskExecutorOverride");
        field.setAccessible(true);
        field.set(taskExecutionService, override);
    }

    /**
     * State shared between the test thread and the deserialized task copies executed on the worker.
     * The connector classloader delegates {@code org.apache.seatunnel.} classes to its parent, so
     * both copies share these statics.
     */
    private static final class PostPublicationProbeRegistry {

        private static final ConcurrentMap<Long, AtomicInteger> CLOSE_COUNTS =
                new ConcurrentHashMap<>();

        private static final ConcurrentMap<Long, AtomicInteger> ENTERED_CALL_COUNTS =
                new ConcurrentHashMap<>();

        private static final ConcurrentMap<Long, CountDownLatch> ENTERED_CALL =
                new ConcurrentHashMap<>();

        private static final ConcurrentMap<Long, CountDownLatch> INTERRUPTED_CALL =
                new ConcurrentHashMap<>();

        private static final ConcurrentMap<Long, CountDownLatch> CALL_GATES =
                new ConcurrentHashMap<>();

        static void reset() {
            CLOSE_COUNTS.clear();
            ENTERED_CALL_COUNTS.clear();
            ENTERED_CALL.clear();
            INTERRUPTED_CALL.clear();
            CALL_GATES.clear();
        }

        /** Registers one task id with its close counter and, optionally, its call signals. */
        static void registerTask(long taskId, CountDownLatch enteredCall, CountDownLatch callGate) {
            CLOSE_COUNTS.put(taskId, new AtomicInteger());
            ENTERED_CALL_COUNTS.put(taskId, new AtomicInteger());
            if (enteredCall != null) {
                ENTERED_CALL.put(taskId, enteredCall);
            }
            if (callGate != null) {
                CALL_GATES.put(taskId, callGate);
            }
        }

        static void registerInterruptSignal(long taskId, CountDownLatch interruptedCall) {
            INTERRUPTED_CALL.put(taskId, interruptedCall);
        }

        static void countEnteredCall(long taskId) {
            AtomicInteger enteredCount = ENTERED_CALL_COUNTS.get(taskId);
            if (enteredCount != null) {
                enteredCount.incrementAndGet();
            }
            CountDownLatch entered = ENTERED_CALL.get(taskId);
            if (entered != null) {
                entered.countDown();
            }
        }

        static void countInterruptedCall(long taskId) {
            CountDownLatch interrupted = INTERRUPTED_CALL.get(taskId);
            if (interrupted != null) {
                interrupted.countDown();
            }
        }

        static void markClosed(long taskId) {
            AtomicInteger closeCount = CLOSE_COUNTS.get(taskId);
            if (closeCount != null) {
                closeCount.incrementAndGet();
            }
        }

        static int closeCount(long taskId) {
            AtomicInteger closeCount = CLOSE_COUNTS.get(taskId);
            return closeCount == null ? 0 : closeCount.get();
        }

        static int enteredCallCount(long taskId) {
            AtomicInteger enteredCount = ENTERED_CALL_COUNTS.get(taskId);
            return enteredCount == null ? 0 : enteredCount.get();
        }

        /** Releases every gate so a failed assertion cannot strand a probe thread. */
        static void openAllGates() {
            CALL_GATES.values().forEach(CountDownLatch::countDown);
        }
    }

    /**
     * Blocking task that stays inside {@code call()} until the rollback interrupts it. Represents
     * the worker that is already running when a later submission of the same generation fails, so
     * closing it is the worker's responsibility, not the rollback's.
     */
    private static final class RunningProbeTask implements Task {

        private final Long taskId;

        RunningProbeTask(Long taskId) {
            this.taskId = taskId;
        }

        @Override
        public ProgressState call() throws Exception {
            PostPublicationProbeRegistry.countEnteredCall(taskId);
            CountDownLatch gate = PostPublicationProbeRegistry.CALL_GATES.get(taskId);
            try {
                if (gate != null) {
                    gate.await();
                }
            } catch (InterruptedException e) {
                PostPublicationProbeRegistry.countInterruptedCall(taskId);
                throw e;
            }
            return ProgressState.DONE;
        }

        @Override
        public void close() {
            PostPublicationProbeRegistry.markClosed(taskId);
        }

        @Override
        public Long getTaskID() {
            return taskId;
        }
    }

    /**
     * Blocking task whose submission is rejected before a worker exists. The rollback has to close
     * and account for it; its {@code call()} must never run.
     */
    private static final class NeverSubmittedProbeTask implements Task {

        private final Long taskId;

        NeverSubmittedProbeTask(Long taskId) {
            this.taskId = taskId;
        }

        @Override
        public ProgressState call() {
            PostPublicationProbeRegistry.countEnteredCall(taskId);
            return ProgressState.DONE;
        }

        @Override
        public void close() {
            PostPublicationProbeRegistry.markClosed(taskId);
        }

        @Override
        public Long getTaskID() {
            return taskId;
        }
    }

    /**
     * Task of the redeployed generation. It mirrors the production lifecycle of tasks that close
     * themselves before returning {@link ProgressState#DONE}, so a second close by the worker or
     * the tracker would be an observable double close.
     */
    private static final class SelfClosingGatedTask implements Task {

        private final Long taskId;

        /** Rebuilt after deserialization, before {@link #close()} can run. */
        private transient AtomicBoolean closeClaimed;

        SelfClosingGatedTask(Long taskId) {
            this.taskId = taskId;
        }

        @Override
        public ProgressState call() throws Exception {
            PostPublicationProbeRegistry.countEnteredCall(taskId);
            CountDownLatch gate = PostPublicationProbeRegistry.CALL_GATES.get(taskId);
            if (gate != null) {
                gate.await();
            }
            close();
            return ProgressState.DONE;
        }

        @Override
        public void close() {
            if (!closeClaim().compareAndSet(false, true)) {
                return;
            }
            PostPublicationProbeRegistry.markClosed(taskId);
        }

        @Override
        public boolean resourcesClosed() {
            AtomicBoolean claimed = closeClaimed;
            return claimed != null && claimed.get();
        }

        private AtomicBoolean closeClaim() {
            AtomicBoolean claimed = closeClaimed;
            if (claimed == null) {
                synchronized (this) {
                    if (closeClaimed == null) {
                        closeClaimed = new AtomicBoolean();
                    }
                    claimed = closeClaimed;
                }
            }
            return claimed;
        }

        @Override
        public Long getTaskID() {
            return taskId;
        }
    }
}
