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

package org.apache.seatunnel.engine.server.dag.physical;

import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;
import org.apache.seatunnel.engine.server.common.statestore.jobstate.hazelcast.HazelcastJobStateStore;
import org.apache.seatunnel.engine.server.common.statestore.timestamp.hazelcast.HazelcastStateTimestampStateStore;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.map.IMap;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * The pre-applied slot futures are merged by every pipeline that restores.
 *
 * <p>{@code SubPlan.stateProcess()} is synchronized per pipeline, but each pipeline is a different
 * {@code SubPlan} instance, so two pipelines of the same job can merge into this one map from their
 * own threads while {@code ResourceUtils} and {@code PendingDiagnosticsCollector} read it from
 * others. The whole-job pre-apply installs every pipeline's keys up front, so a restoring pipeline
 * normally only replaces an existing value rather than inserting or resizing. That is not absolute:
 * after a master failover {@code preApplyResourcesForAll} skips the {@code FINISHED} groups of a
 * {@code RUNNING} pipeline, and if that pipeline later restores it re-installs its full vertex set,
 * so it can insert keys that were never there. The field was a plain {@code HashMap}, which gives a
 * reader on another thread no happens-before guarantee for a replacement: the reader can observe a
 * stale future whose slot has already been released by the restore that replaced it, or the
 * unsynchronized structural state the copy constructor walks can be left inconsistent by a
 * concurrent {@code putAll}.
 */
class PhysicalPlanPreApplyFuturesTest {

    private static PhysicalPlan newPhysicalPlan() {
        JobConfig jobConfig = new JobConfig();
        jobConfig.setName("pre-apply-test");

        JobImmutableInformation information = mock(JobImmutableInformation.class);
        when(information.getJobId()).thenReturn(7L);
        when(information.getJobConfig()).thenReturn(jobConfig);

        @SuppressWarnings("unchecked")
        IMap<Object, Object> runningJobStateIMap = mock(IMap.class);
        @SuppressWarnings("unchecked")
        IMap<Object, Long[]> runningJobStateTimestampsIMap = mock(IMap.class);

        return new PhysicalPlan(
                Collections.singletonList(mock(SubPlan.class)),
                mock(ExecutorService.class),
                information,
                System.currentTimeMillis(),
                new HazelcastJobStateStore(runningJobStateIMap),
                new HazelcastStateTimestampStateStore(runningJobStateTimestampsIMap));
    }

    private static TaskGroupLocation location(int pipelineId, int taskGroupId) {
        return new TaskGroupLocation(7L, pipelineId, taskGroupId);
    }

    /** Task groups of one pipeline, every value the same marker future. */
    private static Map<TaskGroupLocation, CompletableFuture<SlotProfile>> pipelineEntries(
            int pipelineId, int taskGroups, CompletableFuture<SlotProfile> value) {
        Map<TaskGroupLocation, CompletableFuture<SlotProfile>> map = new HashMap<>();
        for (int i = 0; i < taskGroups; i++) {
            map.put(location(pipelineId, i), value);
        }
        return map;
    }

    private static Map<TaskGroupLocation, CompletableFuture<SlotProfile>> entries(
            int from, int count) {
        Map<TaskGroupLocation, CompletableFuture<SlotProfile>> map = new HashMap<>();
        for (int i = from; i < from + count; i++) {
            map.put(location(1, i), CompletableFuture.completedFuture(new SlotProfile()));
        }
        return map;
    }

    @Test
    void theMapIsSafeForConcurrentAccessFromTheStart() {
        Assertions.assertInstanceOf(
                ConcurrentMap.class,
                newPhysicalPlan().getPreApplyResourceFutures(),
                "pipelines merge into this map from their own threads");
    }

    @Test
    void replacingTheMapDoesNotPutANonConcurrentOneBack() {
        // The whole-job path hands over a locally built HashMap. Storing it as
        // given would silently undo the contract for every pipeline that
        // restores afterwards and merges into it.
        PhysicalPlan plan = newPhysicalPlan();
        Map<TaskGroupLocation, CompletableFuture<SlotProfile>> handedOver = entries(0, 3);

        plan.setPreApplyResourceFutures(handedOver);

        Assertions.assertInstanceOf(
                ConcurrentMap.class,
                plan.getPreApplyResourceFutures(),
                "a plain map must not be installed");
        Assertions.assertEquals(
                handedOver.keySet(),
                plan.getPreApplyResourceFutures().keySet(),
                "every handed-over entry must survive the copy");
    }

    @Test
    void replacingTheMapWithNothingLeavesAUsableMap() {
        PhysicalPlan plan = newPhysicalPlan();

        plan.setPreApplyResourceFutures(null);

        Assertions.assertTrue(plan.getPreApplyResourceFutures().isEmpty());
        // A later restore merges into whatever is stored; that must not NPE.
        plan.getPreApplyResourceFutures().putAll(entries(0, 1));
        Assertions.assertEquals(1, plan.getPreApplyResourceFutures().size());
    }

    @Test
    void overlappingRestoresEachReplaceTheirOwnPipelineEntries() throws Exception {
        // Modelled on the engine's actual access pattern rather than on bulk
        // insertion: the whole-job pre-apply installs every pipeline's keys
        // before the job runs, so a restoring pipeline only ever REPLACES the
        // values of keys that already exist. Four pipelines do that at once
        // while a fifth thread copies the map, which is what
        // PendingDiagnosticsCollector does from a REST thread.
        //
        // This passes on an unsynchronized map too, and is not claimed as a
        // regression test for the visibility hazard -- a JMM stale read is not
        // deterministically observable. What it does guard is the shape: if a
        // future change made restore INSERT keys instead of replacing them,
        // the structural hazard would be back and the size assertion here
        // would be the first thing to notice.
        PhysicalPlan plan = newPhysicalPlan();
        int pipelines = 4;
        int taskGroups = 250;
        CompletableFuture<SlotProfile> seeded =
                CompletableFuture.completedFuture(new SlotProfile());

        Map<TaskGroupLocation, CompletableFuture<SlotProfile>> wholeJob = new HashMap<>();
        for (int p = 1; p <= pipelines; p++) {
            wholeJob.putAll(pipelineEntries(p, taskGroups, seeded));
        }
        plan.setPreApplyResourceFutures(wholeJob);

        List<Map<TaskGroupLocation, CompletableFuture<SlotProfile>>> replacements =
                new ArrayList<>();
        for (int p = 1; p <= pipelines; p++) {
            replacements.add(
                    pipelineEntries(
                            p, taskGroups, CompletableFuture.completedFuture(new SlotProfile())));
        }

        ExecutorService threads = Executors.newFixedThreadPool(pipelines + 1);
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(pipelines);
        // Released once the reader is demonstrably inside its copy loop. Without it the single
        // start latch frees the writers and the reader together and nothing orders them: under an
        // unfavourable schedule the reader could evaluate stopReader for the first time only after
        // the writers had already finished, copy nothing, and the test would still pass with the
        // concurrent branch never exercised. Making the writers wait for the reader's first copy
        // puts the overlap in the structure rather than leaving it to chance -- note this is an
        // ordering guarantee, not a claim about how many copies land inside the writes, which
        // would depend on scheduling and is deliberately not asserted.
        CountDownLatch readerCopying = new CountDownLatch(1);
        AtomicBoolean stopReader = new AtomicBoolean(false);
        AtomicReference<Throwable> readerFailure = new AtomicReference<>();
        List<Future<?>> writerFutures = new ArrayList<>();
        Future<?> readerFuture;
        try {
            for (Map<TaskGroupLocation, CompletableFuture<SlotProfile>> batch : replacements) {
                writerFutures.add(
                        threads.submit(
                                () -> {
                                    try {
                                        start.await();
                                        Assertions.assertTrue(
                                                readerCopying.await(10, TimeUnit.SECONDS),
                                                "the diagnostics reader never started copying");
                                        plan.getPreApplyResourceFutures().putAll(batch);
                                    } catch (InterruptedException e) {
                                        Thread.currentThread().interrupt();
                                    } finally {
                                        done.countDown();
                                    }
                                }));
            }
            readerFuture =
                    threads.submit(
                            () -> {
                                try {
                                    start.await();
                                    while (!stopReader.get()) {
                                        // The diagnostics reader's copy must not blow up
                                        // while the restores are writing.
                                        new HashMap<>(plan.getPreApplyResourceFutures());
                                        readerCopying.countDown();
                                    }
                                } catch (InterruptedException e) {
                                    Thread.currentThread().interrupt();
                                } catch (Throwable t) {
                                    readerFailure.set(t);
                                } finally {
                                    // A reader that died before its first copy must not leave the
                                    // writers blocked on a latch that can no longer be released.
                                    readerCopying.countDown();
                                }
                            });
            start.countDown();
            Assertions.assertTrue(
                    done.await(30, TimeUnit.SECONDS), "pipeline restores did not finish");

            // Every writer's own exception would otherwise be swallowed by the executor: the
            // Future from submit() was previously discarded, so putAll() throwing (e.g. on a map
            // that is not actually safe for this access pattern) would vanish silently instead of
            // failing the test.
            for (Future<?> writer : writerFutures) {
                writer.get(10, TimeUnit.SECONDS);
            }

            // Writers are done, so the reader's own loop condition would end it on its own in at
            // most one more iteration; stopReader just makes that explicit instead of relying on
            // the reader to notice `done` reaching zero. Join it with a bounded get() -- a plain
            // HashMap's copy constructor does not check the interrupt flag mid-copy, so
            // interrupting it is not a reliable way to stop it, and asserting readerFailure
            // before the reader thread has actually finished would race it.
            stopReader.set(true);
            readerFuture.get(10, TimeUnit.SECONDS);
        } finally {
            // Also set here, not only on the success path above: if the writer join rethrows --
            // the very failure this test exists to surface -- control jumps straight to this
            // block with the reader still looping. shutdownNow() interrupts, but neither the
            // map copy nor AtomicBoolean.get() checks the interrupt flag, so the reader would
            // never stop, awaitTermination would fail, and a plain finally replaces the
            // original exception rather than suppressing it: the writer's error would be
            // reported as "executor did not terminate" and a non-daemon thread would be left
            // spinning for the rest of the fork.
            stopReader.set(true);
            threads.shutdownNow();
            Assertions.assertTrue(
                    threads.awaitTermination(10, TimeUnit.SECONDS),
                    "executor did not terminate after the test");
        }

        Assertions.assertNull(readerFailure.get(), "the diagnostics copy failed");
        Assertions.assertEquals(
                pipelines * taskGroups,
                plan.getPreApplyResourceFutures().size(),
                "a restore must replace entries, never add or drop them");
        for (Map<TaskGroupLocation, CompletableFuture<SlotProfile>> batch : replacements) {
            for (Map.Entry<TaskGroupLocation, CompletableFuture<SlotProfile>> entry :
                    batch.entrySet()) {
                Assertions.assertSame(
                        entry.getValue(),
                        plan.getPreApplyResourceFutures().get(entry.getKey()),
                        "stale pre-applied future for " + entry.getKey());
            }
        }
    }
}
