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

package org.apache.seatunnel.core.starter.seatunnel.command;

import org.apache.seatunnel.engine.client.job.ClientJobProxy;
import org.apache.seatunnel.engine.common.exception.SeaTunnelEngineException;
import org.apache.seatunnel.engine.common.job.JobResult;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.common.utils.PassiveCompletableFuture;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import com.hazelcast.core.OperationTimeoutException;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;

/** The timed wait behind {@code --sample-timeout}, exercised without an engine. */
class ClientExecuteCommandSampleTimeoutTest {

    private static final Duration GRACE = Duration.ofSeconds(5);

    @Test
    void returnsTheResultWhenTheJobFinishesBeforeTheDeadline() throws Exception {
        CompletableFuture<JobResult> result = new CompletableFuture<>();
        ClientJobProxy proxy = proxy(result);
        result.complete(new JobResult(JobStatus.FINISHED, null));

        JobResult jobResult =
                ClientExecuteCommand.waitForSampleJob(
                        proxy, Duration.ofSeconds(30), System.nanoTime(), GRACE);

        Assertions.assertEquals(JobStatus.FINISHED, jobResult.getStatus());
        Mockito.verify(proxy, Mockito.never()).cancelJob();
    }

    @Test
    void cancelsTheJobAndReportsItsEndStateWhenTheDeadlinePasses() {
        CompletableFuture<JobResult> result = new CompletableFuture<>();
        ClientJobProxy proxy = proxy(result);
        Mockito.doAnswer(
                        invocation -> {
                            result.complete(new JobResult(JobStatus.CANCELED, null));
                            return null;
                        })
                .when(proxy)
                .cancelJob();

        long start = System.nanoTime();
        SampleDryRunTimeoutException timeout =
                Assertions.assertThrows(
                        SampleDryRunTimeoutException.class,
                        () ->
                                ClientExecuteCommand.waitForSampleJob(
                                        proxy, Duration.ofMillis(200), start, GRACE));

        Assertions.assertTrue(System.nanoTime() - start >= Duration.ofMillis(200).toNanos());
        Assertions.assertEquals(JobStatus.CANCELED, timeout.getFinalStatus());
        Assertions.assertEquals(Duration.ofMillis(200), timeout.getTimeout());
        Assertions.assertTrue(
                timeout.getMessage().contains("final status: CANCELED"), timeout.getMessage());
        Mockito.verify(proxy, Mockito.times(1)).cancelJob();
    }

    @Test
    void reportsAnUnknownEndStateWhenTheCancelledJobDoesNotEndWithinTheGrace() {
        ClientJobProxy proxy = proxy(new CompletableFuture<>());

        SampleDryRunTimeoutException timeout =
                Assertions.assertThrows(
                        SampleDryRunTimeoutException.class,
                        () ->
                                ClientExecuteCommand.waitForSampleJob(
                                        proxy,
                                        Duration.ofMillis(50),
                                        System.nanoTime(),
                                        Duration.ofMillis(100)));

        Assertions.assertNull(timeout.getFinalStatus());
        Assertions.assertTrue(
                timeout.getMessage().contains("still ending when the client gave up waiting"),
                timeout.getMessage());
        Mockito.verify(proxy, Mockito.times(1)).cancelJob();
    }

    @Test
    void aDeadlineInThePastStillAsksTheEngineOnceBeforeCancelling() {
        CompletableFuture<JobResult> result = new CompletableFuture<>();
        result.complete(new JobResult(JobStatus.FINISHED, null));
        ClientJobProxy proxy = proxy(result);

        JobResult jobResult =
                Assertions.assertDoesNotThrow(
                        () ->
                                ClientExecuteCommand.waitForSampleJob(
                                        proxy,
                                        Duration.ofMillis(1),
                                        System.nanoTime() - Duration.ofSeconds(1).toNanos(),
                                        GRACE));

        Assertions.assertEquals(JobStatus.FINISHED, jobResult.getStatus());
        Mockito.verify(proxy, Mockito.never()).cancelJob();
    }

    @Test
    void reissuesTheWaitAfterARetryableInvocationFailure() throws Exception {
        CompletableFuture<JobResult> first = new CompletableFuture<>();
        first.completeExceptionally(new OperationTimeoutException("invocation timed out"));
        CompletableFuture<JobResult> second = new CompletableFuture<>();
        second.complete(new JobResult(JobStatus.FINISHED, null));
        AtomicInteger calls = new AtomicInteger();
        ClientJobProxy proxy = Mockito.mock(ClientJobProxy.class);
        Mockito.when(proxy.doWaitForJobComplete())
                .thenAnswer(
                        invocation ->
                                new PassiveCompletableFuture<>(
                                        calls.getAndIncrement() == 0 ? first : second));

        JobResult jobResult =
                ClientExecuteCommand.waitForSampleJob(
                        proxy, Duration.ofSeconds(30), System.nanoTime(), GRACE);

        Assertions.assertEquals(JobStatus.FINISHED, jobResult.getStatus());
        Assertions.assertEquals(2, calls.get());
        Mockito.verify(proxy, Mockito.never()).cancelJob();
    }

    @Test
    void aRetryableFailureAtTheDeadlineTakesTheTimeoutPath() {
        CompletableFuture<JobResult> failed = new CompletableFuture<>();
        failed.completeExceptionally(new OperationTimeoutException("invocation timed out"));
        CompletableFuture<JobResult> afterCancel = new CompletableFuture<>();
        afterCancel.complete(new JobResult(JobStatus.CANCELED, null));
        AtomicInteger calls = new AtomicInteger();
        ClientJobProxy proxy = Mockito.mock(ClientJobProxy.class);
        Mockito.when(proxy.doWaitForJobComplete())
                .thenAnswer(
                        invocation ->
                                new PassiveCompletableFuture<>(
                                        calls.getAndIncrement() == 0 ? failed : afterCancel));

        SampleDryRunTimeoutException timeout =
                Assertions.assertThrows(
                        SampleDryRunTimeoutException.class,
                        () ->
                                ClientExecuteCommand.waitForSampleJob(
                                        proxy,
                                        Duration.ofMillis(1),
                                        System.nanoTime() - Duration.ofSeconds(1).toNanos(),
                                        GRACE));

        Assertions.assertEquals(JobStatus.CANCELED, timeout.getFinalStatus());
        Mockito.verify(proxy, Mockito.times(1)).cancelJob();
    }

    @Test
    void aJobThatFinishesWhileBeingCancelledIsReportedAsFinished() {
        CompletableFuture<JobResult> result = new CompletableFuture<>();
        ClientJobProxy proxy = proxy(result);
        Mockito.doAnswer(
                        invocation -> {
                            result.complete(new JobResult(JobStatus.FINISHED, null));
                            return null;
                        })
                .when(proxy)
                .cancelJob();

        JobResult jobResult =
                Assertions.assertDoesNotThrow(
                        () ->
                                ClientExecuteCommand.waitForSampleJob(
                                        proxy, Duration.ofMillis(50), System.nanoTime(), GRACE));

        Assertions.assertEquals(JobStatus.FINISHED, jobResult.getStatus());
        Mockito.verify(proxy, Mockito.times(1)).cancelJob();
    }

    @Test
    void aJobThatFailsWhileBeingCancelledKeepsItsError() {
        CompletableFuture<JobResult> result = new CompletableFuture<>();
        ClientJobProxy proxy = proxy(result);
        Mockito.doAnswer(
                        invocation -> {
                            result.complete(new JobResult(JobStatus.FAILED, "reader exploded"));
                            return null;
                        })
                .when(proxy)
                .cancelJob();

        JobResult jobResult =
                Assertions.assertDoesNotThrow(
                        () ->
                                ClientExecuteCommand.waitForSampleJob(
                                        proxy, Duration.ofMillis(50), System.nanoTime(), GRACE));

        Assertions.assertEquals(JobStatus.FAILED, jobResult.getStatus());
        Assertions.assertEquals("reader exploded", jobResult.getError());
    }

    @Test
    void aRetryableFailureThrownWhileIssuingTheWaitIsRetried() {
        CompletableFuture<JobResult> done = new CompletableFuture<>();
        done.complete(new JobResult(JobStatus.FINISHED, null));
        AtomicInteger calls = new AtomicInteger();
        ClientJobProxy proxy = Mockito.mock(ClientJobProxy.class);
        Mockito.when(proxy.doWaitForJobComplete())
                .thenAnswer(
                        invocation -> {
                            if (calls.getAndIncrement() == 0) {
                                throw new OperationTimeoutException("client reconnecting");
                            }
                            return new PassiveCompletableFuture<>(done);
                        });

        JobResult jobResult =
                Assertions.assertDoesNotThrow(
                        () ->
                                ClientExecuteCommand.waitForSampleJob(
                                        proxy, Duration.ofSeconds(30), System.nanoTime(), GRACE));

        Assertions.assertEquals(JobStatus.FINISHED, jobResult.getStatus());
        Assertions.assertEquals(2, calls.get());
        Mockito.verify(proxy, Mockito.never()).cancelJob();
    }

    @Test
    void aFailedCancelRequestStillReportsTheTimeout() {
        ClientJobProxy proxy = proxy(new CompletableFuture<>());
        Mockito.doThrow(new IllegalStateException("master gone")).when(proxy).cancelJob();

        SampleDryRunTimeoutException timeout =
                Assertions.assertThrows(
                        SampleDryRunTimeoutException.class,
                        () ->
                                ClientExecuteCommand.waitForSampleJob(
                                        proxy, Duration.ofMillis(50), System.nanoTime(), GRACE));

        Assertions.assertNull(timeout.getFinalStatus());
        Mockito.verify(proxy, Mockito.times(1)).cancelJob();
    }

    @Test
    void aNonRetryableFailureIsNotTurnedIntoATimeout() {
        CompletableFuture<JobResult> result = new CompletableFuture<>();
        result.completeExceptionally(new IllegalStateException("job master gone"));
        ClientJobProxy proxy = proxy(result);

        SeaTunnelEngineException failure =
                Assertions.assertThrows(
                        SeaTunnelEngineException.class,
                        () ->
                                ClientExecuteCommand.waitForSampleJob(
                                        proxy, Duration.ofSeconds(30), System.nanoTime(), GRACE));

        Assertions.assertInstanceOf(IllegalStateException.class, failure.getCause());
        Mockito.verify(proxy, Mockito.never()).cancelJob();
    }

    private static ClientJobProxy proxy(CompletableFuture<JobResult> result) {
        ClientJobProxy proxy = Mockito.mock(ClientJobProxy.class);
        Mockito.when(proxy.doWaitForJobComplete())
                .thenAnswer(invocation -> new PassiveCompletableFuture<>(result));
        Mockito.when(proxy.getJobId()).thenReturn(42L);
        return proxy;
    }
}
