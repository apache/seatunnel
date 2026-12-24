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

package org.apache.seatunnel.lineage.flink;

import org.apache.seatunnel.lineage.LineageConfig;
import org.apache.seatunnel.lineage.LineageDataset;
import org.apache.seatunnel.lineage.LineageEvent;
import org.apache.seatunnel.lineage.LineageEventType;

import org.apache.flink.api.common.JobID;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

class LineageJobStatusHookTest {

    @BeforeEach
    void resetBackend() throws Exception {
        // The emitting thread is shared by every hook of the process, so an event still queued by
        // the previous test would otherwise be recorded into this test's list.
        awaitEmissions();
        RecordingLineageBackend.reset();
    }

    /** Waits for one recorded event with this run id. Does not drain the pending-task set. */
    private static LineageEvent awaitEmission(UUID runId) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (System.nanoTime() < deadline) {
            LineageEvent candidate =
                    RecordingLineageBackend.EMISSIONS.poll(50, TimeUnit.MILLISECONDS);
            if (candidate != null && runId.equals(candidate.runId())) {
                return candidate;
            }
        }
        return null;
    }

    private static void waitUntilPendingReturnsTo(int baseline) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (System.nanoTime() < deadline) {
            if (LineageJobStatusHook.pendingTerminalCount() == baseline) {
                return;
            }
            Thread.sleep(10L);
        }
        Assertions.assertEquals(
                baseline,
                LineageJobStatusHook.pendingTerminalCount(),
                "completed terminal tasks must leave the pending set");
    }

    /** Waits for the events the terminal callbacks handed to the emitting thread. */
    private static void awaitEmissions() throws Exception {
        Assertions.assertTrue(
                LineageJobStatusHook.awaitPendingEmissions(5000),
                "the queued lineage events must have been emitted");
    }

    private static LineageConfig config(String token) {
        return config(token, null);
    }

    private static LineageConfig config(String token, Long heartbeatMs) {
        Map<String, Object> options = new LinkedHashMap<>();
        options.put(LineageConfig.ENABLED, true);
        options.put(LineageConfig.TRANSPORT, RecordingLineageBackend.NAME);
        options.put(LineageConfig.URL, "http://127.0.0.1:1");
        if (heartbeatMs != null) {
            options.put(LineageConfig.HEARTBEAT_MIN_INTERVAL_MS, heartbeatMs);
        }
        LineageConfig resolved =
                LineageConfig.resolve(
                        options,
                        Collections.<String, Object>emptyMap(),
                        Collections.<String, Object>emptyMap());
        return resolved.withAuthToken(token);
    }

    private static LineageEvent event() {
        return LineageEvent.builder()
                .runId(UUID.randomUUID())
                .eventTime(ZonedDateTime.now(ZoneOffset.UTC))
                .eventType(LineageEventType.START)
                .jobNamespace("seatunnel")
                .jobName("hook-test")
                .producer("https://seatunnel.apache.org/test")
                .runFacet("seatunnel_properties")
                .outputs(Collections.singletonList(LineageDataset.of("mysql://db", "sales.orders")))
                .build();
    }

    private static final JobID JOB_1 = JobID.fromHexString("00000000000000000000000000000001");
    private static final JobID JOB_2 = JobID.fromHexString("00000000000000000000000000000002");
    private static final JobID JOB_3 = JobID.fromHexString("00000000000000000000000000000003");

    @Test
    void emitsTheTerminalEventTypeThatMatchesTheCallback() throws Throwable {
        LineageJobStatusHook hook =
                new LineageJobStatusHook(config(null), Collections.singletonList(event()));

        hook.onFinished(JOB_1);
        hook.onFailed(JOB_2, new IllegalStateException("boom"));
        hook.onCanceled(JOB_3);
        awaitEmissions();

        Map<String, LineageEventType> byJob = new LinkedHashMap<>();
        for (LineageEvent emitted : RecordingLineageBackend.EVENTS) {
            byJob.put(
                    String.valueOf(
                            emitted.runProperties()
                                    .get(LineageJobStatusHook.FLINK_JOB_ID_PROPERTY)),
                    emitted.eventType());
        }
        Assertions.assertEquals(3, RecordingLineageBackend.EVENTS.size());
        Assertions.assertEquals(LineageEventType.COMPLETE, byJob.get(JOB_1.toString()));
        Assertions.assertEquals(LineageEventType.FAIL, byJob.get(JOB_2.toString()));
        Assertions.assertEquals(LineageEventType.ABORT, byJob.get(JOB_3.toString()));
    }

    /** A detached hook still owns COMPLETE when the client is gone, and the heartbeat must stop. */
    @Test
    void emitsCompleteWhenTheClientIsGoneAndStopsHeartbeats() throws Throwable {
        LineageJobStatusHook hook =
                new LineageJobStatusHook(config(null, 30L), Collections.singletonList(event()));

        hook.onCreated(JOB_1);
        Assertions.assertNotNull(RecordingLineageBackend.EMISSIONS.poll(5, TimeUnit.SECONDS));
        Assertions.assertFalse(RecordingLineageBackend.EVENTS.isEmpty());
        for (LineageEvent emitted : RecordingLineageBackend.EVENTS) {
            Assertions.assertEquals(LineageEventType.RUNNING, emitted.eventType());
        }

        // The client listener never runs. The job still reaches FINISHED on the JobManager.
        hook.onFinished(JOB_1);
        awaitEmissions();

        LineageEvent terminal =
                RecordingLineageBackend.EVENTS.get(RecordingLineageBackend.EVENTS.size() - 1);
        Assertions.assertEquals(LineageEventType.COMPLETE, terminal.eventType());
        Assertions.assertEquals(
                JOB_1.toString(),
                terminal.runProperties().get(LineageJobStatusHook.FLINK_JOB_ID_PROPERTY));
        int afterTerminal = RecordingLineageBackend.EVENTS.size();
        RecordingLineageBackend.EMISSIONS.clear();
        Assertions.assertNull(RecordingLineageBackend.EMISSIONS.poll(300, TimeUnit.MILLISECONDS));
        Assertions.assertEquals(
                afterTerminal,
                RecordingLineageBackend.EVENTS.size(),
                "heartbeats must stop once the terminal event has been sent");
    }

    /**
     * An attached hook now owns COMPLETE. The client is gone, so the JobManager still closes the
     * run once and stops heartbeats. The COMPLETE carries no output statistics.
     */
    @Test
    void attachedHookEmitsCompleteWhenTheClientIsGoneAndStopsHeartbeats() throws Throwable {
        LineageJobStatusHook hook =
                new LineageJobStatusHook(config(null, 30L), Collections.singletonList(event()));

        hook.onCreated(JOB_1);
        Assertions.assertNotNull(RecordingLineageBackend.EMISSIONS.poll(5, TimeUnit.SECONDS));
        hook.onFinished(JOB_1);
        awaitEmissions();

        LineageEvent terminal =
                RecordingLineageBackend.EVENTS.get(RecordingLineageBackend.EVENTS.size() - 1);
        Assertions.assertEquals(LineageEventType.COMPLETE, terminal.eventType());
        Assertions.assertNull(terminal.outputs().get(0).outputStatistics());
        int afterTerminal = RecordingLineageBackend.EVENTS.size();
        RecordingLineageBackend.EMISSIONS.clear();
        Assertions.assertNull(RecordingLineageBackend.EMISSIONS.poll(300, TimeUnit.MILLISECONDS));
        Assertions.assertEquals(
                afterTerminal,
                RecordingLineageBackend.EVENTS.size(),
                "heartbeats must stop once the terminal event has been sent");
    }

    /** FAIL after acceptance still comes from the hook. */
    @Test
    void hookStillEmitsFail() throws Throwable {
        LineageJobStatusHook hook =
                new LineageJobStatusHook(config(null, 0L), Collections.singletonList(event()));
        hook.onFailed(JOB_1, new IllegalStateException("boom"));
        awaitEmissions();
        Assertions.assertEquals(1, RecordingLineageBackend.EVENTS.size());
        Assertions.assertEquals(
                LineageEventType.FAIL, RecordingLineageBackend.EVENTS.get(0).eventType());
    }

    /**
     * One unreachable receiver must not make every other output pay a full retry cycle, and must
     * not keep the JobManager thread busy for the whole event set.
     */
    @Test
    @Timeout(5)
    void skipsRemainingOutputsWhenTheReceiverIsUnreachable() throws Throwable {
        RecordingLineageBackend.failDelivery = true;
        List<LineageEvent> outputs = Arrays.asList(event(), event(), event(), event());
        LineageJobStatusHook hook = new LineageJobStatusHook(config(null, 0L), outputs);

        hook.onFinished(JOB_1);
        awaitEmissions();

        Assertions.assertEquals(
                1,
                RecordingLineageBackend.ATTEMPTS.get(),
                "only the first output may be attempted");
        Assertions.assertTrue(RecordingLineageBackend.EVENTS.isEmpty());
    }

    /**
     * A finished terminal send drops only its own Future. The proof is the receiver queue and
     * {@link LineageJobStatusHook#pendingTerminalCount()}, not the test drain helper.
     */
    @Test
    @Timeout(10)
    void productionCompletionReleasesPendingTerminalTasks() throws Throwable {
        int baseline = LineageJobStatusHook.pendingTerminalCount();
        for (int i = 0; i < 20; i++) {
            LineageEvent sent = event();
            new LineageJobStatusHook(config(null, 0L), Collections.singletonList(sent))
                    .onFinished(JOB_1);
            Assertions.assertNotNull(
                    awaitEmission(sent.runId()), "terminal event " + i + " was not delivered");
        }
        waitUntilPendingReturnsTo(baseline);

        LineageEvent blockedEvent = event();
        RecordingLineageBackend.blockedRunId = blockedEvent.runId();
        RecordingLineageBackend.blockedEntered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        RecordingLineageBackend.blockedRelease = release;
        try {
            new LineageJobStatusHook(config(null, 0L), Collections.singletonList(blockedEvent))
                    .onFinished(JOB_2);
            Assertions.assertTrue(
                    RecordingLineageBackend.blockedEntered.await(5, TimeUnit.SECONDS),
                    "the in-flight send must have started");
            Assertions.assertEquals(baseline + 1, LineageJobStatusHook.pendingTerminalCount());
        } finally {
            release.countDown();
            RecordingLineageBackend.blockedRunId = null;
            RecordingLineageBackend.blockedRelease = null;
        }
        Assertions.assertNotNull(awaitEmission(blockedEvent.runId()));
        waitUntilPendingReturnsTo(baseline);
    }

    /**
     * Ownership is registered before the callable returns. While the worker is still inside {@code
     * finally}, the future is not done and the pending count is already one above the baseline.
     */
    @Test
    @Timeout(10)
    void registersTheTerminalTaskBeforeItCanComplete() throws Throwable {
        int baseline = LineageJobStatusHook.pendingTerminalCount();
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        LineageJobStatusHook.terminalCallableFinallyEntered = entered;
        LineageJobStatusHook.terminalCallableFinallyRelease = release;
        LineageEvent sent = event();
        try {
            new LineageJobStatusHook(config(null, 0L), Collections.singletonList(sent))
                    .onFinished(JOB_1);
            Assertions.assertTrue(
                    entered.await(5, TimeUnit.SECONDS),
                    "the worker must reach the end of its callable before the future completes");
            Assertions.assertEquals(baseline + 1, LineageJobStatusHook.pendingTerminalCount());
            Assertions.assertTrue(
                    LineageJobStatusHook.pendingTerminalStillRunning(),
                    "the future must still be incomplete while the callable has not returned");
        } finally {
            release.countDown();
            LineageJobStatusHook.terminalCallableFinallyEntered = null;
            LineageJobStatusHook.terminalCallableFinallyRelease = null;
        }
        Assertions.assertNotNull(awaitEmission(sent.runId()));
        waitUntilPendingReturnsTo(baseline);
    }

    /**
     * A send that never returns occupies only that job's thread. Another job's terminal event still
     * leaves inside a fixed budget.
     */
    @Test
    void aSlowJobDoesNotDelayAnotherJobsTerminalEvent() throws Throwable {
        LineageEvent slowEvent = event();
        LineageEvent fastEvent = event();
        RecordingLineageBackend.blockedRunId = slowEvent.runId();
        RecordingLineageBackend.blockedEntered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        RecordingLineageBackend.blockedRelease = release;
        LineageJobStatusHook slow =
                new LineageJobStatusHook(config(null, 0L), Collections.singletonList(slowEvent));
        LineageJobStatusHook fast =
                new LineageJobStatusHook(config(null, 0L), Collections.singletonList(fastEvent));
        long budgetMs = 2000L;
        try {
            slow.onFinished(JOB_1);
            Assertions.assertTrue(
                    RecordingLineageBackend.blockedEntered.await(5, TimeUnit.SECONDS),
                    "the slow job must be inside its send");

            long started = System.nanoTime();
            fast.onFinished(JOB_2);
            LineageEvent delivered = null;
            while (TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started) < budgetMs) {
                for (LineageEvent candidate : RecordingLineageBackend.EVENTS) {
                    if (fastEvent.runId().equals(candidate.runId())) {
                        delivered = candidate;
                        break;
                    }
                }
                if (delivered != null) {
                    break;
                }
                Thread.sleep(20L);
            }
            long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
            Assertions.assertNotNull(
                    delivered,
                    "the other job's terminal event must arrive while the slow job is still blocked");
            Assertions.assertEquals(LineageEventType.COMPLETE, delivered.eventType());
            Assertions.assertTrue(
                    elapsedMs < budgetMs,
                    "the other job waited " + elapsedMs + "ms, past the " + budgetMs + "ms budget");
        } finally {
            release.countDown();
            awaitEmissions();
        }
    }

    /**
     * The JobGraph carrying this hook is written to the BlobServer and to HA storage, so the
     * instance must never hold a receiver credential. The JobManager resolves the token again from
     * its own configuration and environment.
     */
    @Test
    void survivesTheJobGraphRoundTripWithoutCarryingTheToken() throws Throwable {
        LineageJobStatusHook hook =
                new LineageJobStatusHook(
                        config("secret-token").withAuthToken(null),
                        Collections.singletonList(event()));

        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (ObjectOutputStream out = new ObjectOutputStream(bytes)) {
            out.writeObject(hook);
        }
        Assertions.assertFalse(
                new String(bytes.toByteArray(), "ISO-8859-1").contains("secret-token"),
                "a serialized hook must not carry the receiver token");

        LineageJobStatusHook restored;
        try (ObjectInputStream in =
                new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
            restored = (LineageJobStatusHook) in.readObject();
        }

        restored.onFinished(JOB_1);
        awaitEmissions();
        Assertions.assertEquals(1, RecordingLineageBackend.EVENTS.size());
        Assertions.assertEquals(
                LineageEventType.COMPLETE, RecordingLineageBackend.EVENTS.get(0).eventType());
        Assertions.assertNull(RecordingLineageBackend.CONFIGS.get(0).authToken());
    }

    /**
     * The deployed hook re-resolves from its non-sensitive job map, the JobManager cluster
     * configuration, and the process environment. The serialized graph does not carry the token.
     * Without a token, the job layer still supplies enablement and the URL.
     */
    @Test
    void deployedHookReResolvesWithJobLayerOverClusterAndEnvironment() throws Throwable {
        LineageConfig submitted = config("secret-token").withAuthToken(null);
        Map<String, Object> jobLayer = submitted.toNonSensitiveMap();
        Assertions.assertFalse(jobLayer.containsKey(LineageConfig.AUTH_TOKEN));
        LineageConfig expected = null;
        IllegalArgumentException rejected = null;
        try {
            expected = LineageConfig.resolve(jobLayer, FlinkClusterOptions.load(), System.getenv());
        } catch (IllegalArgumentException error) {
            rejected = error;
        }
        LineageJobStatusHook hook =
                new LineageJobStatusHook(submitted, Collections.singletonList(event()));

        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (ObjectOutputStream out = new ObjectOutputStream(bytes)) {
            out.writeObject(hook);
        }
        Assertions.assertFalse(
                new String(bytes.toByteArray(), "ISO-8859-1").contains("secret-token"));

        LineageJobStatusHook restored;
        try (ObjectInputStream in =
                new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
            restored = (LineageJobStatusHook) in.readObject();
        }
        restored.onFinished(JOB_1);
        awaitEmissions();

        if (rejected != null) {
            Assertions.assertTrue(
                    RecordingLineageBackend.CONFIGS.isEmpty(),
                    "a trusted-receiver rejection must drop the JobManager send");
            return;
        }
        Assertions.assertFalse(RecordingLineageBackend.CONFIGS.isEmpty());
        LineageConfig actual = RecordingLineageBackend.CONFIGS.get(0);
        Assertions.assertEquals(expected.enabled(), actual.enabled());
        Assertions.assertEquals(expected.url(), actual.url());
        Assertions.assertEquals(expected.transport(), actual.transport());
        Assertions.assertEquals(expected.authToken(), actual.authToken());
        if (expected.authToken() == null) {
            Assertions.assertTrue(actual.enabled());
            Assertions.assertEquals("http://127.0.0.1:1", actual.url());
        }
    }

    /**
     * Locks the shipped precedence. A job still overrides enablement and URL when no token exists.
     */
    @Test
    void jobOverridesEnablementAndUrlWhenNoTokenIsConfigured() {
        Map<String, Object> job = new LinkedHashMap<>();
        job.put(LineageConfig.ENABLED, true);
        job.put(LineageConfig.URL, "http://job.example/lineage");
        job.put(LineageConfig.TRANSPORT, "http");
        Map<String, Object> cluster = new LinkedHashMap<>();
        cluster.put(LineageConfig.ENABLED, false);
        cluster.put(LineageConfig.URL, "http://cluster.example/lineage");
        Map<String, Object> environment = new LinkedHashMap<>();
        environment.put("OPENLINEAGE_ENABLED", "false");
        environment.put("OPENLINEAGE_URL", "http://env.example/lineage");

        LineageConfig resolved = LineageConfig.resolve(job, cluster, environment);

        Assertions.assertTrue(resolved.enabled());
        Assertions.assertEquals("http://job.example/lineage", resolved.url());
        Assertions.assertNull(resolved.authToken());

        job.put(LineageConfig.ENABLED, false);
        Assertions.assertFalse(LineageConfig.resolve(job, cluster, environment).enabled());
    }

    /** With a token, a job URL or transport that differs from the trusted receiver is rejected. */
    @Test
    void tokenRequiresTheJobReceiverToMatchTheTrustedValues() {
        Map<String, Object> environment = new LinkedHashMap<>();
        environment.put("OPENLINEAGE_AUTH_TOKEN", "cluster-token");
        environment.put("OPENLINEAGE_URL", "http://trusted.example/lineage");
        environment.put("OPENLINEAGE_TRANSPORT", "http");
        Map<String, Object> job = new LinkedHashMap<>();
        job.put(LineageConfig.ENABLED, true);
        job.put(LineageConfig.URL, "http://job.example/lineage");
        job.put(LineageConfig.TRANSPORT, "http");

        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> LineageConfig.resolve(job, Collections.emptyMap(), environment));

        job.put(LineageConfig.URL, "http://trusted.example/lineage");
        LineageConfig resolved = LineageConfig.resolve(job, Collections.emptyMap(), environment);
        Assertions.assertEquals("http://trusted.example/lineage", resolved.url());
        Assertions.assertEquals("http", resolved.transport());
        Assertions.assertEquals("cluster-token", resolved.authToken());
    }

    @Test
    void keepsTheJobRunningWhenTheBackendCannotBeResolved() throws Throwable {
        Map<String, Object> options = new LinkedHashMap<>();
        options.put(LineageConfig.ENABLED, true);
        options.put(LineageConfig.TRANSPORT, "no-such-transport");
        options.put(LineageConfig.URL, "http://127.0.0.1:1");
        LineageConfig broken =
                LineageConfig.resolve(
                        options,
                        Collections.<String, Object>emptyMap(),
                        Collections.<String, Object>emptyMap());

        LineageJobStatusHook hook =
                new LineageJobStatusHook(broken, Collections.singletonList(event()));

        Assertions.assertDoesNotThrow(() -> hook.onFinished(JOB_1));
        awaitEmissions();
        Assertions.assertTrue(RecordingLineageBackend.EVENTS.isEmpty());
    }

    /**
     * A streaming job never reaches a terminal callback while it is healthy, so without this the
     * receiver would see nothing after the start event and eventually treat the run as abandoned.
     */
    @Test
    void emitsHeartbeatsWhileTheJobRunsAndStopsAtTheTerminalEvent() throws Throwable {
        LineageJobStatusHook hook =
                new LineageJobStatusHook(config(null, 30L), Collections.singletonList(event()));

        Thread callback = new Thread(() -> hook.onCanceled(JOB_1));
        callback.setDaemon(true);
        try {
            hook.onCreated(JOB_1);

            for (int i = 0; i < 2; i++) {
                Assertions.assertNotNull(
                        RecordingLineageBackend.EMISSIONS.poll(5, TimeUnit.SECONDS));
            }
            Assertions.assertTrue(
                    RecordingLineageBackend.EVENTS.size() >= 2,
                    "onCreated must start a repeating heartbeat, saw "
                            + RecordingLineageBackend.EVENTS.size());
            for (LineageEvent emitted : RecordingLineageBackend.EVENTS) {
                Assertions.assertEquals(LineageEventType.RUNNING, emitted.eventType());
                Assertions.assertEquals(
                        JOB_1.toString(),
                        emitted.runProperties().get(LineageJobStatusHook.FLINK_JOB_ID_PROPERTY));
            }

            callback.start();
            callback.join(5000);
            Assertions.assertFalse(callback.isAlive(), "the terminal callback must stop");
            awaitEmissions();
            int afterTerminal = RecordingLineageBackend.EVENTS.size();
            Assertions.assertEquals(
                    LineageEventType.ABORT,
                    RecordingLineageBackend.EVENTS.get(afterTerminal - 1).eventType());

            // Several heartbeat intervals: a RUNNING arriving after the terminal event would reopen
            // a
            // run the receiver has already closed.
            RecordingLineageBackend.EMISSIONS.clear();
            Assertions.assertNull(
                    RecordingLineageBackend.EMISSIONS.poll(300, TimeUnit.MILLISECONDS));
            Assertions.assertEquals(
                    afterTerminal,
                    RecordingLineageBackend.EVENTS.size(),
                    "no heartbeat may follow the terminal event");
        } finally {
            if (callback.getState() == Thread.State.NEW) {
                callback.start();
            }
            callback.join(5000);
            awaitEmissions();
            Assertions.assertFalse(callback.isAlive(), "the terminal callback must stop");
        }
    }

    /** A heartbeat interval of zero disables the heartbeat rather than scheduling a busy loop. */
    @Test
    void doesNotScheduleAHeartbeatWhenTheIntervalIsZero() throws Throwable {
        LineageJobStatusHook hook =
                new LineageJobStatusHook(config(null, 0L), Collections.singletonList(event()));

        hook.onCreated(JOB_1);
        awaitEmissions();
        Assertions.assertNull(RecordingLineageBackend.EMISSIONS.poll(150, TimeUnit.MILLISECONDS));

        Assertions.assertTrue(
                RecordingLineageBackend.EVENTS.isEmpty(),
                "a zero interval must not emit heartbeats");
    }

    /**
     * Flink runs the terminal callback inline on the job's own state transition, and one send
     * blocks for a full retry cycle per output dataset. Handing the event to the emitting thread is
     * what keeps an unreachable receiver from stalling the job's transition, and that thread sends
     * one event at a time, so the terminal event still leaves after the RUNNING that was already in
     * flight rather than being overtaken by it.
     */
    @Test
    void handsTheTerminalEventOffInsteadOfWaitingForTheSend() throws Throwable {
        RecordingLineageBackend.HEARTBEAT_ENTERED = new CountDownLatch(1);
        RecordingLineageBackend.HEARTBEAT_RELEASE = new CountDownLatch(1);
        LineageJobStatusHook hook =
                new LineageJobStatusHook(config(null, 20L), Collections.singletonList(event()));

        CountDownLatch release = RecordingLineageBackend.HEARTBEAT_RELEASE;
        CountDownLatch callbackReturned = new CountDownLatch(1);
        Thread callback =
                new Thread(
                        () -> {
                            hook.onCanceled(JOB_1);
                            callbackReturned.countDown();
                        });
        callback.setDaemon(true);
        try {
            hook.onCreated(JOB_1);
            Assertions.assertTrue(
                    RecordingLineageBackend.HEARTBEAT_ENTERED.await(5, TimeUnit.SECONDS),
                    "the heartbeat must have started sending");

            callback.start();
            Assertions.assertTrue(
                    callbackReturned.await(5, TimeUnit.SECONDS),
                    "the terminal callback must not wait for the blocked send");
            Assertions.assertTrue(
                    RecordingLineageBackend.EVENTS.isEmpty(),
                    "nothing can have been sent while the receiver still holds the heartbeat");

            RecordingLineageBackend.HEARTBEAT_RELEASE.countDown();
            awaitEmissions();

            Assertions.assertEquals(
                    LineageEventType.RUNNING, RecordingLineageBackend.EVENTS.get(0).eventType());
            Assertions.assertEquals(
                    LineageEventType.ABORT,
                    RecordingLineageBackend.EVENTS
                            .get(RecordingLineageBackend.EVENTS.size() - 1)
                            .eventType());

            // Heartbeats scheduled while the terminal event was being sent must find the run
            // closed.
            int afterTerminal = RecordingLineageBackend.EVENTS.size();
            RecordingLineageBackend.EMISSIONS.clear();
            Assertions.assertNull(
                    RecordingLineageBackend.EMISSIONS.poll(300, TimeUnit.MILLISECONDS));
            Assertions.assertEquals(
                    afterTerminal,
                    RecordingLineageBackend.EVENTS.size(),
                    "no heartbeat may follow the terminal event");
        } finally {
            release.countDown();
            if (callback.getState() == Thread.State.NEW) {
                callback.start();
            }
            callback.join(5000);
            awaitEmissions();
            Assertions.assertFalse(callback.isAlive(), "the terminal callback must stop");
        }
    }
}
