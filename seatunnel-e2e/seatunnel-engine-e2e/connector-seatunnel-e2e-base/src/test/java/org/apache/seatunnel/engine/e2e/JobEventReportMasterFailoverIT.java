/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file distributed with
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
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.restassured.path.json.JsonPath;
import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/**
 * E2E guard for the Zeta job-event HTTP reporting contract across a master switch.
 *
 * <p><b>The contract.</b> When a member is configured with {@code event-report-http}, the ACTIVE
 * master's coordinator builds a fresh event processor on every activation ({@code
 * CoordinatorService#initCoordinatorService -> createJobEventProcessor}): the {@code
 * zeta-job-event} ringbuffer is registered on that member and a {@code JobEventHttpReportHandler}
 * starts POSTing batches of events to the configured endpoint every {@code REPORT_INTERVAL}
 * seconds. Task-side listeners stamp every event with the job id ({@code JobEventListener}) and
 * hand it to the member's {@code EventService}, which forwards it to the master with {@code
 * JobEventReportOperation}. So the reporting pipeline is owned by the master generation, not by the
 * cluster: when the master that built the pipeline dies, the surviving member must rebuild it
 * during its own activation, and events emitted afterwards - by the tasks of a job restored from
 * its checkpoint and by jobs submitted to the new master - must still reach the endpoint, labelled
 * with the right job id. An external monitor connected to that endpoint must not go silently dark
 * across a failover.
 *
 * <p><b>Why this is a boundary with real regression risk.</b> Every link of the chain is rebuilt
 * per master generation and breaks silently if the rebuild regresses: if the activation path stops
 * constructing the processor (for example the {@code addRingBufferConfig} call on the live
 * Hazelcast instance of the surviving member, or the constructor of the HTTP handler, starts
 * throwing), the operations still route events into a processor that never reports them - the job
 * still restores, the cluster still serves status queries, and only the external event stream goes
 * dark. The forwarding leg has the same property: a worker that keeps sending to a dead master
 * discards its batch after two retries, so events of the restored tasks only survive if the new
 * master is already serving them. Nothing in the engine observes the endpoint, so no status- or
 * checkpoint-oriented assertion notices this regression.
 *
 * <p><b>Why the existing coverage does not reach it.</b> {@code
 * FakeSourceToConsoleWithEventReportIT} runs a single-node container and one happy-path batch job:
 * no master switch, no restore, and it only compares event-type totals, never the job-id labelling
 * of the events nor the generation that reported them. {@code HttpReportPackagingIT} only checks
 * that the okhttp classes are shaded into the packaged engine jar. The unit test {@code
 * JobEventHttpReportHandlerTest} exercises the handler in isolation against a standalone Hazelcast
 * instance and a mock web server - report, retry, redirect and close semantics - but never the
 * coordinator re-creation on master activation, and never the worker-to-master forwarding that
 * feeds the ringbuffer. No failover E2E of the engine configures {@code event-report-http} at all,
 * so the activation of the reporter on a surviving member has never been executed by any test. The
 * in-process engine E2E module could not even reach the contract before this change: its test
 * classpath carried no okhttp3, so enabling {@code event-report-http} failed the first activation
 * with a {@code NoClassDefFoundError} that the master-activation poll swallowed silently (#14002).
 * The module now declares okhttp at test scope, which is what makes the real reporter bytecode
 * loadable in the unshaded in-process harness.
 *
 * <p><b>The scenario.</b> A local HTTP collector receives everything the cluster reports. The
 * cluster starts with one member, which therefore is the master, and a streaming {@code FakeSource
 * -> Console} job (parallelism 2, checkpoint every second) is submitted to it, so the initial
 * lifecycle events are reported by the first generation and arrive labelled with the job's id. The
 * second member joins while the job runs. The master is then shut down: the surviving member must
 * elect itself, restore the job from its checkpoint, rebuild the event processor, and the reader
 * and enumerator opens of the RESTORED tasks must arrive at the collector after the failover. A
 * second, finite batch job is then submitted to the new master: its complete lifecycle event set -
 * the opens of the enumerator and of both readers plus the closes of the readers, the enumerator
 * and both writers of the FINISHED job - must be reported with exact totals, which also pins the
 * job-id labelling of every event the collector ever saw. The streaming job is finally cancelled
 * and must reach the terminal CANCELED state.
 */
@Slf4j
public class JobEventReportMasterFailoverIT {

    private static final String STREAM_CONF =
            "event-report/stream_fake_to_console_event_report.conf";

    private static final String BATCH_CONF = "event-report/batch_fake_to_console_event_report.conf";

    private static final String STREAM_JOB_NAME = "JobEventReportMasterFailoverIT_stream";

    private static final String BATCH_JOB_NAME = "JobEventReportMasterFailoverIT_batch";

    /**
     * Fixed slots per member: the surviving member alone must host the restored streaming job and
     * the batch job submitted after the failover at the same time.
     */
    private static final int MEMBER_SLOT_NUM = 8;

    /** One enumerator task group plus two chained reader/writer task groups. */
    private static final int READER_PARALLELISM = 2;

    private static final long CLUSTER_FORMATION_TIMEOUT_SECONDS = 60;
    private static final long JOB_RUNNING_TIMEOUT_SECONDS = 180;
    private static final long CHECKPOINT_TIMEOUT_SECONDS = 180;
    private static final long EVENT_DELIVERY_TIMEOUT_SECONDS = 180;
    private static final long FAILOVER_RESTORE_TIMEOUT_SECONDS = 240;
    private static final long TERMINAL_TIMEOUT_SECONDS = 180;

    private EventReportCollector eventCollector;
    private HazelcastInstanceImpl node1;
    private HazelcastInstanceImpl node2;
    private SeaTunnelClient engineClient;
    private ClientJobProxy streamJobProxy;
    private SeaTunnelConfig node1Config;
    private SeaTunnelConfig node2Config;

    @BeforeEach
    public void setUp() throws Exception {
        String testClusterName = TestUtils.getClusterName(getClass().getSimpleName());
        eventCollector = new EventReportCollector();

        node1Config = ConfigProvider.locateAndGetSeaTunnelConfig();
        node1Config.getHazelcastConfig().setClusterName(testClusterName);
        node1Config.getEngineConfig().getHttpConfig().setEnabled(false);
        node1Config.getEngineConfig().getSlotServiceConfig().setDynamicSlot(false);
        node1Config.getEngineConfig().getSlotServiceConfig().setSlotNum(MEMBER_SLOT_NUM);
        node1Config.getEngineConfig().setEventReportHttpApi(eventCollector.endpoint());
        node1 = SeaTunnelServerStarter.createHazelcastInstance(node1Config);

        // The job is submitted while node1 is the only member, so node1 is the active master and
        // the first generation of the event reporting pipeline is owned by it. This pins the
        // precondition the failover phase relies on: the reporter that dies is the one the
        // initial events were reported through.
        HazelcastInstanceImpl finalNode1 = node1;
        Awaitility.await()
                .atMost(CLUSTER_FORMATION_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertTrue(
                                        seaTunnelServer(finalNode1).isCoordinatorActive(),
                                        "The first member must be the active master while it is "
                                                + "the only member of the cluster"));

        Common.setDeployMode(DeployMode.CLIENT);
        ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
        clientConfig.setClusterName(testClusterName);
        engineClient = new SeaTunnelClient(clientConfig);

        JobConfig jobConfig = new JobConfig();
        jobConfig.setName(STREAM_JOB_NAME);
        streamJobProxy =
                engineClient
                        .createExecutionContext(
                                TestUtils.getResource(STREAM_CONF), jobConfig, node1Config)
                        .execute();
        awaitJobStatus(streamJobProxy, JobStatus.RUNNING);
        awaitPersistedCheckpoint(streamJobProxy.getJobId());

        node2Config = ConfigProvider.locateAndGetSeaTunnelConfig();
        node2Config.getHazelcastConfig().setClusterName(testClusterName);
        node2Config.getEngineConfig().getHttpConfig().setEnabled(false);
        node2Config.getEngineConfig().getSlotServiceConfig().setDynamicSlot(false);
        node2Config.getEngineConfig().getSlotServiceConfig().setSlotNum(MEMBER_SLOT_NUM);
        node2Config.getEngineConfig().setEventReportHttpApi(eventCollector.endpoint());
        node2 = SeaTunnelServerStarter.createHazelcastInstance(node2Config);

        Awaitility.await()
                .atMost(CLUSTER_FORMATION_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        2, finalNode1.getCluster().getMembers().size()));
    }

    @AfterEach
    public void tearDown() {
        if (engineClient != null) {
            try {
                engineClient.close();
            } catch (Exception e) {
                log.warn("Failed to close the engine client", e);
            }
        }
        shutdownQuietly(node2);
        shutdownQuietly(node1);
        if (eventCollector != null) {
            eventCollector.close();
        }
    }

    @Test
    public void testJobEventsKeepFlowingAfterTheReportingMasterDies() throws Exception {
        String streamJobId = String.valueOf(streamJobProxy.getJobId());

        // Phase 1: the first generation reports the lifecycle of the running job. No restore has
        // happened yet, so the initial deployment of the two readers and one enumerator is the
        // minimum event set of the streaming job so far. The streaming fixture allows task
        // retries, so a spontaneous failure-and-restore inside this healthy window can re-open
        // the readers before the failover and push the counts past the deployment totals; the
        // exact-duplicate detection stays pinned by the batch totals of phase 3.
        awaitEventCount(streamJobId, "LIFECYCLE_READER_OPEN", READER_PARALLELISM, true);
        awaitEventCount(streamJobId, "LIFECYCLE_ENUMERATOR_OPEN", 1, true);

        // Phase 2: the master that owns the reporting pipeline is shut down. The surviving member
        // must elect itself, restore the job from its checkpoint, and rebuild the event processor
        // of its own activation. The status polls of the failover window can fail transiently
        // before the client reconnects to the new master, so they are tolerated.
        long failoverTimeMillis = System.currentTimeMillis();
        node1.shutdown();
        node1 = null;

        HazelcastInstanceImpl finalNode2 = node2;
        Awaitility.await()
                .atMost(CLUSTER_FORMATION_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        1, finalNode2.getCluster().getMembers().size()));
        Awaitility.await()
                .atMost(FAILOVER_RESTORE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        JobStatus.RUNNING,
                                        jobStatusQuietly(streamJobProxy),
                                        "The streaming job must run again on the surviving "
                                                + "member"));

        // The restored tasks re-open the enumerator and both readers, and those events must
        // reach the collector after the failover, reported by the new generation. A regression
        // that stops rebuilding the processor on activation goes dark exactly here: the job would
        // still be RUNNING while no event of the restored job ever arrives.
        Awaitility.await()
                .atMost(EVENT_DELIVERY_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertTrue(
                                    eventCollector.countSince(
                                                    "LIFECYCLE_READER_OPEN",
                                                    streamJobId,
                                                    failoverTimeMillis)
                                            >= 1,
                                    "No READER_OPEN of the restored job arrived after the "
                                            + "master switch, received: "
                                            + eventCollector.describe());
                            Assertions.assertTrue(
                                    eventCollector.countSince(
                                                    "LIFECYCLE_ENUMERATOR_OPEN",
                                                    streamJobId,
                                                    failoverTimeMillis)
                                            >= 1,
                                    "No ENUMERATOR_OPEN of the restored job arrived after the "
                                            + "master switch, received: "
                                            + eventCollector.describe());
                        });

        // Phase 3: a finite batch job submitted to the new master must have its complete
        // lifecycle reported with exact totals by the new generation: the opens of the enumerator
        // and of both readers, then the closes of both readers, the enumerator and both writers
        // of the FINISHED job.
        JobConfig batchJobConfig = new JobConfig();
        batchJobConfig.setName(BATCH_JOB_NAME);
        ClientJobProxy batchJobProxy =
                engineClient
                        .createExecutionContext(
                                TestUtils.getResource(BATCH_CONF), batchJobConfig, node2Config)
                        .execute();
        String batchJobId = String.valueOf(batchJobProxy.getJobId());

        Awaitility.await()
                .atMost(TERMINAL_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        JobStatus.FINISHED,
                                        jobStatusQuietly(batchJobProxy),
                                        "The batch job submitted after the master switch must "
                                                + "finish"));

        awaitEventCount(batchJobId, "LIFECYCLE_ENUMERATOR_OPEN", 1);
        awaitEventCount(batchJobId, "LIFECYCLE_READER_OPEN", READER_PARALLELISM);
        awaitEventCount(batchJobId, "LIFECYCLE_READER_CLOSE", READER_PARALLELISM);
        awaitEventCount(batchJobId, "LIFECYCLE_ENUMERATOR_CLOSE", 1);
        awaitEventCount(batchJobId, "LIFECYCLE_WRITER_CLOSE", READER_PARALLELISM);

        // Phase 4: the streaming job is cancelled and must reach the terminal CANCELED state, so
        // the reporting pipeline of the new master does not hold the job in a non-terminal state.
        streamJobProxy.cancelJob();
        Awaitility.await()
                .atMost(TERMINAL_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        JobStatus.CANCELED,
                                        jobStatusQuietly(streamJobProxy),
                                        "The streaming job must reach the terminal CANCELED "
                                                + "state"));

        // Contract sweep: every event ever reported - before and after the failover - carries the
        // id of one of the two jobs, so the job labelling of the pipeline held across the
        // generation change.
        eventCollector.assertContract(new HashSet<>(Arrays.asList(streamJobId, batchJobId)));
    }

    /**
     * Awaits that the collector has received exactly {@code expected} events of one type for one
     * job, so a regression that duplicates or drops events fails instead of hanging silently.
     */
    private void awaitEventCount(String jobId, String eventType, int expected) {
        awaitEventCount(jobId, eventType, expected, false);
    }

    /**
     * Awaits the exact or at-least count of one event type for one job. The at-least form is for a
     * running streaming job whose task restore can legitimately re-open readers beyond the initial
     * deployment; the exact form stays for the deterministic totals of a finished batch job, where
     * it also guards against duplicated events.
     */
    private void awaitEventCount(String jobId, String eventType, int expected, boolean atLeast) {
        Awaitility.await()
                .atMost(EVENT_DELIVERY_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            long count = eventCollector.count(eventType, jobId);
                            if (atLeast) {
                                Assertions.assertTrue(
                                        count >= expected,
                                        "Expected at least "
                                                + expected
                                                + " "
                                                + eventType
                                                + " events for job "
                                                + jobId
                                                + ", received: "
                                                + eventCollector.describe());
                            } else {
                                Assertions.assertEquals(
                                        expected,
                                        count,
                                        "Expected "
                                                + expected
                                                + " "
                                                + eventType
                                                + " events for job "
                                                + jobId
                                                + ", received: "
                                                + eventCollector.describe());
                            }
                        });
    }

    /**
     * Waits until the job has persisted at least one checkpoint, so the master failover restores
     * it.
     */
    private void awaitPersistedCheckpoint(long jobId) {
        Awaitility.await()
                .atMost(CHECKPOINT_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertFalse(
                                        engineClient
                                                .createJobClient()
                                                .getCheckpointData(jobId, RestoreMode.CHECKPOINT)
                                                .isEmpty(),
                                        "The streaming job has not persisted any checkpoint "
                                                + "yet"));
    }

    private void awaitJobStatus(ClientJobProxy jobProxy, JobStatus expected) {
        Awaitility.await()
                .atMost(JOB_RUNNING_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expected,
                                        jobStatusQuietly(jobProxy),
                                        "The job did not reach " + expected));
    }

    /**
     * Reads the job status through the client, tolerating the transient client errors of the
     * failover window, where requests may fail before the client reconnects to the new master.
     */
    private JobStatus jobStatusQuietly(ClientJobProxy jobProxy) {
        try {
            return jobProxy.getJobStatus();
        } catch (Exception e) {
            log.debug("Job status poll failed during the failover window: {}", e.getMessage());
            return JobStatus.UNKNOWABLE;
        }
    }

    private static SeaTunnelServer seaTunnelServer(HazelcastInstanceImpl node) {
        return (SeaTunnelServer) node.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
    }

    private static void shutdownQuietly(HazelcastInstanceImpl node) {
        if (node != null) {
            try {
                node.shutdown();
            } catch (Exception e) {
                log.warn("Failed to shut down a cluster member", e);
            }
        }
    }

    /** A local HTTP endpoint that records every job-event batch the engine reports to it. */
    private static final class EventReportCollector implements AutoCloseable {

        private static final String CONTEXT = "/events";

        private final HttpServer server;
        private final ExecutorService serverExecutor;
        private final List<ReceivedEvent> received = new CopyOnWriteArrayList<>();
        private final List<String> malformedBatches = new CopyOnWriteArrayList<>();

        EventReportCollector() throws IOException {
            serverExecutor =
                    Executors.newFixedThreadPool(
                            2,
                            runnable -> {
                                Thread thread = new Thread(runnable, "job-event-collector");
                                thread.setDaemon(true);
                                return thread;
                            });
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.createContext(CONTEXT, this::handleBatch);
            server.setExecutor(serverExecutor);
            server.start();
        }

        /** The endpoint every member is configured with as {@code event-report-http}. */
        String endpoint() {
            return "http://127.0.0.1:" + server.getAddress().getPort() + CONTEXT;
        }

        private void handleBatch(HttpExchange exchange) throws IOException {
            try {
                String body =
                        new String(
                                exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(200, -1);
                recordBatch(body);
            } catch (Exception e) {
                log.warn("Failed to handle a job event batch", e);
                malformedBatches.add(String.valueOf(e));
                exchange.sendResponseHeaders(500, -1);
            } finally {
                exchange.close();
            }
        }

        private void recordBatch(String body) {
            long receivedAtMillis = System.currentTimeMillis();
            List<Map<String, Object>> events = JsonPath.from(body).getList("$");
            for (Map<String, Object> event : events) {
                received.add(
                        new ReceivedEvent(
                                receivedAtMillis,
                                (String) event.get("jobId"),
                                String.valueOf(event.get("eventType"))));
            }
        }

        /** How many events of one type the collector has seen for one job. */
        long count(String eventType, String jobId) {
            return received.stream()
                    .filter(
                            event ->
                                    Objects.equals(event.jobId, jobId)
                                            && Objects.equals(event.eventType, eventType))
                    .count();
        }

        /** How many events of one type for one job arrived at or after a point in time. */
        long countSince(String eventType, String jobId, long sinceMillis) {
            return received.stream()
                    .filter(
                            event ->
                                    Objects.equals(event.jobId, jobId)
                                            && Objects.equals(event.eventType, eventType)
                                            && event.receivedAtMillis >= sinceMillis)
                    .count();
        }

        /**
         * Asserts the labelling contract of the whole run: no malformed batch was answered, and
         * every received event carries a non-null job id from the known set and a non-null event
         * type.
         */
        void assertContract(Set<String> knownJobIds) {
            Assertions.assertTrue(
                    malformedBatches.isEmpty(),
                    "Batches the collector could not parse: " + malformedBatches);
            for (ReceivedEvent event : received) {
                Assertions.assertNotNull(event.jobId, "Event without a job id: " + event);
                Assertions.assertTrue(
                        knownJobIds.contains(event.jobId),
                        "Event reported for an unknown job: " + event);
                Assertions.assertNotNull(event.eventType, "Event without a type: " + event);
            }
        }

        /** A diagnostic view of everything received, for the messages of failed assertions. */
        String describe() {
            Map<String, Long> counts =
                    received.stream()
                            .collect(
                                    Collectors.groupingBy(
                                            event -> event.jobId + "/" + event.eventType,
                                            Collectors.counting()));
            return counts
                    + " (malformed batches: "
                    + malformedBatches.size()
                    + ", total: "
                    + received.size()
                    + ")";
        }

        @Override
        public void close() {
            server.stop(1);
            serverExecutor.shutdownNow();
        }
    }

    /** One reported event: when it arrived, and the job id and type it carries. */
    private static final class ReceivedEvent {

        private final long receivedAtMillis;
        private final String jobId;
        private final String eventType;

        private ReceivedEvent(long receivedAtMillis, String jobId, String eventType) {
            this.receivedAtMillis = receivedAtMillis;
            this.jobId = jobId;
            this.eventType = eventType;
        }

        @Override
        public String toString() {
            return "ReceivedEvent{"
                    + "receivedAtMillis="
                    + receivedAtMillis
                    + ", jobId='"
                    + jobId
                    + '\''
                    + ", eventType='"
                    + eventType
                    + '\''
                    + '}';
        }
    }
}
