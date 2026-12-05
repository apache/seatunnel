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

package org.apache.seatunnel.engine.e2e.console;

import org.apache.seatunnel.engine.e2e.SeaTunnelEngineContainer;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.Container;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.utility.MountableFile;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.apache.seatunnel.e2e.common.util.ContainerUtil.PROJECT_ROOT_PATH;
import static org.apache.seatunnel.e2e.common.util.ContainerUtil.copyConnectorJarToContainer;

/**
 * Runs a job on workers the engine launches for that job.
 *
 * <p>The packaged distribution starts on the quorum control plane in {@code dedicated} mode, so the
 * resident worker is an agent with no slots. Submitting a streaming job must therefore launch child
 * JVMs, run every task on them, and reclaim both the processes and their logs when the job stops.
 */
public class FakeSourceToConsoleDedicatedIT extends SeaTunnelEngineContainer {

    private static final String JOB_ID = "424242424242";
    private static final String TOO_LARGE_JOB_ID = "424242424243";
    private static final String JOB_CONFIG =
            SEATUNNEL_HOME + "config/stream_fake_to_console_dedicated.conf";
    private static final String TOO_LARGE_JOB_CONFIG =
            SEATUNNEL_HOME + "config/stream_fake_to_console_too_large.conf";
    private static final String DEDICATED_LOG_ROOT = SEATUNNEL_HOME + "logs/dedicated-worker";
    private static final String SERVER_MAIN =
            "org.apache.seatunnel.core.starter.seatunnel.SeaTunnelServer";

    private Path dedicatedConfig;

    /** The quorum control plane has no Hazelcast, so the thread map endpoint does not exist. */
    @Override
    protected boolean hasHazelcastRestThreadMap() {
        return false;
    }

    @Override
    protected void executeExtraCommands(GenericContainer<?> container)
            throws IOException, InterruptedException {
        Path template =
                Paths.get(
                        PROJECT_ROOT_PATH,
                        "seatunnel-e2e/seatunnel-engine-e2e/connector-console-seatunnel-e2e"
                                + "/src/test/resources/dedicated-seatunnel.yaml");
        dedicatedConfig = Files.createTempFile("seatunnel-dedicated-", ".yaml");
        Files.copy(template, dedicatedConfig, StandardCopyOption.REPLACE_EXISTING);
        container.withCopyFileToContainer(
                MountableFile.forHostPath(dedicatedConfig),
                Paths.get(SEATUNNEL_HOME, "config", "seatunnel.yaml").toString());
        container.withCopyFileToContainer(
                MountableFile.forHostPath(
                        Paths.get(
                                PROJECT_ROOT_PATH,
                                "seatunnel-e2e/seatunnel-engine-e2e"
                                        + "/connector-console-seatunnel-e2e/src/test/resources/"
                                        + "stream_fake_to_console_dedicated.conf")),
                Paths.get(SEATUNNEL_HOME, "config", "stream_fake_to_console_dedicated.conf")
                        .toString());
        container.withCopyFileToContainer(
                MountableFile.forHostPath(
                        Paths.get(
                                PROJECT_ROOT_PATH,
                                "seatunnel-e2e/seatunnel-engine-e2e"
                                        + "/connector-console-seatunnel-e2e/src/test/resources/"
                                        + "stream_fake_to_console_too_large.conf")),
                Paths.get(SEATUNNEL_HOME, "config", "stream_fake_to_console_too_large.conf")
                        .toString());
        super.executeExtraCommands(container);
    }

    @Override
    @AfterAll
    public void tearDown() throws Exception {
        super.tearDown();
        if (dedicatedConfig != null) {
            Files.deleteIfExists(dedicatedConfig);
        }
    }

    @Test
    public void testJobRunsOnItsOwnWorkersAndTheyAreReclaimed() throws Exception {
        int serverProcessesBefore = seaTunnelServerProcesses();
        copyConnectorJarToContainer(
                server,
                "/stream_fake_to_console_dedicated.conf",
                getConnectorModulePath(),
                getConnectorNamePrefix(),
                getConnectorType(),
                SEATUNNEL_HOME);

        Container.ExecResult submit =
                executeBaseCommand(
                        new String[] {"--config", JOB_CONFIG, "--async", "--set-job-id", JOB_ID});
        Assertions.assertEquals(0, submit.getExitCode(), submit.getStderr());

        try {
            awaitJobStatus("RUNNING");
            int workers = awaitPreparedWorkerCount();
            Assertions.assertEquals(
                    2,
                    workers,
                    "Three slots with two slots per worker need exactly two dedicated workers");

            Awaitility.await()
                    .atMost(120, TimeUnit.SECONDS)
                    .pollInterval(1, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertTrue(
                                            seaTunnelServerProcesses()
                                                    >= serverProcessesBefore + workers,
                                            "Child workers are not running: expected at least "
                                                    + (serverProcessesBefore + workers)
                                                    + " server processes"));
            Awaitility.await()
                    .atMost(120, TimeUnit.SECONDS)
                    .pollInterval(1, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            workers,
                                            dedicatedLogDirectories(),
                                            "Every running child worker must own a log directory"));
        } finally {
            try {
                stopJob(JOB_ID);
            } catch (Exception stopFailure) {
                // The job may already have failed; the assertions above carry the real outcome.
            }
        }

        Awaitility.await()
                .atMost(120, TimeUnit.SECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertNotEquals(
                                        "RUNNING", getJobStatus(JOB_ID), "Job did not stop"));
        Awaitility.await()
                .atMost(120, TimeUnit.SECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertEquals(
                                    serverProcessesBefore,
                                    seaTunnelServerProcesses(),
                                    "Dedicated worker processes were not reclaimed");
                            Assertions.assertEquals(
                                    0,
                                    dedicatedLogDirectories(),
                                    "Dedicated worker logs were not reclaimed");
                        });
    }

    @Test
    public void testJobThatCannotFitAnyHostFailsWithoutLaunchingWorkers() throws Exception {
        int serverProcessesBefore = seaTunnelServerProcesses();
        copyConnectorJarToContainer(
                server,
                "/stream_fake_to_console_too_large.conf",
                getConnectorModulePath(),
                getConnectorNamePrefix(),
                getConnectorType(),
                SEATUNNEL_HOME);

        Container.ExecResult submit =
                executeBaseCommand(
                        new String[] {
                            "--config",
                            TOO_LARGE_JOB_CONFIG,
                            "--async",
                            "--set-job-id",
                            TOO_LARGE_JOB_ID
                        });
        Assertions.assertEquals(0, submit.getExitCode(), submit.getStderr());

        Awaitility.await()
                .atMost(120, TimeUnit.SECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            String status = getJobStatus(TOO_LARGE_JOB_ID);
                            if ("RUNNING".equals(status)) {
                                throw new AssertionError(
                                        "A job larger than every host must not run\n"
                                                + tail(server.getLogs(), 20_000));
                            }
                            Assertions.assertEquals("FAILED", status, "Unexpected job status");
                        });

        Assertions.assertEquals(
                serverProcessesBefore,
                seaTunnelServerProcesses(),
                "A rejected job must not leave a child process behind");
        Assertions.assertEquals(
                0,
                dedicatedLogDirectories(TOO_LARGE_JOB_ID),
                "A rejected job must not leave a log directory behind");
    }

    private void awaitJobStatus(String expected) {
        Awaitility.await()
                .atMost(120, TimeUnit.SECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .ignoreExceptions()
                .untilAsserted(
                        () -> {
                            String status = getJobStatus(JOB_ID);
                            if ("FAILED".equals(status)) {
                                throw new AssertionError(
                                        "Job failed before reaching "
                                                + expected
                                                + "\n"
                                                + childWorkerLogs()
                                                + "\n--- server log tail ---\n"
                                                + tail(server.getLogs(), 20_000));
                            }
                            Assertions.assertEquals(expected, status, "Unexpected job status");
                        });
    }

    private String childWorkerLogs() {
        try {
            Container.ExecResult result =
                    server.execInContainer(
                            "sh",
                            "-c",
                            "for f in $(find "
                                    + DEDICATED_LOG_ROOT
                                    + " -type f -name '*.log' 2>/dev/null); do echo \"=== $f\"; "
                                    + "tail -80 \"$f\"; done");
            return "--- dedicated child logs ---\n" + result.getStdout() + result.getStderr();
        } catch (Exception e) {
            return "--- dedicated child logs unavailable: " + e.getMessage() + " ---";
        }
    }

    private static String tail(String text, int limit) {
        if (text == null) {
            return "";
        }
        return text.length() <= limit ? text : text.substring(text.length() - limit);
    }

    private int awaitPreparedWorkerCount() {
        Pattern pattern =
                Pattern.compile("Prepared (\\d+) dedicated worker\\(s\\) for job " + JOB_ID);
        AtomicInteger workers = new AtomicInteger(-1);
        Awaitility.await()
                .atMost(120, TimeUnit.SECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            Matcher matcher = pattern.matcher(server.getLogs());
                            Assertions.assertTrue(
                                    matcher.find(),
                                    "The coordinator has not prepared dedicated workers yet");
                            workers.set(Integer.parseInt(matcher.group(1)));
                        });
        return workers.get();
    }

    /** Counts the JVMs running the engine entry point in the container. */
    private int seaTunnelServerProcesses() throws IOException, InterruptedException {
        Container.ExecResult result =
                server.execInContainer(
                        "sh",
                        "-c",
                        "grep -alF '" + SERVER_MAIN + "' /proc/[0-9]*/cmdline 2>/dev/null | wc -l");
        Assertions.assertEquals(0, result.getExitCode(), result.getStderr());
        return Integer.parseInt(result.getStdout().trim());
    }

    private int dedicatedLogDirectories() throws IOException, InterruptedException {
        return dedicatedLogDirectories(JOB_ID);
    }

    private int dedicatedLogDirectories(String jobId) throws IOException, InterruptedException {
        Container.ExecResult result =
                server.execInContainer(
                        "sh",
                        "-c",
                        "find "
                                + DEDICATED_LOG_ROOT
                                + "/"
                                + jobId
                                + " -mindepth 1 -maxdepth 1 -type d 2>/dev/null | wc -l");
        Assertions.assertEquals(0, result.getExitCode(), result.getStderr());
        return Integer.parseInt(result.getStdout().trim());
    }
}
