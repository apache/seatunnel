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

import org.apache.seatunnel.core.starter.seatunnel.SeaTunnelClient;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.concurrent.TimeUnit;

/** Runs the client in its own JVM, because the shutdown hooks only run when a process ends. */
@DisabledOnOs(value = OS.WINDOWS, disabledReason = "Process.destroy() does not send SIGTERM")
public class ClientExecuteCommandShutdownTest {

    private static final String JOB_CONFIG =
            "env { parallelism = 1, job.mode = \"STREAMING\", checkpoint.interval = 1000 }\n"
                    + "source { FakeSource { row.num = 30000, split.num = 300,"
                    + " split.read-interval = 1000, schema { fields { id = int } } } }\n"
                    + "sink { Console { log.print.data = false } }\n";

    // Without the HTTP service the test does not need a free port 8080
    private static final String ENGINE_CONFIG =
            "seatunnel:\n  engine:\n    http:\n      enable-http: false\n";

    @TempDir private Path tempDir;

    @Test
    public void testSigtermInLocalModeCancelsTheJobBeforeTheEngineStops() throws Exception {
        Path config = tempDir.resolve("job.conf");
        Files.write(config, JOB_CONFIG.getBytes(StandardCharsets.UTF_8));
        Path engineConfig = tempDir.resolve("seatunnel.yaml");
        Files.write(engineConfig, ENGINE_CONFIG.getBytes(StandardCharsets.UTF_8));
        Path output = tempDir.resolve("output.log");
        Process client =
                new ProcessBuilder(
                                Paths.get(System.getProperty("java.home"), "bin", "java")
                                        .toString(),
                                "-Xmx512m",
                                "-Dseatunnel.config=" + engineConfig,
                                "-cp",
                                System.getProperty("java.class.path"),
                                SeaTunnelClient.class.getName(),
                                "--config",
                                config.toString(),
                                "-m",
                                "local")
                        .redirectErrorStream(true)
                        .redirectOutput(output.toFile())
                        .start();
        try {
            waitForOutput(client, output, "rows of data have been generated");

            client.destroy();

            Assertions.assertTrue(client.waitFor(30, TimeUnit.SECONDS), () -> read(output));
            String log = read(output);
            Assertions.assertTrue(
                    log.contains("end with state CANCELED due to client shutdown"), log);
            Assertions.assertFalse(log.contains("Cancel job failed."), log);
        } finally {
            client.destroyForcibly();
        }
    }

    private static void waitForOutput(Process client, Path output, String text)
            throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(90);
        while (!read(output).contains(text)) {
            Assertions.assertTrue(
                    client.isAlive() && System.nanoTime() < deadline,
                    () -> "The job did not start:\n" + read(output));
            Thread.sleep(200);
        }
    }

    private static String read(Path file) {
        try {
            return new String(Files.readAllBytes(file), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }
}
