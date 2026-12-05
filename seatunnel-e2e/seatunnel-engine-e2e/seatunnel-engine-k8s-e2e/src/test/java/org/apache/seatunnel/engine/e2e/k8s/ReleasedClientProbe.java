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

package org.apache.seatunnel.engine.e2e.k8s;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Launches a fresh JVM with the published 3.1.0 binary and no reactor classes. */
final class ReleasedClientProbe {
    private ReleasedClientProbe() {}

    static void assertStatus(Path directory, String cluster, int port, long job, String status)
            throws Exception {
        invoke(directory, cluster, port, job, "status", status);
    }

    static void invoke(
            Path directory, String cluster, int port, long job, String operation, String status)
            throws Exception {
        Path jar = Path.of("target/released-client/seatunnel-starter-3.1.0.jar").toAbsolutePath();
        assertTrue(Files.isRegularFile(jar), "Missing released 3.1.0 starter");
        Path probe =
                Path.of(
                        ReleasedClientProbe.class
                                .getResource("/released-client/ReleasedClient.java")
                                .toURI());
        Path log = directory.resolve("released-client.log");
        Process process =
                new ProcessBuilder(
                                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                                "-XX:ActiveProcessorCount=2",
                                "-cp",
                                jar.toString(),
                                probe.toString(),
                                cluster,
                                "127.0.0.1:" + port,
                                Long.toString(job),
                                operation,
                                status)
                        .redirectErrorStream(true)
                        .redirectOutput(log.toFile())
                        .start();
        try {
            assertTrue(process.waitFor(90, TimeUnit.SECONDS), "3.1.0 client did not exit");
            assertEquals(0, process.exitValue(), Files.readString(log));
        } finally {
            process.destroyForcibly();
        }
    }
}
