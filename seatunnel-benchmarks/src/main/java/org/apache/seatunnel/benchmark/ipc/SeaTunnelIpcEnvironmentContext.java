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

package org.apache.seatunnel.benchmark.ipc;

import org.apache.seatunnel.engine.ipc.IpcSettings;

import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Paths;
import java.util.concurrent.TimeUnit;

/**
 * Owns one peer JVM per JMH thread and trial. The peer shares the worker's Java executable and
 * classpath. Only framed bytes travel over the two pipes, so diagnostics must stay on stderr.
 *
 * <p>{@link IpcBenchmarkFixture} borrows the pipes for its channel and closes them before this
 * environment checks the exit status. Process startup and shutdown stay outside measured time.
 */
@State(Scope.Thread)
public class SeaTunnelIpcEnvironmentContext {

    private static final int EXIT_TIMEOUT_SECONDS = 5;

    @Param({"64"})
    private int segmentKiB;

    private IpcSettings settings;
    private Process peer;

    /** Validate the segment size locally before launching the peer with the same frame boundary. */
    @Setup(Level.Trial)
    public void setUp() throws IOException {
        settings = IpcBenchmarkPeer.settings(Math.multiplyExact(segmentKiB, 1024));
        String java = Paths.get(System.getProperty("java.home"), "bin", "java").toString();
        peer =
                new ProcessBuilder(
                                java,
                                "-cp",
                                System.getProperty("java.class.path"),
                                IpcBenchmarkPeer.class.getName(),
                                Integer.toString(settings.segmentBytes))
                        .redirectError(ProcessBuilder.Redirect.INHERIT)
                        .start();
    }

    IpcSettings settings() {
        return settings;
    }

    InputStream fromPeer() {
        return peer.getInputStream();
    }

    OutputStream toPeer() {
        return peer.getOutputStream();
    }

    /** A failed fixture setup can skip JMH teardown. Stop the peer before rethrowing the cause. */
    void abort() {
        if (peer != null) {
            peer.destroyForcibly();
            peer = null;
        }
    }

    /** The peer should exit on EOF. A forced exit invalidates the trial. */
    @TearDown(Level.Trial)
    public void tearDown() throws IOException, InterruptedException {
        if (peer == null) {
            return;
        }
        try {
            if (!peer.waitFor(EXIT_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                throw new IOException("IPC benchmark peer did not exit after the channel closed");
            }
            if (peer.exitValue() != 0) {
                throw new IOException("IPC benchmark peer exited with status " + peer.exitValue());
            }
        } finally {
            if (peer.isAlive()) {
                abort();
            }
            peer = null;
        }
    }
}
