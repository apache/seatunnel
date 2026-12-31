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

package org.apache.seatunnel.resource.process.ipc.transport;

import org.apache.seatunnel.common.utils.function.SupplierWithException;

import lombok.extern.slf4j.Slf4j;

import java.io.BufferedOutputStream;
import java.io.Closeable;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.charset.Charset;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Bootstraps a child-to-parent stream that cannot be corrupted by JVM logs or connector output.
 *
 * <p>On Unix the launcher duplicates stdout to descriptor 3 before redirecting logs. Windows uses
 * an authenticated loopback stream. The parent sends the bootstrap data over inherited stdin before
 * writing task settings.
 */
@Slf4j
public final class JobProcessReplies {
    private static final boolean WINDOWS = File.separatorChar == '\\';
    // The parent and child can have different java.net.preferIPv6Addresses settings.
    private static final String LOOPBACK = "127.0.0.1";
    private static final int TIMEOUT_MS = 60_000;
    private static final int TOKEN_BYTES = 32;

    // Only remember files created by this launcher. A job JVM can outlive the worker, so
    // remove its classpath as soon as it reaches main(), keeping onExit as a startup fallback.
    private static final Map<Process, Path> ARGUMENT_FILES = new ConcurrentHashMap<>();

    private JobProcessReplies() {}

    /**
     * Starts the dedicated JVM with a reply stream separate from ordinary process output.
     *
     * @param builder configured Java command owned by this launch
     * @return newly started operating-system process
     * @throws IOException if the command or classpath file cannot be prepared
     */
    public static Process start(ProcessBuilder builder) throws IOException {
        if (WINDOWS) {
            builder.redirectOutput(ProcessBuilder.Redirect.INHERIT);
            return startWindows(builder);
        }
        // Preserve a dedicated reply pipe before the JVM can write startup logs to stdout.
        builder.command()
                .addAll(0, List.of("/bin/sh", "-ec", "exec \"$@\" 3>&1 1>&2", "seatunnel-job"));
        return builder.start();
    }

    /**
     * Moves the short-lived launcher into a delegated cgroup before exec. The path is passed as a
     * positional argument so it is never evaluated as shell code.
     */
    public static Process start(ProcessBuilder builder, Path leaf) throws IOException {
        if (WINDOWS) {
            throw new IOException("Delegated cgroups require Linux");
        }
        builder.command()
                .addAll(
                        0,
                        List.of(
                                "/bin/sh",
                                "-ec",
                                "echo $$ > \"$1/cgroup.procs\" || exit 125; shift; exec \"$@\" 3>&1 1>&2",
                                "seatunnel-job",
                                leaf.toString()));
        return builder.start();
    }

    /** Keep a long expanded driver/connector class path below the Windows command line limit. */
    private static Process startWindows(ProcessBuilder builder) throws IOException {
        List<String> command = builder.command();
        if (String.join(" ", command).length() < 30_000) {
            return builder.start();
        }
        int index = command.indexOf("-cp") + 1;
        if (index == 0 || index >= command.size()) {
            throw new IOException("Missing job JVM class path");
        }
        Path args = Files.createTempFile("seatunnel-job-classpath-", ".args");
        try {
            // The native launcher, not the JVM's file.encoding, reads this single quoted value.
            Charset encoding =
                    Charset.forName(
                            System.getProperty(
                                    "native.encoding",
                                    System.getProperty(
                                            "sun.jnu.encoding", Charset.defaultCharset().name())));
            String classPath =
                    command.get(index)
                            .replace("\\", "\\\\")
                            .replace("\"", "\\\"")
                            .replace("\r", "\\r")
                            .replace("\n", "\\n");
            Files.writeString(args, "\"" + classPath + "\"", encoding);
            command.set(index, "@" + args);
            Process process = builder.start();
            ARGUMENT_FILES.put(process, args);
            process.onExit().thenRun(() -> removeArgs(process));
            return process;
        } catch (IOException | RuntimeException error) {
            removeArgs(args);
            throw error;
        }
    }

    private static void removeArgs(Process process) {
        Path args = ARGUMENT_FILES.remove(process);
        if (args != null) {
            removeArgs(args);
        }
    }

    private static void removeArgs(Path args) {
        try {
            Files.deleteIfExists(args);
        } catch (IOException e) {
            log.warn("Cannot remove job class path file {}", args, e);
        }
    }

    /**
     * Prepares the parent side of the reply channel before writing the task configuration.
     *
     * @param process child started by {@link #start}
     * @return supplier that opens the child reply stream on the reader thread
     * @throws IOException if transport bootstrap fails
     */
    public static SupplierWithException<InputStream, IOException> worker(Process process)
            throws IOException {
        return WINDOWS ? listen(process) : process::getInputStream;
    }

    /**
     * Opens the inherited descriptor or completes the Windows handshake before reading task
     * settings.
     *
     * @return stream reserved for binary replies and child-initiated requests
     * @throws IOException if the reply channel cannot be opened
     */
    public static OutputStream child() throws IOException {
        // Coalesce the header and small payloads. IpcWriter flushes every frame and each
        // interleaved reply, so buffering never waits for another request.
        if (WINDOWS) {
            return new BufferedOutputStream(connect(System.in));
        }
        String pipe = Files.isDirectory(Path.of("/proc/self/fd")) ? "/proc/self/fd/3" : "/dev/fd/3";
        return new BufferedOutputStream(new FileOutputStream(pipe));
    }

    /**
     * Windows has no /dev/fd. Bootstrap one loopback reply stream over the inherited stdin. Only
     * the child receives the random token. Do not parse any object before validating it.
     */
    private static SupplierWithException<InputStream, IOException> listen(Process process)
            throws IOException {
        byte[] token = new byte[TOKEN_BYTES];
        new SecureRandom().nextBytes(token);
        ServerSocket listener = new ServerSocket(0, 1, InetAddress.getByName(LOOPBACK));
        AtomicReference<Socket> currentPeer = new AtomicReference<>();
        closeOnExit(process, listener, currentPeer);
        try {
            listener.setSoTimeout(TIMEOUT_MS);
            DataOutputStream out = new DataOutputStream(process.getOutputStream());
            out.writeInt(listener.getLocalPort());
            out.write(token);
            out.flush();
        } catch (IOException e) {
            listener.close();
            throw e;
        }
        return () -> {
            long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(TIMEOUT_MS);
            int rejected = 0;
            try (listener) {
                while (true) {
                    long remainingMs = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime());
                    if (remainingMs <= 0) {
                        throw new SocketTimeoutException("Timed out waiting for job reply peer");
                    }
                    listener.setSoTimeout((int) Math.min(TIMEOUT_MS, remainingMs));
                    Socket peer = listener.accept();
                    currentPeer.set(peer);
                    if (!process.isAlive()) {
                        peer.close();
                        throw new IOException("Job process exited during reply handshake");
                    }
                    try {
                        long handshakeMs =
                                Math.max(
                                        1L,
                                        TimeUnit.NANOSECONDS.toMillis(
                                                deadline - System.nanoTime()));
                        peer.setSoTimeout((int) Math.min(TIMEOUT_MS, handshakeMs));
                        InputStream input = peer.getInputStream();
                        if (!MessageDigest.isEqual(token, input.readNBytes(TOKEN_BYTES))) {
                            throw new IOException("Unexpected job reply peer");
                        }
                        removeArgs(process);
                        peer.setSoTimeout(0);
                        return input;
                    } catch (IOException e) {
                        currentPeer.compareAndSet(peer, null);
                        peer.close();
                        if (!process.isAlive() || System.nanoTime() >= deadline) {
                            throw e;
                        }
                        rejected++;
                        if (rejected <= 3) {
                            log.warn(
                                    "Rejected unexpected job reply connection ({}): {}",
                                    rejected,
                                    e.toString());
                        } else if (rejected % 50 == 0) {
                            log.warn(
                                    "Rejected {} unexpected job reply connections so far (latest: {})",
                                    rejected,
                                    e.toString());
                        }
                    }
                }
            }
        };
    }

    /**
     * Closes a pending listener or candidate connection if the child exits during the handshake.
     */
    private static void closeOnExit(
            Process process, Closeable listener, AtomicReference<Socket> currentPeer) {
        process.onExit()
                .thenRun(
                        () -> {
                            closeQuietly(listener);
                            Socket peer = currentPeer.getAndSet(null);
                            if (peer != null) {
                                closeQuietly(peer);
                            }
                        });
    }

    private static void closeQuietly(Closeable endpoint) {
        try {
            endpoint.close();
        } catch (IOException e) {
            log.warn("Cannot close job reply endpoint", e);
        }
    }

    /** Reads the endpoint and one-time token only from the inherited bootstrap stream. */
    private static OutputStream connect(InputStream settings) throws IOException {
        DataInputStream in = new DataInputStream(settings);
        int port = in.readInt();
        byte[] token = new byte[TOKEN_BYTES];
        in.readFully(token);
        Socket peer = new Socket();
        try {
            peer.connect(new InetSocketAddress(LOOPBACK, port), TIMEOUT_MS);
            peer.setTcpNoDelay(true);
            OutputStream out = peer.getOutputStream();
            out.write(token);
            out.flush();
            return out;
        } catch (IOException e) {
            peer.close();
            throw e;
        }
    }
}
