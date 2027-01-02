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

package org.apache.seatunnel.resource.process.worker.lifecycle;

import org.apache.seatunnel.common.utils.function.SupplierWithException;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceID;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceIDRetrievable;
import org.apache.seatunnel.resource.process.ipc.IpcSettings;
import org.apache.seatunnel.resource.process.ipc.JobProcessChannel;
import org.apache.seatunnel.resource.process.task.TaskCommands;

import com.hazelcast.internal.serialization.InternalSerializationService;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.io.InputStream;
import java.util.concurrent.TimeUnit;

/** A private runtime owned by one parent worker. Its PID is never a cluster address. */
@Slf4j
public final class TaskExecutorProcess implements ResourceIDRetrievable {
    // The first renewal includes child JVM startup and the READY handshake.
    private static final long STARTUP_LEASE_NANOS = TimeUnit.SECONDS.toNanos(60);
    private static final long RUNNING_LEASE_NANOS = TimeUnit.SECONDS.toNanos(30);
    private static final long STOP_TIMEOUT_SECONDS = 3;

    @Getter private final Process process;
    @Getter private final long heapBytes;
    @Getter private final JobProcessChannel channel;
    @Getter private final CompletableFuture<Void> terminated;
    private final ResourceID id;
    private CompletableFuture<Void> released;
    private long leaseDeadline = System.nanoTime() + STARTUP_LEASE_NANOS;
    private boolean expired;

    /**
     * Binds one OS process to its channel. The driver registers the handle with the watch before
     * the manager starts the handshake.
     *
     * @param process newly created child JVM
     * @param serializer parent's task serializer
     * @param replies opens the dedicated return stream when the channel starts
     */
    public TaskExecutorProcess(
            Process process,
            InternalSerializationService serializer,
            SupplierWithException<InputStream, IOException> replies) {
        this(
                process,
                serializer,
                replies,
                Runtime.getRuntime().maxMemory(),
                ProcessExitObserver.observe(process),
                IpcSettings.defaults());
    }

    TaskExecutorProcess(
            Process process,
            InternalSerializationService serializer,
            SupplierWithException<InputStream, IOException> replies,
            long heapBytes,
            CompletableFuture<Void> terminated,
            IpcSettings settings) {
        this.heapBytes = heapBytes;
        this.terminated = terminated;
        this.process = process;
        this.channel =
                new JobProcessChannel(
                        serializer,
                        replies,
                        process.getOutputStream(),
                        this::disconnected,
                        settings);
        this.id = new ResourceID("pid-" + process.pid());
    }

    /** EOF during a requested shutdown is normal. An unexpected broken pipe invalidates the JVM. */
    private synchronized void disconnected(Throwable failure) {
        if (!isReleased() && !expired && process.isAlive()) {
            log.warn("Lost IPC for executor {}", process.pid(), failure);
            process.toHandle().destroyForcibly();
        }
    }

    @Override
    public ResourceID getResourceID() {
        return id;
    }

    /** The child renews its lease on a dedicated IPC lane, independently of task calls. */
    public synchronized void renewLease() {
        leaseDeadline = System.nanoTime() + RUNNING_LEASE_NANOS;
    }

    /**
     * Requests forced termination when the executor has missed its renewal deadline. Only the later
     * OS exit event releases the allocation.
     *
     * @param now monotonic time in nanoseconds from the worker JVM
     */
    public synchronized void checkLease(long now) {
        if (!isReleased() && !expired && now - leaseDeadline >= 0 && process.isAlive()) {
            log.warn("IPC lease expired for executor {}", process.pid());
            expired = process.toHandle().destroyForcibly();
        }
    }

    /** Builds the diagnostic message after the operating system has supplied an exit code. */
    public synchronized String exitDiagnostics() {
        String reason = "Exit code " + process.exitValue();
        if (expired) {
            reason = "IPC lease expired. " + reason;
        }
        return reason;
    }

    /**
     * Marks this exit as intentional before starting asynchronous shutdown. Repeated callers share
     * the same termination future.
     *
     * @return completion once the child has stopped, or a failure if termination times out
     */
    public synchronized CompletableFuture<Void> release() {
        if (released == null) {
            released =
                    new CompletableFuture<>(
                            CompletableFuture.runAsync(this::stop)
                                    .thenCompose(ignored -> terminated));
        }
        return released;
    }

    public synchronized boolean isReleased() {
        return released != null;
    }

    /**
     * Requests graceful shutdown with stdin still open. Escalates to forced termination after the
     * grace period and closes the channel in all cases.
     */
    private void stop() {
        try {
            if (process.isAlive()) {
                channel.request(TaskCommands.SHUTDOWN);
            }
            if (!process.waitFor(STOP_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                process.toHandle().destroyForcibly();
                if (!process.waitFor(STOP_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                    throw new IllegalStateException(
                            "Could not stop executor " + id.getResourceIdString());
                }
            }
        } catch (InterruptedException e) {
            process.toHandle().destroyForcibly();
            Thread.currentThread().interrupt();
            throw new IllegalStateException(
                    "Interrupted stopping executor " + id.getResourceIdString(), e);
        } finally {
            channel.close();
        }
    }
}
