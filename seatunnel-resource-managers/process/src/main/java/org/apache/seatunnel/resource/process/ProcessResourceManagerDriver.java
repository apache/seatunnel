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

package org.apache.seatunnel.resource.process;

import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.config.spec.WorkerSpecification;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceEventHandler;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManagerDriver;
import org.apache.seatunnel.resource.process.client.ProcessLauncher;
import org.apache.seatunnel.resource.process.client.ProcessWatch;
import org.apache.seatunnel.resource.process.client.TaskExecutorProcess;
import org.apache.seatunnel.resource.process.config.ProcessSpecification;

import com.hazelcast.internal.serialization.InternalSerializationService;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/**
 * Allocates local JVMs using the same request/release contract as application workers. The parent
 * has already assigned the slots. The worker configuration sets the heap for each child.
 */
final class ProcessResourceManagerDriver implements ResourceManagerDriver<TaskExecutorProcess> {
    private final ProcessLauncher launcher;
    private Executor ioExecutor;
    private ProcessWatch watch;

    /**
     * Launch tasks accepted by the driver. Shutdown waits for them even if the caller cancelled its
     * allocation future while the operating system was creating the child.
     */
    private final Set<CompletableFuture<Void>> launching = new HashSet<>();

    private boolean closed;

    ProcessResourceManagerDriver(
            EngineConfig config, InternalSerializationService serializer, int workerPort) {
        this.launcher = new ProcessLauncher(config, serializer, workerPort);
    }

    /**
     * Starts the watch before accepting process requests.
     *
     * @param events receives unexpected terminations and watch failures
     * @param mainThreadExecutor serializes resource callbacks and lease checks
     * @param ioExecutor runs blocking launches and is owned by the manager
     * @param masterAddress supplied by the common driver contract, unused by a local child
     */
    @Override
    public synchronized void initialize(
            ResourceEventHandler<TaskExecutorProcess> events,
            ScheduledExecutorService mainThreadExecutor,
            Executor ioExecutor,
            Supplier<String> masterAddress) {
        if (closed || watch != null) {
            throw new IllegalStateException("Process driver is already initialized or closed");
        }
        this.watch = new ProcessWatch(events, mainThreadExecutor);
        this.ioExecutor = ioExecutor;
    }

    /**
     * Schedules creation of a local executor without blocking the caller on process startup.
     *
     * <p>The watch is armed before the result becomes visible. A cancelled request cannot leave an
     * unowned child behind.
     *
     * @param spec resources assigned to one executor
     * @return a future completed when the process is watched, before the job handshake
     */
    @Override
    public synchronized CompletableFuture<TaskExecutorProcess> requestWorker(
            WorkerSpecification spec) {
        if (closed || watch == null) {
            throw new IllegalStateException("Process driver is not running");
        }
        if (!(spec instanceof ProcessSpecification)) {
            throw new IllegalArgumentException("Local workers require a job process specification");
        }
        ProcessSpecification process = (ProcessSpecification) spec;
        CompletableFuture<TaskExecutorProcess> result = new CompletableFuture<>();
        CompletableFuture<Void> launch =
                CompletableFuture.runAsync(() -> launch(process, result), ioExecutor);
        launching.add(launch);
        launch.whenComplete(
                (ignored, error) -> {
                    synchronized (this) {
                        launching.remove(launch);
                    }
                });
        return result;
    }

    /**
     * Publishes a watched child or releases it when shutdown or cancellation wins the startup race.
     */
    private void launch(ProcessSpecification spec, CompletableFuture<TaskExecutorProcess> result) {
        synchronized (this) {
            if (closed || result.isCancelled()) {
                result.cancel(false);
                return;
            }
        }
        TaskExecutorProcess worker;
        try {
            worker = launcher.launch(spec);
        } catch (Throwable failure) {
            result.completeExceptionally(failure);
            return;
        }
        synchronized (this) {
            if (!closed && !result.isCancelled()) {
                try {
                    watch.register(worker);
                    if (result.complete(worker)) {
                        return;
                    }
                } catch (RuntimeException failure) {
                    result.completeExceptionally(failure);
                }
            }
        }
        // Cancellation or shutdown won the race with launch. Never publish this child.
        result.cancel(false);
        worker.release().join();
    }

    /**
     * Starts intentional shutdown so the watch suppresses the corresponding exit notification.
     *
     * @param worker handle returned by {@link #requestWorker}
     * @return the shared termination future for this process
     */
    @Override
    public CompletableFuture<Void> releaseWorker(TaskExecutorProcess worker) {
        return worker.release();
    }

    /**
     * Closes admission and disables watch callbacks before draining published workers and accepted
     * launches.
     *
     * @throws Exception if a worker cannot be released or the drain deadline expires
     */
    @Override
    public void stopWorkers() throws Exception {
        List<CompletableFuture<Void>> pending;
        List<TaskExecutorProcess> workers;
        synchronized (this) {
            closed = true;
            if (watch == null) {
                return;
            }
            watch.close();
            workers = watch.snapshot();
            pending = new ArrayList<>(launching);
        }
        workers.forEach(worker -> pending.add(releaseWorker(worker)));
        CompletableFuture.allOf(pending.toArray(new CompletableFuture[0]))
                .get(15, TimeUnit.SECONDS);
    }

    /** Stops any workers still owned by this driver. The manager owns the supplied executors. */
    @Override
    public void close() throws Exception {
        stopWorkers();
    }
}
