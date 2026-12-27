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
package org.apache.seatunnel.connectors.seatunnel.bluetally;

import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;

/**
 * Coordinates cancellable provider acquisition, row publication and split recovery.
 *
 * <p>The collector lock and then the progress monitor protect committed transitions. Waiting on
 * HTTPS never takes either lock.
 */
final class BlueTallyReader implements SourceReader<SeaTunnelRow, BlueTallySplit> {
    private static final int CHUNK = 32;
    private final Context context;
    private final BlueTallySourceOptions options;
    private final String tableId;
    private final Object progressLock = new Object();
    private final Object clientLock = new Object();
    private final ExecutorService worker =
            Executors.newSingleThreadExecutor(
                    task -> {
                        Thread thread = new Thread(task, "bluetally-source-fetch");
                        thread.setDaemon(true);
                        return thread;
                    });

    private BlueTallySplit position;
    private BlueTallyTransport transport;
    // The completed response remains available until all of its chunks are published.
    private volatile Future<BlueTallyPage> acquisition;
    private volatile boolean cancelled;
    private long deadline;
    private boolean ended;

    BlueTallyReader(Context context, BlueTallySourceOptions options, String tableId) {
        this.context = context;
        this.options = options;
        this.tableId = tableId;
    }

    /**
     * Opens the reader without issuing a provider connectivity probe.
     *
     * <p>Transport starts on demand when a request has been assigned.
     */
    @Override
    public void open() {}

    /**
     * Starts or collects one validated result without blocking engine checkpoint progress.
     *
     * <p>Publication processes a bounded number of rows under the checkpoint lock.
     */
    @Override
    public void pollNext(Collector<SeaTunnelRow> output) throws Exception {
        if (cancelled || ended) {
            return;
        }
        BlueTallySplit state;
        synchronized (progressLock) {
            state = position;
        }
        if (state == null) {
            Thread.sleep(10L);
            return;
        }
        if (state.resource == options.resources.size()) {
            ended = true;
            context.signalNoMoreElement();
            return;
        }

        BlueTallyResource resource = options.resources.get(state.resource);
        Future<BlueTallyPage> current = acquisition;
        if (current == null) {
            schedule(state, resource);
        } else if (current.isDone()) {
            BlueTallyPage data = completed(current, resource, state.offset);
            if (data != null) {
                publish(output, state, data, resource);
            }
        } else {
            if (System.nanoTime() - deadline >= 0L) {
                cancel();
                throw new BlueTallyReadException(
                        resource, state.offset, "request deadline exceeded");
            }
            Thread.sleep(10L);
        }
    }

    private void schedule(BlueTallySplit state, BlueTallyResource resource)
            throws BlueTallyReadException {
        if (state.pages >= options.maxPages) {
            throw new BlueTallyReadException(
                    resource,
                    state.offset,
                    "max_pages_per_resource exhausted before an empty page");
        }
        long expires = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(options.timeout);
        deadline = expires;
        try {
            acquisition =
                    worker.submit(
                            () -> {
                                BlueTallyTransport current = client(resource, state.offset);
                                return BlueTallyPage.verify(
                                        current.get(resource, state.offset, expires),
                                        options,
                                        state,
                                        resource,
                                        tableId,
                                        expires);
                            });
        } catch (RejectedExecutionException failure) {
            if (!cancelled) {
                throw new BlueTallyReadException(
                        resource, state.offset, "could not schedule the list request");
            }
        }
    }

    private BlueTallyTransport client(BlueTallyResource resource, int offset)
            throws BlueTallyReadException {
        synchronized (clientLock) {
            if (cancelled) {
                throw new BlueTallyReadException(resource, offset, "reader was cancelled");
            }
            if (transport != null) {
                return transport;
            }
        }
        BlueTallyTransport created = new BlueTallyTransport(options, resource, offset);
        synchronized (clientLock) {
            if (cancelled) {
                created.close();
                throw new BlueTallyReadException(resource, offset, "reader was cancelled");
            }
            transport = created;
            return created;
        }
    }

    private BlueTallyPage completed(
            Future<BlueTallyPage> request, BlueTallyResource resource, int offset)
            throws BlueTallyReadException, InterruptedException {
        try {
            return request.get();
        } catch (CancellationException stopped) {
            if (cancelled) {
                return null;
            }
            throw new BlueTallyReadException(
                    resource, offset, "provider acquisition was cancelled");
        } catch (ExecutionException failure) {
            if (cancelled) {
                return null;
            }
            Throwable reason = failure.getCause();
            if (reason instanceof BlueTallyReadException) {
                throw (BlueTallyReadException) reason;
            }
            throw new BlueTallyReadException(resource, offset, "provider acquisition failed");
        }
    }

    private void publish(
            Collector<SeaTunnelRow> output,
            BlueTallySplit state,
            BlueTallyPage data,
            BlueTallyResource resource)
            throws BlueTallyReadException {
        if (state.published < 0 || state.published > data.rows.size()) {
            throw new BlueTallyReadException(
                    resource, state.offset, "invalid checkpoint row offset");
        }
        int end = Math.min(state.published + CHUNK, data.rows.size());
        synchronized (output.getCheckpointLock()) {
            synchronized (progressLock) {
                if (cancelled) {
                    return;
                }
                for (int i = state.published; i < end; i++) {
                    output.collect(data.rows.get(i));
                }
                if (end == data.rows.size()) {
                    position = data.next;
                    acquisition = null;
                } else {
                    position = state.partial(data.fingerprint, end);
                }
            }
        }
    }

    /**
     * Saves immutable progress even during an unfinished request.
     *
     * <p>The snapshot omits the transport, provider payloads and authentication token.
     */
    @Override
    public List<BlueTallySplit> snapshotState(long checkpointId) {
        synchronized (progressLock) {
            return position == null ? List.of() : List.of(position);
        }
    }

    /** Read progress is captured in the split. There is no external offset to commit. */
    @Override
    public void notifyCheckpointComplete(long checkpointId) {}

    /**
     * Assigns or restores the worker's only scan after validating its configuration scope.
     *
     * <p>An invalid scope fails before a connection can open.
     */
    @Override
    public void addSplits(List<BlueTallySplit> splits) {
        synchronized (progressLock) {
            if (splits.isEmpty()) {
                return;
            }
            if (position != null || splits.size() != 1) {
                throw BlueTallySourceOptions.invalid("checkpoint", "expected one BlueTally split");
            }
            BlueTallySplit restored = splits.get(0);
            if (!options.scope.equals(restored.scope)) {
                throw BlueTallySourceOptions.invalid("checkpoint", "read scope changed");
            }
            position = restored;
        }
    }

    @Override
    public void handleNoMoreSplits() {}

    /**
     * Makes cancellation sticky and interrupts network I/O independently of the collector.
     *
     * <p>A concurrent transport initialization cannot publish an uncancelled call.
     */
    @Override
    public void cancel() {
        cancelled = true;
        Future<BlueTallyPage> current = acquisition;
        if (current != null) {
            current.cancel(true);
        }
        synchronized (clientLock) {
            if (transport != null) {
                transport.close();
            }
        }
        worker.shutdownNow();
    }

    /**
     * Releases the same resources as explicit engine cancellation.
     *
     * <p>It is safe to close before assignment and after a terminal page.
     */
    @Override
    public void close() {
        cancel();
    }
}
