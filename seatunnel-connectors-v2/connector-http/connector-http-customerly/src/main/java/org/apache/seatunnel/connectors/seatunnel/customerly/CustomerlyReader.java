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
package org.apache.seatunnel.connectors.seatunnel.customerly;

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
 * Publishes one fully hydrated contact at a time while checkpointing role and list progress.
 *
 * <p>The checkpoint lock encloses row publication and its progress transition. The acquisition
 * thread owns network I/O and never takes the checkpoint lock.
 */
final class CustomerlyReader implements SourceReader<SeaTunnelRow, CustomerlySplit> {
    private final Context context;
    private final CustomerlySourceOptions options;
    private final String tableId;
    private final Object progressLock = new Object();
    private final Object clientLock = new Object();
    private final ExecutorService worker =
            Executors.newSingleThreadExecutor(
                    task -> {
                        Thread thread = new Thread(task, "customerly-source-fetch");
                        thread.setDaemon(true);
                        return thread;
                    });

    // Only immutable committed positions cross checkpoint and assignment threads.
    private CustomerlySplit position;
    private boolean noMoreSplits;
    private CustomerlyTransport transport;
    // The poll thread retains the validated ID worklist and has at most one outstanding I/O.
    private CustomerlyPage page;
    private volatile Future<CustomerlyPage> listRequest;
    private volatile Future<SeaTunnelRow> detailRequest;
    private long deadline;
    private volatile boolean cancelled;
    private boolean ended;

    CustomerlyReader(Context context, CustomerlySourceOptions options, String tableId) {
        this.context = context;
        this.options = options;
        this.tableId = tableId;
    }

    /**
     * Opens the reader before assignment. HTTPS initializes on the first assigned request.
     *
     * <p>Unassigned readers make no requests.
     */
    @Override
    public void open() {}

    /**
     * Schedules or commits one provider response so a slow detail cannot block a checkpoint.
     *
     * <p>Request waits happen outside the collector checkpoint lock.
     */
    @Override
    public void pollNext(Collector<SeaTunnelRow> output) throws Exception {
        if (cancelled || ended) {
            return;
        }
        CustomerlySplit state;
        boolean assignmentComplete;
        synchronized (progressLock) {
            state = position;
            assignmentComplete = noMoreSplits;
        }
        if (state == null && !assignmentComplete) {
            Thread.sleep(10L);
            return;
        }
        if (state == null || state.terminal(options)) {
            ended = true;
            context.signalNoMoreElement();
            return;
        }
        CustomerlyResource resource = state.resource(options);
        if (page == null) {
            pollList(output, state, resource);
        } else {
            pollDetail(output, state, resource);
        }
    }

    private void pollList(
            Collector<SeaTunnelRow> output, CustomerlySplit state, CustomerlyResource resource)
            throws CustomerlyReadException, InterruptedException {
        if (listRequest == null) {
            long expires = prepare(state, resource, state.pageFingerprint != null);
            try {
                listRequest =
                        worker.submit(
                                () ->
                                        CustomerlyPage.read(
                                                client(resource),
                                                options,
                                                state,
                                                resource,
                                                expires));
            } catch (RejectedExecutionException stopped) {
                if (!cancelled) {
                    throw resource.failure("could not schedule contacts list");
                }
            }
        } else if (await(listRequest, resource)) {
            CustomerlyPage acquired = completed(listRequest, resource);
            synchronized (output.getCheckpointLock()) {
                synchronized (progressLock) {
                    if (cancelled) {
                        return;
                    }
                    CustomerlySplit committed = state.keepPage(acquired.fingerprint);
                    if (acquired.ids.isEmpty()) {
                        position = committed.advance(acquired);
                    } else {
                        position = committed;
                        page = acquired;
                    }
                    listRequest = null;
                }
            }
        }
    }

    private void pollDetail(
            Collector<SeaTunnelRow> output, CustomerlySplit state, CustomerlyResource resource)
            throws CustomerlyReadException, InterruptedException {
        if (detailRequest == null) {
            long expires = prepare(state, resource, false);
            String id = page.ids.get(state.detailIndex);
            try {
                detailRequest =
                        worker.submit(
                                () ->
                                        CustomerlyPage.detail(
                                                client(resource),
                                                options,
                                                resource,
                                                id,
                                                tableId,
                                                expires));
            } catch (RejectedExecutionException stopped) {
                if (!cancelled) {
                    throw resource.failure("could not schedule contact detail");
                }
            }
        } else if (await(detailRequest, resource)) {
            SeaTunnelRow row = completed(detailRequest, resource);
            synchronized (output.getCheckpointLock()) {
                synchronized (progressLock) {
                    if (cancelled) {
                        return;
                    }
                    if (row != null) {
                        output.collect(row);
                    }
                    CustomerlySplit committed = state.afterDetail();
                    if (committed.detailIndex == page.ids.size()) {
                        position = committed.advance(page);
                        page = null;
                    } else {
                        position = committed;
                    }
                    detailRequest = null;
                }
            }
        }
    }

    private long prepare(CustomerlySplit state, CustomerlyResource resource, boolean replay)
            throws CustomerlyReadException {
        if (!replay && state.requests >= options.maxRequests) {
            throw resource.failure("max_requests exhausted before the scan completed");
        }
        deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(options.timeout);
        return deadline;
    }

    private boolean await(Future<?> request, CustomerlyResource resource)
            throws CustomerlyReadException, InterruptedException {
        if (request.isDone()) {
            return true;
        }
        if (System.nanoTime() - deadline >= 0L) {
            cancel();
            throw resource.failure("request deadline exceeded");
        }
        Thread.sleep(10L);
        return false;
    }

    private <T> T completed(Future<T> request, CustomerlyResource resource)
            throws CustomerlyReadException, InterruptedException {
        try {
            return request.get();
        } catch (CancellationException stopped) {
            if (cancelled) {
                return null;
            }
            throw resource.failure("provider acquisition was cancelled");
        } catch (ExecutionException failure) {
            if (cancelled) {
                return null;
            }
            Throwable reason = failure.getCause();
            if (reason instanceof CustomerlyReadException) {
                throw (CustomerlyReadException) reason;
            }
            throw resource.failure("provider acquisition failed");
        }
    }

    private CustomerlyTransport client(CustomerlyResource resource) throws CustomerlyReadException {
        synchronized (clientLock) {
            if (cancelled) {
                throw resource.failure("reader was cancelled");
            }
            if (transport != null) {
                return transport;
            }
        }
        CustomerlyTransport created = new CustomerlyTransport(options);
        synchronized (clientLock) {
            if (cancelled) {
                created.close();
                throw resource.failure("reader was cancelled");
            }
            transport = created;
            return created;
        }
    }

    /**
     * Snapshots committed row or filter progress without waiting for the current HTTP response.
     *
     * <p>The checkpoint contains only traversal metadata.
     */
    @Override
    public List<CustomerlySplit> snapshotState(long checkpointId) {
        synchronized (progressLock) {
            return position == null ? List.of() : List.of(position);
        }
    }

    /**
     * Validates exactly one split and its configuration scope before opening any connection.
     *
     * <p>The saved split must belong to the same provider scope.
     */
    @Override
    public void addSplits(List<CustomerlySplit> splits) {
        synchronized (progressLock) {
            if (splits.isEmpty()) {
                return;
            }
            if (position != null || splits.size() != 1) {
                throw CustomerlySourceOptions.invalid(
                        "checkpoint", "expected one Customerly split");
            }
            CustomerlySplit restored = splits.get(0);
            restored.validate(options);
            position = restored;
        }
    }

    /**
     * Completes an unassigned restored reader without creating provider work.
     *
     * <p>An assigned split still runs until it reaches its terminal cursor.
     */
    @Override
    public void handleNoMoreSplits() {
        synchronized (progressLock) {
            noMoreSplits = true;
        }
    }

    /**
     * Leaves the committed reader position intact after the engine acknowledges its checkpoint.
     *
     * <p>Provider reads require no separate acknowledge request.
     */
    @Override
    public void notifyCheckpointComplete(long checkpointId) {}

    /**
     * Makes cancellation sticky and aborts pending network I/O outside the checkpoint lock.
     *
     * <p>A client initialized concurrently also sees the sticky cancellation flag.
     */
    @Override
    public void cancel() {
        cancelled = true;
        Future<?> list = listRequest;
        Future<?> detail = detailRequest;
        if (list != null) {
            list.cancel(true);
        }
        if (detail != null) {
            detail.cancel(true);
        }
        synchronized (clientLock) {
            if (transport != null) {
                transport.close();
            }
        }
        worker.shutdownNow();
    }

    /**
     * Releases the private transport even if assignment never arrived.
     *
     * <p>Repeated shutdown calls share the same cancellation path.
     */
    @Override
    public void close() {
        cancel();
    }
}
