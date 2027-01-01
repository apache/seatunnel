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
package org.apache.seatunnel.connectors.seatunnel.clockodo;

import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.clockodo.ClockodoApi.Page;
import org.apache.seatunnel.connectors.seatunnel.clockodo.ClockodoApi.Row;
import org.apache.seatunnel.connectors.seatunnel.clockodo.ClockodoSplit.Position;

import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Scans Clockodo collections, calendar years and selected user details.
 *
 * <p>Network work stays off the poll thread. Accepted pages and emitted rows advance under the
 * collector checkpoint lock.
 */
final class ClockodoReader implements SourceReader<SeaTunnelRow, ClockodoSplit> {
    private final ClockodoConfig config;
    private final Context context;
    private final Object checkpoint = new Object();
    private final Object lifecycle = new Object();
    private Page primaryPage;
    private Page secondaryPage;

    private volatile boolean closed;
    private boolean noMoreSplits;
    private boolean signaled;
    private ClockodoSplit progress;

    // One worker owns the socket and never modifies the traversal position.
    private ClockodoHttp http;
    private ClockodoApi api;
    private ExecutorService executor;
    private Future<Page> pending;
    private long expires;

    ClockodoReader(ClockodoConfig config, Context context) {
        this.config = config;
        this.context = context;
    }

    /**
     * Prepares the HTTPS worker without contacting Clockodo.
     *
     * <p>Only the active subtask owns transport state.
     */
    @Override
    public void open() {
        synchronized (lifecycle) {
            if (!closed && executor == null && context.getIndexOfSubtask() == 0) {
                http = new ClockodoHttp(config);
                api = new ClockodoApi(config, http);
                executor =
                        Executors.newSingleThreadExecutor(
                                task -> {
                                    Thread thread = new Thread(task, "clockodo-source");
                                    thread.setDaemon(true);
                                    return thread;
                                });
            }
        }
    }

    /**
     * Loads a page, emits one row or advances the active collection position.
     *
     * <p>A restored reader checks the raw saved page before resuming its row index.
     */
    @Override
    public void pollNext(Collector<SeaTunnelRow> output) throws Exception {
        synchronized (checkpoint) {
            if (closed || signaled) {
                return;
            }
            if (progress == null ? noMoreSplits : progress.finished()) {
                signaled = true;
                context.signalNoMoreElement();
                return;
            }
            if (progress == null) {
                return;
            }
        }

        ClockodoResource resource = config.stages.get(progress.resourceIndex);
        Position position = progress.primary;
        if (primaryPage == null) {
            Page fetched = fetch(resource, position, null);
            if (fetched != null) {
                commit(
                        output,
                        () -> {
                            if (progress.userEmitted && position.row == fetched.rows.size()) {
                                throw resource.failure("checkpoint parent row is missing");
                            }
                            accept(position, fetched);
                            primaryPage = fetched;
                        });
            }
            return;
        }
        if (position.row == primaryPage.rows.size()) {
            commit(output, () -> advancePrimary(resource));
            return;
        }

        Row row = primaryPage.rows.get(position.row);
        if (progress.userEmitted) {
            readUserDetail(output, row.id);
            return;
        }
        commit(
                output,
                () -> {
                    if (config.resources.contains(resource)) {
                        emit(output, resource, row);
                    }
                    if (resource == ClockodoResource.USERS && !config.userChildren.isEmpty()) {
                        progress.userEmitted = true;
                    } else {
                        ++position.row;
                    }
                });
    }

    private Page fetch(ClockodoResource resource, Position position, String user) throws Exception {
        if (position.digest == null && progress.acceptedPages >= config.scanPages) {
            throw resource.failure("scan exceeds max_pages_per_scan");
        }
        Page reply =
                awaitRead(resource, () -> api.read(resource, progress, position, user, expires));
        if (reply != null
                && position.digest != null
                && (!position.digest.equals(reply.digest) || position.row > reply.rows.size())) {
            throw resource.failure("checkpoint page changed before replay");
        }
        return reply;
    }

    private void accept(Position position, Page reply) {
        if (position.digest == null) {
            ++progress.acceptedPages;
        }
        position.digest = reply.digest;
        position.pages = reply.pages;
        position.total = reply.total;
    }

    private void advancePrimary(ClockodoResource resource) {
        if (!primaryPage.last) {
            progress.primary.nextPage(primaryPage.rows.size(), primaryPage.identity);
        } else if (resource.perYear() && progress.yearIndex + 1 < progress.years.size()) {
            ++progress.yearIndex;
            progress.primary.reset();
        } else {
            progress.nextResource(config);
        }
        primaryPage = null;
    }

    /**
     * Completes one visible user's selected access records and work-time slices.
     *
     * <p>The saved parent stays in place until all child rows are collected.
     */
    private void readUserDetail(Collector<SeaTunnelRow> output, String user) throws Exception {
        if (progress.child == config.userChildren.size()) {
            commit(
                    output,
                    () -> {
                        progress.userEmitted = false;
                        progress.child = 0;
                        ++progress.primary.row;
                    });
            return;
        }
        ClockodoResource resource = config.userChildren.get(progress.child);
        Position position = progress.secondary;
        if (secondaryPage == null) {
            Page fetched = fetch(resource, position, user);
            if (fetched != null) {
                commit(
                        output,
                        () -> {
                            accept(position, fetched);
                            secondaryPage = fetched;
                        });
            }
            return;
        }
        commit(
                output,
                () -> {
                    if (position.row < secondaryPage.rows.size()) {
                        emit(output, resource, secondaryPage.rows.get(position.row));
                        ++position.row;
                        return;
                    }
                    if (resource == ClockodoResource.WORK_TIMES
                            && progress.workEnd().isBefore(progress.endDate)) {
                        progress.workStart = progress.workEnd().plusDays(1);
                    } else {
                        ++progress.child;
                        progress.workStart = progress.startDate;
                    }
                    position.reset();
                    secondaryPage = null;
                });
    }

    private static void emit(Collector<SeaTunnelRow> output, ClockodoResource resource, Row row) {
        SeaTunnelRow emitted =
                new SeaTunnelRow(
                        new Object[] {resource.name, row.id, row.user, row.year, row.record});
        emitted.setTableId(TablePath.DEFAULT.getFullName());
        output.collect(emitted);
    }

    /**
     * Lets the engine poll and checkpoint while one bounded provider request is in flight.
     *
     * <p>The reader re-enters the same stage until its request has returned or been canceled.
     */
    private Page awaitRead(ClockodoResource resource, Callable<Page> request) throws Exception {
        Future<Page> task;
        synchronized (lifecycle) {
            if (closed) {
                return null;
            }
            if (pending == null) {
                expires = http.deadline();
                pending = executor.submit(request);
            }
            task = pending;
        }
        try {
            Page reply = task.get(5, TimeUnit.MILLISECONDS);
            synchronized (lifecycle) {
                pending = null;
                return closed ? null : reply;
            }
        } catch (TimeoutException ex) {
            if (!closed && expires - System.nanoTime() <= 0) {
                synchronized (lifecycle) {
                    abortWorker();
                }
                throw resource.failure("HTTPS operation deadline exceeded");
            }
            return null;
        } catch (CancellationException ex) {
            if (closed) {
                return null;
            }
            throw resource.failure("provider read was canceled");
        } catch (ExecutionException ex) {
            if (closed) {
                return null;
            }
            if (ex.getCause() instanceof ClockodoResource.Failure) {
                throw (ClockodoResource.Failure) ex.getCause();
            }
            throw resource.failure("provider read failed");
        }
    }

    private void commit(Collector<SeaTunnelRow> output, Runnable action) {
        synchronized (output.getCheckpointLock()) {
            synchronized (checkpoint) {
                if (!closed) {
                    action.run();
                }
            }
        }
    }

    /**
     * Captures the active traversal without saving response bytes or credentials.
     *
     * <p>A restore verifies the pinned page before continuing.
     */
    @Override
    public List<ClockodoSplit> snapshotState(long checkpointId) {
        synchronized (checkpoint) {
            return progress == null ? List.of() : List.of(progress.copy());
        }
    }

    /**
     * Validates the recovered scope before accepting a split.
     *
     * <p>Only subtask zero receives the bounded scan split.
     */
    @Override
    public void addSplits(List<ClockodoSplit> splits) {
        synchronized (checkpoint) {
            if (splits.isEmpty()) {
                return;
            }
            if (splits.size() != 1 || progress != null || context.getIndexOfSubtask() != 0) {
                throw new ClockodoResource.Failure("checkpoint", "invalid split assignment");
            }
            ClockodoSplit split = splits.get(0);
            split.validate(config);
            progress = split.copy();
        }
    }

    @Override
    public void handleNoMoreSplits() {
        synchronized (checkpoint) {
            noMoreSplits = true;
        }
    }

    @Override
    public void notifyCheckpointComplete(long checkpointId) {}

    /**
     * Cancels the network worker and closes the active socket outside the checkpoint lock.
     *
     * <p>Any in-flight reply becomes ineligible for collection.
     */
    @Override
    public void cancel() {
        synchronized (lifecycle) {
            closed = true;
            abortWorker();
        }
    }

    private void abortWorker() {
        if (http != null) {
            http.close();
        }
        if (pending != null) {
            pending.cancel(true);
        }
        if (executor != null) {
            executor.shutdownNow();
        }
    }

    @Override
    public void close() {
        cancel();
    }
}
