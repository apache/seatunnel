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
package org.apache.seatunnel.connectors.seatunnel.convertkit;

import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.convertkit.ConvertKitApi.Page;
import org.apache.seatunnel.connectors.seatunnel.convertkit.ConvertKitApi.Row;
import org.apache.seatunnel.connectors.seatunnel.convertkit.ConvertKitSplit.Position;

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
 * Scans Kit V4 collections and their subscriber associations.
 *
 * <p>Network work stays off the poll thread. Accepted pages and emitted rows advance under the
 * collector checkpoint lock.
 */
final class ConvertKitReader implements SourceReader<SeaTunnelRow, ConvertKitSplit> {
    private final ConvertKitConfig config;
    private final Context context;
    private final Object checkpoint = new Object();
    private final Object lifecycle = new Object();
    private Page outerPage;
    private Page childPage;

    private volatile boolean closed;
    private boolean noMoreSplits;
    private boolean signaled;
    private ConvertKitSplit progress;

    // One worker owns the socket and never modifies the traversal position.
    private ConvertKitHttp http;
    private ConvertKitApi api;
    private ExecutorService executor;
    private Future<Page> pending;
    private long expires;

    ConvertKitReader(ConvertKitConfig config, Context context) {
        this.config = config;
        this.context = context;
    }

    /**
     * Prepares the HTTPS worker without contacting ConvertKit.
     *
     * <p>Only the active subtask owns transport state.
     */
    @Override
    public void open() {
        synchronized (lifecycle) {
            if (!closed && executor == null && context.getIndexOfSubtask() == 0) {
                http = new ConvertKitHttp(config);
                api = new ConvertKitApi(config, http);
                executor =
                        Executors.newSingleThreadExecutor(
                                task -> {
                                    Thread thread = new Thread(task, "convertkit-source");
                                    thread.setDaemon(true);
                                    return thread;
                                });
            }
        }
    }

    /**
     * Polls one collection and advances its cursor or publishes one native record.
     *
     * <p>A restored reader checks the saved data before resuming its row index.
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

        ConvertKitResource resource = config.resources.get(progress.resourceIndex);
        if (outerPage == null) {
            ConvertKitResource outer = resource.parent == null ? resource : resource.parent;
            fetch(output, outer, null, progress.outer);
            return;
        }

        Position outer = progress.outer;
        if (outer.row == outerPage.rows.size()) {
            commit(output, () -> advanceOuter(outer));
        } else if (resource.parent == null) {
            commit(output, () -> emit(output, resource, null, outer, outerPage));
        } else {
            readChild(output, resource, outerPage.rows.get(outer.row).id);
        }
    }

    private void advanceOuter(Position position) {
        if (outerPage.next == null) {
            progress.nextResource();
        } else {
            advance(position, outerPage.next);
        }
        outerPage = null;
    }

    private void readChild(
            Collector<SeaTunnelRow> output, ConvertKitResource resource, String parentId)
            throws Exception {
        Position child = progress.child;
        if (childPage == null) {
            fetch(output, resource, parentId, child);
            return;
        }
        commit(
                output,
                () -> {
                    if (child.row < childPage.rows.size()) {
                        emit(output, resource, parentId, child, childPage);
                        return;
                    }
                    if (childPage.next == null) {
                        ++progress.outer.row;
                        progress.child = new Position();
                    } else {
                        advance(child, childPage.next);
                    }
                    childPage = null;
                });
    }

    private void advance(Position position, String next) {
        if (position.page + 1 >= config.maxPages) {
            throw new ConvertKitException("collection exceeds max_pages_per_collection");
        }
        position.advance(next);
    }

    private void emit(
            Collector<SeaTunnelRow> output,
            ConvertKitResource resource,
            String parent,
            Position position,
            Page page) {
        Row row = page.rows.get(position.row);
        SeaTunnelRow emitted =
                new SeaTunnelRow(new Object[] {resource.key, row.id, parent, row.record});
        emitted.setTableId(TablePath.DEFAULT.getFullName());
        output.collect(emitted);
        ++position.row;
    }

    /**
     * Pins provider data and continuation before any row becomes eligible for collection.
     *
     * <p>For association scans, the saved parent page must be verified before reading a child.
     */
    private void fetch(
            Collector<SeaTunnelRow> output,
            ConvertKitResource resource,
            String parentId,
            Position position)
            throws Exception {
        if (position.digest == null && progress.acceptedPages >= config.scanPages) {
            throw new ConvertKitException("scan exceeds max_pages_per_scan");
        }
        Page reply = awaitRead(() -> api.read(resource, parentId, position, expires));
        if (reply == null) {
            return;
        }
        if (position.digest != null
                && (!position.digest.equals(reply.digest)
                        || position.row > reply.rows.size()
                        || parentId == null
                                && !progress.child.initial()
                                && position.row == reply.rows.size())) {
            throw new ConvertKitException("checkpoint page changed before replay");
        }
        commit(
                output,
                () -> {
                    if (position.digest == null) {
                        ++progress.acceptedPages;
                    }
                    position.digest = reply.digest;
                    if (parentId == null) {
                        outerPage = reply;
                    } else {
                        childPage = reply;
                    }
                });
    }

    /**
     * Lets the engine poll and checkpoint while one bounded provider request is in flight.
     *
     * <p>The reader re-enters the same stage until its request has returned or been canceled.
     */
    private Page awaitRead(Callable<Page> request) throws Exception {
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
                throw new ConvertKitException("HTTPS operation deadline exceeded");
            }
            return null;
        } catch (CancellationException ex) {
            if (closed) {
                return null;
            }
            throw new ConvertKitException("provider read was canceled");
        } catch (ExecutionException ex) {
            if (closed) {
                return null;
            }
            if (ex.getCause() instanceof ConvertKitException) {
                throw (ConvertKitException) ex.getCause();
            }
            throw new ConvertKitException("provider read failed");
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
    public List<ConvertKitSplit> snapshotState(long checkpointId) {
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
    public void addSplits(List<ConvertKitSplit> splits) {
        synchronized (checkpoint) {
            if (splits.isEmpty()) {
                return;
            }
            if (splits.size() != 1 || progress != null || context.getIndexOfSubtask() != 0) {
                throw new ConvertKitException("invalid checkpoint split assignment");
            }
            ConvertKitSplit split = splits.get(0);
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
