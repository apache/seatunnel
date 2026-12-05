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
package org.apache.seatunnel.connectors.seatunnel.facebookpages;

import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.facebookpages.FacebookPagesApi.Page;

import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Publishes bounded chunks from complete native collection pages.
 *
 * <p>A restored page is verified before publication resumes inside its original native response
 * group.
 */
final class FacebookPagesReader implements SourceReader<SeaTunnelRow, FacebookPagesSplit> {
    private static final int ROWS_PER_POLL = 1;

    private final FacebookPagesConfig config;
    private final Context context;
    // The engine can snapshot independently of the network worker.
    private final Object checkpoint = new Object();
    private final Object lifecycle = new Object();

    private volatile boolean closed;
    private boolean noMoreSplits;
    private boolean signaled;
    private FacebookPagesSplit progress;
    private Page page;

    private FacebookPagesHttp http;
    private FacebookPagesApi api;
    private ExecutorService executor;
    private Future<Page> pending;
    private long deadline;

    FacebookPagesReader(FacebookPagesConfig config, Context context) {
        this.config = config;
        this.context = context;
    }

    /**
     * Initializes the active subtask's transport without starting a provider request.
     *
     * <p>Idle and canceled readers can finish without allocating a network worker.
     */
    @Override
    public void open() {
        synchronized (lifecycle) {
            if (!closed && executor == null && context.getIndexOfSubtask() == 0) {
                http = new FacebookPagesHttp(config);
                api = new FacebookPagesApi(config, http);
                executor =
                        Executors.newSingleThreadExecutor(
                                task -> {
                                    Thread thread = new Thread(task, "facebookpages-source");
                                    thread.setDaemon(true);
                                    return thread;
                                });
            }
        }
    }

    /**
     * Publishes a validated page chunk and advances its exact page state under the output lock.
     *
     * <p>Pending HTTPS work never holds the engine checkpoint lock.
     */
    @Override
    public void pollNext(Collector<SeaTunnelRow> output) throws Exception {
        FacebookPagesSplit request;
        boolean finished;
        synchronized (checkpoint) {
            if (closed || signaled) return;
            finished =
                    progress == null
                            ? noMoreSplits
                            : progress.resourceIndex == config.scanResources.size();
            if (finished) signaled = true;
            if (!finished && progress == null) return;
            request = finished || page != null ? null : progress.copy();
        }
        if (finished) {
            context.signalNoMoreElement();
            return;
        }
        Page loaded = request == null ? null : awaitPage(request);
        if (request != null && loaded == null) return;
        synchronized (output.getCheckpointLock()) {
            synchronized (checkpoint) {
                if (closed) return;
                if (loaded != null) {
                    if (progress.digest != null
                            && (!progress.digest.equals(loaded.digest)
                                    || progress.row >= loaded.rows.size()))
                        throw new FacebookPagesException("checkpoint page changed before replay");
                    page = loaded;
                }
                int stop = Math.min(page.rows.size(), progress.row + ROWS_PER_POLL);
                while (!closed && progress.row < stop) {
                    output.collect(page.rows.get(progress.row));
                    ++progress.row;
                    progress.digest = page.digest;
                }
                if (!closed && progress.row == page.rows.size()) finishPage();
            }
        }
    }

    private void finishPage() {
        progress.parents = new java.util.HashMap<>();
        page.parents.forEach(
                (key, value) -> progress.parents.put(key, new java.util.ArrayList<>(value)));
        progress.row = 0;
        progress.digest = null;
        if (page.more) {
            ++progress.pageCount;
            progress.navigation = new java.util.HashMap<>(page.next);
            progress.seen.add(FacebookPagesApi.navigationHash(page.next));
        } else {
            ++progress.parentIndex;
            progress.pageCount = 0;
            progress.navigation.clear();
            progress.seen.clear();
            progress.skipEmptyParents(config);
        }
        page = null;
    }

    private Page awaitPage(FacebookPagesSplit request) throws Exception {
        Future<Page> task;
        synchronized (lifecycle) {
            if (closed) {
                return null;
            }
            if (pending == null) {
                deadline = http.deadline();
                long expires = deadline;
                pending = executor.submit(() -> api.read(request, expires));
            }
            task = pending;
        }
        try {
            Page result = task.get(5, TimeUnit.MILLISECONDS);
            synchronized (lifecycle) {
                pending = null;
                return closed ? null : result;
            }
        } catch (TimeoutException ex) {
            if (!closed && deadline - System.nanoTime() <= 0) {
                cancel();
                throw new FacebookPagesException("HTTPS operation deadline exceeded");
            }
            return null;
        } catch (InterruptedException ex) {
            cancel();
            throw ex;
        } catch (CancellationException ex) {
            if (closed) {
                return null;
            }
            throw new FacebookPagesException("provider read was canceled");
        } catch (ExecutionException ex) {
            if (closed) {
                return null;
            }
            if (ex.getCause() instanceof FacebookPagesException) {
                throw (FacebookPagesException) ex.getCause();
            }
            throw new FacebookPagesException("provider read failed");
        }
    }

    /**
     * Captures a copy of the exact published progress without retaining provider rows.
     *
     * <p>Empty snapshots are valid before assignment and for idle readers.
     */
    @Override
    public List<FacebookPagesSplit> snapshotState(long checkpointId) {
        synchronized (checkpoint) {
            return progress == null ? List.of() : List.of(progress.copy());
        }
    }

    /**
     * Assigns or restores the single scan within its original account and resource scope.
     *
     * <p>Terminal restoration is recognized before submitting any network work.
     */
    @Override
    public void addSplits(List<FacebookPagesSplit> splits) {
        synchronized (checkpoint) {
            if (splits.isEmpty()) {
                return;
            }
            if (splits.size() != 1 || progress != null || context.getIndexOfSubtask() != 0) {
                throw new FacebookPagesException("invalid checkpoint split assignment");
            }
            FacebookPagesSplit split = splits.get(0);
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
     * Cancels the active exchange and makes future polls quiescent.
     *
     * <p>The transport closes its socket before the pending future is interrupted.
     */
    @Override
    public void cancel() {
        synchronized (lifecycle) {
            closed = true;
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
    }

    @Override
    public void close() {
        cancel();
    }
}
