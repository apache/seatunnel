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

package org.apache.seatunnel.connectors.seatunnel.coingeckocoins;

import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.coingeckocoins.CoinGeckoCoinsConfig.Plan;
import org.apache.seatunnel.connectors.seatunnel.coingeckocoins.CoinGeckoCoinsConfig.Resource;
import org.apache.seatunnel.connectors.seatunnel.coingeckocoins.CoinGeckoCoinsJson.Failure;
import org.apache.seatunnel.connectors.seatunnel.coingeckocoins.CoinGeckoCoinsSource.Split;

import java.io.IOException;
import java.time.Clock;
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Reads one chart or a frozen sequence of individual UTC history dates.
 *
 * <p>Each provider response is one complete record. Publication and the next pending date change
 * together under the checkpoint lock.
 */
final class CoinGeckoCoinsReader implements SourceReader<SeaTunnelRow, Split> {
    private static final LocalTime SNAPSHOT_READY = LocalTime.of(0, 50);

    private final CoinGeckoCoinsConfig config;
    private final Context context;
    private final String table;
    private final Clock clock;
    private final CoinGeckoCoinsHttp http;
    private final Object progress = new Object();
    private final AtomicBoolean closed = new AtomicBoolean();
    private final ExecutorService worker =
            Executors.newSingleThreadExecutor(
                    action -> {
                        Thread thread = new Thread(action, "seatunnel-coingecko-coins-reader");
                        thread.setDaemon(true);
                        return thread;
                    });

    private volatile Future<String> pending;
    private volatile boolean noMoreSplits;
    private boolean assigned;
    private boolean finished;
    private boolean eof;
    private LocalDate nextDate;
    private LocalDate endDate;

    CoinGeckoCoinsReader(CoinGeckoCoinsConfig config, Context context, String table) {
        this(config, context, table, Clock.systemUTC());
    }

    CoinGeckoCoinsReader(CoinGeckoCoinsConfig config, Context context, String table, Clock clock) {
        this.config = config;
        this.context = context;
        this.table = table;
        this.clock = clock;
        http = new CoinGeckoCoinsHttp(config);
    }

    @Override
    public void open() {}

    /**
     * Publishes a validated root object and commits its matching progress atomically.
     *
     * <p>Terminal assignments and exhausted workers without a split complete without a request.
     */
    @Override
    public void pollNext(Collector<SeaTunnelRow> collector) throws IOException {
        synchronized (collector.getCheckpointLock()) {
            synchronized (progress) {
                if (closed.get() || eof) {
                    return;
                }
                if (finished || !assigned && noMoreSplits) {
                    eof = true;
                    context.signalNoMoreElement();
                    return;
                }
                if (assigned) {
                    try {
                        poll(collector);
                    } catch (Failure error) {
                        if (!closed.get()) {
                            throw new IOException(
                                    "CoinGecko Coins resource "
                                            + config.resource.id
                                            + ": "
                                            + error.getMessage());
                        }
                    }
                }
            }
        }
    }

    private void poll(Collector<SeaTunnelRow> collector) throws Failure {
        if (config.resource == Resource.HISTORY && nextDate == null) {
            initializeHistory();
            if (finished) {
                return;
            }
        }
        if (pending == null) {
            String target = config.target(nextDate);
            try {
                pending =
                        worker.submit(() -> CoinGeckoCoinsJson.project(http.fetch(target), config));
            } catch (RejectedExecutionException ignored) {
                throw CoinGeckoCoinsJson.failure("retrieval canceled");
            }
        }
        if (!pending.isDone()) {
            return;
        }
        String data = result(pending);
        pending = null;
        if (closed.get()) {
            return;
        }
        SeaTunnelRow row =
                new SeaTunnelRow(
                        new Object[] {
                            config.coinId,
                            nextDate == null ? null : nextDate.toString(),
                            config.currency,
                            data
                        });
        row.setTableId(table);
        collector.collect(row);
        if (config.resource == Resource.MARKET_CHART || nextDate.equals(endDate)) {
            finish();
        } else {
            nextDate = nextDate.plusDays(1);
        }
    }

    /**
     * Chooses the last published midnight snapshot once, before issuing the first date request.
     *
     * <p>Restored ranges carry their own frozen upper bound and skip this initialization.
     */
    private void initializeHistory() throws Failure {
        OffsetDateTime utc = clock.instant().atOffset(ZoneOffset.UTC);
        LocalDate today = utc.toLocalDate();
        LocalDate latest = today.minusDays(utc.toLocalTime().isBefore(SNAPSHOT_READY) ? 2 : 1);
        if (config.end != null && config.end.isAfter(latest)) {
            throw CoinGeckoCoinsJson.failure(
                    "end_date is later than the latest published UTC snapshot");
        }
        LocalDate last = config.end == null ? latest : config.end;
        if (last.isBefore(config.start)) {
            finish();
            return;
        }
        if (config.plan != Plan.PRO
                && config.start.isBefore(today.minusDays(CoinGeckoCoinsConfig.FREE_HISTORY_DAYS))) {
            throw CoinGeckoCoinsJson.failure(
                    "start_date exceeds the public and demo 365-day history window");
        }
        if (CoinGeckoCoinsConfig.historyDays(config.start, last) > config.maxHistoryDays) {
            throw CoinGeckoCoinsJson.failure("history range exceeds max_history_days");
        }
        nextDate = config.start;
        endDate = last;
    }

    private void finish() {
        finished = true;
        nextDate = null;
        endDate = null;
    }

    private static String result(Future<String> task) throws Failure {
        try {
            return task.get();
        } catch (InterruptedException ignored) {
            Thread.currentThread().interrupt();
            throw CoinGeckoCoinsJson.failure("retrieval canceled");
        } catch (CancellationException ignored) {
            throw CoinGeckoCoinsJson.failure("retrieval canceled");
        } catch (ExecutionException error) {
            if (error.getCause() instanceof Failure) {
                throw (Failure) error.getCause();
            }
            throw CoinGeckoCoinsJson.failure("retrieval worker failed");
        }
    }

    /**
     * Captures the frozen dates or the terminal marker without provider payload or credentials.
     *
     * <p>The pending request's date has not advanced when its response has yet to publish.
     */
    @Override
    public List<Split> snapshotState(long checkpointId) {
        synchronized (progress) {
            return assigned
                    ? List.of(new Split(config.scope, nextDate, endDate, finished))
                    : List.of();
        }
    }

    /**
     * Validates one assignment before it is eligible for provider I/O.
     *
     * <p>Incompatible credentials, queries or date positions fail during restore.
     */
    @Override
    public void notifyCheckpointComplete(long checkpointId) {
        // HTTP reads have no external acknowledgement; split progress is captured in snapshotState.
    }

    @Override
    public void addSplits(List<Split> splits) {
        if (splits.isEmpty()) {
            return;
        }
        synchronized (progress) {
            if (assigned || splits.size() != 1) {
                throw new IllegalArgumentException(
                        "CoinGecko Coins source: expected one traversal split");
            }
            Split split = splits.get(0);
            validate(config, split);
            nextDate = split.nextDate;
            endDate = split.endDate;
            finished = split.finished;
            assigned = true;
        }
    }

    /**
     * Verifies the saved request scope and the structure of its date position.
     *
     * <p>The wall clock is unnecessary here because accepted bounds are frozen in the split.
     */
    static void validate(CoinGeckoCoinsConfig config, Split split) {
        if (split == null || !config.scope.equals(split.scope)) {
            throw invalidState();
        }
        boolean noDates = split.nextDate == null && split.endDate == null;
        if (split.finished || config.resource == Resource.MARKET_CHART || noDates) {
            if (!noDates) {
                throw invalidState();
            }
            return;
        }
        if (split.nextDate == null
                || split.endDate == null
                || split.nextDate.isBefore(config.start)
                || split.nextDate.isAfter(split.endDate)
                || split.endDate.getYear() > 9999
                || config.end != null && !config.end.equals(split.endDate)
                || CoinGeckoCoinsConfig.historyDays(config.start, split.endDate)
                        > config.maxHistoryDays) {
            throw invalidState();
        }
    }

    private static IllegalArgumentException invalidState() {
        return new IllegalArgumentException(
                "CoinGecko Coins source: checkpoint scope or date position is invalid");
    }

    /**
     * Marks split exhaustion for an unassigned worker.
     *
     * <p>An already assigned worker remains responsible for its saved request range.
     */
    @Override
    public void handleNoMoreSplits() {
        noMoreSplits = true;
    }

    /**
     * Cancels the active transport and wakes retry waits independently of checkpoints.
     *
     * <p>A blocked response cannot advance the saved date.
     */
    @Override
    public void cancel() {
        if (closed.compareAndSet(false, true)) {
            http.close();
            Future<String> task = pending;
            if (task != null) {
                task.cancel(true);
            }
            worker.shutdownNow();
        }
    }

    @Override
    public void close() {
        cancel();
    }
}
