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

package org.apache.seatunnel.connectors.seatunnel.adjust;

import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import java.math.BigDecimal;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.LocalDate;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;

import static org.apache.seatunnel.connectors.seatunnel.adjust.AdjustReportClient.problem;

/**
 * Prepares one complete daily report off-lock and accepts at most one row per poll.
 * Collector-before-state locking commits each accepted prefix together with its checkpoint state.
 */
final class AdjustReader implements SourceReader<SeaTunnelRow, AdjustScan> {
    private final Context context;
    private final AdjustReportPlan plan;
    private final AdjustReportClient client;
    private final AdjustReportRows rows;
    // Snapshot/addSplits use this monitor; publication always acquires the collector monitor first.
    private final Object checkpoint = new Object();
    private final ExecutorService reports =
            Executors.newSingleThreadExecutor(
                    task -> {
                        Thread thread = new Thread(task, "seatunnel-adjust-report");
                        thread.setDaemon(true);
                        return thread;
                    });

    private volatile boolean cancelled;
    private volatile Future<PreparedDay> pending;
    private AdjustScan scan;
    private PreparedDay prepared;
    private long deadline;
    private boolean finished;

    AdjustReader(Context context, AdjustReportPlan plan, String tableId) {
        this.context = context;
        this.plan = plan;
        client = new AdjustReportClient(plan);
        rows = new AdjustReportRows(plan, tableId);
    }

    @Override
    public void open() {}

    /**
     * Fetches and validates outside checkpoint monitors, then yields after one accepted record. A
     * downstream collect can still block; the quantum permits native handoff between records.
     */
    @Override
    public void pollNext(Collector<SeaTunnelRow> collector) throws Exception {
        if (cancelled || finished) {
            return;
        }
        AdjustScan position;
        synchronized (checkpoint) {
            position = scan;
        }
        if (position == null) {
            Thread.sleep(10);
        } else if (position.finished()) {
            finished = true;
            context.signalNoMoreElement();
        } else if (pending == null) {
            request(position.next);
        } else if (pending.isDone()) {
            publish(collector);
        } else {
            if (System.nanoTime() - deadline >= 0) {
                cancel();
                throw problem("report day deadline exceeded");
            }
            Thread.sleep(10);
        }
    }

    /**
     * Returns detached immutable progress under the private state monitor; no report rows or token
     * enter checkpoint state, only the original bounds, accepted count and whole-day digest.
     */
    @Override
    public List<AdjustScan> snapshotState(long checkpointId) {
        synchronized (checkpoint) {
            return scan == null ? Collections.emptyList() : Collections.singletonList(scan.copy());
        }
    }

    /**
     * Admits one identity-bound immutable scan and detaches its digest from deserialized input.
     * Restored accepted progress is retained until the full fetched day has been revalidated.
     */
    @Override
    public void addSplits(List<AdjustScan> splits) {
        synchronized (checkpoint) {
            for (AdjustScan restored : splits) {
                if (scan != null || !plan.signature().equals(restored.signature)) {
                    throw AdjustReportPlan.invalid("received an incompatible report scan");
                }
                scan = restored.copy();
            }
        }
    }

    /**
     * No external commit is deferred to completion: accepted rows already update immutable state.
     * The source therefore acknowledges completion without a provider-side action.
     */
    @Override
    public void notifyCheckpointComplete(long checkpointId) {}

    @Override
    public void handleNoMoreSplits() {
        // The assigned split, including a restored terminal split, defines the scan's end.
    }

    /**
     * Makes cancellation sticky and aborts the owned raw socket without either checkpoint monitor.
     * The next publication check prevents any further collect after the current in-flight collect.
     */
    @Override
    public void cancel() {
        cancelled = true;
        client.close();
        Future<PreparedDay> request = pending;
        if (request != null) {
            request.cancel(true);
        }
        reports.shutdownNow();
    }

    @Override
    public void close() {
        cancel();
    }
    /**
     * Owns one fetch/validation/hash task with a single elapsed budget, retaining restored progress
     * until successful collection rather than resetting it when the request is launched.
     */
    private void request(LocalDate day) throws AdjustReportClient.ReportFailure {
        long due = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(plan.timeoutMillis);
        deadline = due;
        try {
            pending =
                    reports.submit(
                            () -> {
                                List<SeaTunnelRow> result =
                                        rows.convert(day, client.fetch(day, due));
                                PreparedDay dayResult = new PreparedDay(result, digest(result));
                                AdjustReportClient.remainingMillis(due);
                                return dayResult;
                            });
        } catch (RejectedExecutionException e) {
            if (!cancelled) {
                throw problem("could not start report request");
            }
        }
    }

    /**
     * Admits the entire restored response before emitting a suffix, including empty/204 responses.
     * Successful collection precedes durable prefix advancement; the final row clears it
     * atomically.
     */
    private void publish(Collector<SeaTunnelRow> collector) throws Exception {
        if (prepared == null) {
            PreparedDay result;
            try {
                result = pending.get();
            } catch (ExecutionException e) {
                if (e.getCause() instanceof AdjustReportClient.ReportFailure) {
                    throw (AdjustReportClient.ReportFailure) e.getCause();
                }
                throw problem("report request failed");
            } catch (CancellationException e) {
                if (cancelled) {
                    return;
                }
                throw problem("report request was cancelled");
            }
            if (!scan.matches(result.records.size(), result.digest)) {
                throw problem("checkpointed report day changed");
            }
            prepared = result;
        }
        synchronized (collector.getCheckpointLock()) {
            synchronized (checkpoint) {
                if (cancelled) {
                    return;
                }
                if (scan.acceptedRows < prepared.records.size()) {
                    collector.collect(prepared.records.get(scan.acceptedRows));
                    scan = scan.accept(prepared.digest);
                }
                if (scan.acceptedRows == prepared.records.size()) {
                    scan = scan.advance();
                    prepared = null;
                    pending = null;
                }
            }
        }
    }

    /**
     * Hashes every converted row, including an unaccepted tail, without charset replacement.
     * Type/null tags, counts and explicit UTF-16 code units frame the exact ordered output values.
     */
    private static byte[] digest(List<SeaTunnelRow> records) {
        MessageDigest hash;
        try {
            hash = MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is unavailable", e);
        }
        integer(hash, records.size());
        for (SeaTunnelRow record : records) {
            integer(hash, record.getArity());
            for (int i = 0; i < record.getArity(); i++) {
                Object field = record.getField(i);
                if (field == null) {
                    hash.update((byte) 0);
                    continue;
                }
                hash.update(
                        (byte) (field instanceof LocalDate ? 1 : field instanceof String ? 2 : 3));
                String text =
                        field instanceof BigDecimal
                                ? ((BigDecimal) field).toPlainString()
                                : field.toString();
                integer(hash, text.length());
                for (int j = 0; j < text.length(); j++) {
                    char unit = text.charAt(j);
                    hash.update((byte) (unit >>> 8));
                    hash.update((byte) unit);
                }
            }
        }
        return hash.digest();
    }

    private static void integer(MessageDigest hash, int value) {
        hash.update((byte) (value >>> 24));
        hash.update((byte) (value >>> 16));
        hash.update((byte) (value >>> 8));
        hash.update((byte) value);
    }

    /**
     * A single worker-owned, fully validated day whose bounded digest covers all converted rows.
     * Publication retains it across polls without refetching or rebuilding accepted output.
     */
    private static final class PreparedDay {
        private final List<SeaTunnelRow> records;
        private final byte[] digest;

        private PreparedDay(List<SeaTunnelRow> records, byte[] digest) {
            this.records = records;
            this.digest = digest;
        }
    }
}
