/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.seatunnel.connectors.seatunnel.sendgrid;

import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.common.source.AbstractSingleSplitReader;
import org.apache.seatunnel.connectors.seatunnel.common.source.SingleSplitReaderContext;

import java.io.IOException;
import java.time.Instant;
import java.util.concurrent.TimeUnit;

/**
 * Reads the whole configured window page by page with plain offset stepping.
 *
 * <p>Delivery semantics: bounded, single split, no persisted source state. A restart re-reads the
 * whole window from offset 0 (at-least-once; rows re-emitted before a failure can reappear, and
 * each carries its {@code email} plus {@code created} for downstream dedup). Because this is offset
 * pagination over a mutable list, rows inserted or removed mid-walk can shift a page boundary -
 * duplicates are allowed by the semantics, and skips are recovered by re-running a narrower window;
 * the connector never relies on ordering.
 */
final class SendGridSourceReader extends AbstractSingleSplitReader<SeaTunnelRow> {
    /** Retry-After is honored but capped, so a hostile header cannot stall a job indefinitely. */
    static final long MAX_RETRY_WAIT_MS = 60000L;

    private final SendGridConfig config;
    private final SingleSplitReaderContext context;
    private final Object cancellation = new Object();
    private volatile boolean closed;
    private volatile SendGridHttpTransport transport;
    /** Window upper bound, fixed once at open when end_date is omitted. */
    private volatile Instant end;

    SendGridSourceReader(SendGridConfig config, SingleSplitReaderContext context) {
        this(config, context, null);
    }

    SendGridSourceReader(
            SendGridConfig config,
            SingleSplitReaderContext context,
            SendGridHttpTransport transport) {
        this.config = config;
        this.context = context;
        this.transport = transport;
    }

    @Override
    public void open() throws IOException {
        synchronized (cancellation) {
            if (closed) {
                throw SendGridPage.failure("reader is closed");
            }
            if (transport == null) {
                transport = new SendGridHttpTransport(config);
            }
            Instant configured = config.getConfiguredEnd();
            end = configured == null ? Instant.now() : configured;
        }
    }

    @Override
    public void internalPollNext(Collector<SeaTunnelRow> output) throws Exception {
        checkActive();
        SendGridResource resource = config.getResource();
        long startEpoch = config.getStart().getEpochSecond();
        long endEpoch = end.getEpochSecond();
        int pageSize = config.getPageSize();
        long offset = 0;
        long emitted = 0;
        int pageIndex = 0;
        while (true) {
            checkActive();
            SendGridHttpTransport.Response response =
                    fetch(resource.pageRequest(startEpoch, endEpoch, pageSize, offset), pageIndex);
            SendGridPage page;
            try {
                page =
                        SendGridPage.parse(
                                response.body, resource, config.getTable().getSeaTunnelRowType());
            } catch (IOException e) {
                throw pageFailure(pageIndex, e);
            }
            // Reject the whole page before any of its rows reaches the collector, so an over-limit
            // page never leaks partially into a non-transactional sink.
            if (page.rows.size() > config.getMaxRecords() - emitted) {
                throw SendGridPage.failure(
                        "the "
                                + resource.getName()
                                + " window exceeded max_records ("
                                + config.getMaxRecords()
                                + "); narrow the window or raise the bound");
            }
            for (SeaTunnelRow row : page.rows) {
                checkActive();
                output.collect(row);
            }
            emitted += page.rows.size();
            if (page.rows.size() < pageSize) {
                break;
            }
            offset += pageSize;
            pageIndex++;
        }
        checkActive();
        context.signalNoMoreElement();
    }

    /**
     * One request with the bounded retry policy: 429 and 5xx are retried honoring Retry-After
     * (capped), other 4xx fail immediately because retrying cannot fix a wrong request, and every
     * wait is interruptible. Failure messages report the HTTP status and the provider's bounded
     * error summary; provider response text is never copied into job diagnostics. An IOException
     * raised while the reader is closed surfaces as a cancellation, not a transport failure.
     */
    private SendGridHttpTransport.Response fetch(String request, int pageIndex) throws IOException {
        int attempt = 0;
        while (true) {
            checkActive();
            SendGridHttpTransport.Response response;
            try {
                response = transport.get(request);
            } catch (IOException e) {
                // A close from another thread tightens the in-flight read to a 1 ms gap,
                // so the blocked read surfaces as an IOException almost immediately; a closed
                // reader turns it into a cancellation instead of a retried transport failure.
                checkActive();
                if (attempt >= config.getRetries()) {
                    throw pageFailure(pageIndex, e);
                }
                awaitRetry(attempt++, null);
                continue;
            }
            if (response.status == 200) {
                return response;
            }
            String detail = SendGridPage.errorSummary(response.body);
            boolean transientStatus = response.status == 429 || response.status >= 500;
            if (!transientStatus) {
                throw SendGridPage.failure(
                        "the "
                                + config.getResource().getName()
                                + " request failed with HTTP "
                                + response.status
                                + " ("
                                + detail
                                + "); the request itself is wrong, retrying cannot fix it");
            }
            if (attempt >= config.getRetries()) {
                throw SendGridPage.failure(
                        "the "
                                + config.getResource().getName()
                                + " request at page "
                                + pageIndex
                                + " gave up after "
                                + (attempt + 1)
                                + " attempts (last HTTP "
                                + response.status
                                + "; "
                                + detail
                                + "); re-running the job restarts the whole window from the first page");
            }
            awaitRetry(attempt++, response.retryAfter);
        }
    }

    /**
     * The retry delay: Retry-After delta-seconds when present, else a bounded exponential backoff
     * (1s, 2s, 4s, ...); the result is always capped so a hostile header cannot stall the job.
     */
    static long retryDelayMs(int attempt, String retryAfter) {
        long wait = 1000L << Math.min(attempt, 6);
        if (retryAfter != null) {
            try {
                long seconds = Long.parseLong(retryAfter.trim());
                if (seconds > 0) {
                    // Clamp at the second resolution before scaling, so an oversized header cannot
                    // overflow the millisecond conversion before the final cap below.
                    wait = Math.min(seconds, MAX_RETRY_WAIT_MS / 1000L) * 1000L;
                }
            } catch (NumberFormatException e) {
                // Unparsable header: fall back to the exponential backoff instead of failing here.
            }
        }
        return Math.min(wait, MAX_RETRY_WAIT_MS);
    }

    /** Waits before the next attempt, interruptible and ending early once the reader is closed. */
    private void awaitRetry(int attempt, String retryAfter) throws IOException {
        long wait = retryDelayMs(attempt, retryAfter);
        long until = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(wait);
        synchronized (cancellation) {
            while (!closed && System.nanoTime() < until) {
                try {
                    TimeUnit.NANOSECONDS.timedWait(cancellation, until - System.nanoTime());
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw SendGridPage.failure("the retry wait was interrupted");
                }
            }
        }
        checkActive();
    }

    private void checkActive() throws IOException {
        if (closed || Thread.currentThread().isInterrupted()) {
            throw SendGridPage.failure("the reader was cancelled");
        }
    }

    private IOException pageFailure(int pageIndex, IOException cause) {
        return new IOException(
                "SendGrid failed reading the "
                        + config.getResource().getName()
                        + " window ["
                        + config.getStart()
                        + ", "
                        + end
                        + "] at page "
                        + pageIndex
                        + ": "
                        + cause.getMessage(),
                cause);
    }

    @Override
    public void close() throws IOException {
        synchronized (cancellation) {
            closed = true;
            cancellation.notifyAll();
            if (transport != null) {
                transport.close();
            }
        }
    }
}
