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

package org.apache.seatunnel.connectors.seatunnel.youtube;

import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.common.source.AbstractSingleSplitReader;
import org.apache.seatunnel.connectors.seatunnel.common.source.SingleSplitReaderContext;

import java.io.IOException;
import java.time.Instant;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * Reads the whole configured listing page by page, following the validated server cursor.
 *
 * <p>Delivery semantics: bounded, single split, no persisted source state. A restart re-reads the
 * whole window from the first page (at-least-once; rows re-emitted before a failure can reappear,
 * and each carries the resource's stable {@code id} for downstream dedup). The page token is only
 * valid inside one server-side listing, so it is never checkpointed as source state.
 */
final class YouTubeSourceReader extends AbstractSingleSplitReader<SeaTunnelRow> {
    /** Retry-After is honored but capped, so a hostile header cannot stall a job indefinitely. */
    static final long MAX_RETRY_WAIT_MS = 60000L;

    /**
     * Upper bound on consecutive empty pages that each still return a fresh cursor. The API never
     * pages like that: it either returns rows with the cursor or ends the listing. A backend that
     * keeps yielding empty pages with new tokens would otherwise run unbounded while the emitted
     * counter stays flat, so the reader stops with a diagnostic instead of trusting the cursor.
     */
    static final int MAX_EMPTY_PAGES = 16;

    private final YouTubeConfig config;
    private final SingleSplitReaderContext context;
    private final Object cancellation = new Object();
    private volatile boolean closed;
    private volatile YouTubeHttpTransport transport;
    /** Every cursor already followed in this run; a repeat is a paging anomaly and fails. */
    private final Set<String> followedCursors = new HashSet<>();
    /** Window upper bound for activities, fixed once at open when end_date is omitted. */
    private volatile Instant end;

    YouTubeSourceReader(YouTubeConfig config, SingleSplitReaderContext context) {
        this(config, context, null);
    }

    YouTubeSourceReader(
            YouTubeConfig config,
            SingleSplitReaderContext context,
            YouTubeHttpTransport transport) {
        this.config = config;
        this.context = context;
        this.transport = transport;
    }

    @Override
    public void open() throws IOException {
        synchronized (cancellation) {
            if (closed) {
                throw YouTubePage.failure("reader is closed");
            }
            if (transport == null) {
                transport = new YouTubeHttpTransport(config);
            }
            Instant configured = config.getConfiguredEnd();
            end = configured == null ? Instant.now() : configured;
        }
    }

    @Override
    public void internalPollNext(Collector<SeaTunnelRow> output) throws Exception {
        checkActive();
        YouTubeResource resource = config.getResource();
        followedCursors.clear();
        String startIso = config.getStart() == null ? null : config.getStart().toString();
        String endIso = resource.supportsWindow() ? end.toString() : null;
        String request =
                resource.pageRequest(
                        config.getChannelId(),
                        config.getPlaylistId(),
                        startIso,
                        endIso,
                        config.getPageSize(),
                        null);
        long emitted = 0;
        int pageIndex = 0;
        int emptyPages = 0;
        while (true) {
            checkActive();
            YouTubeHttpTransport.Response response = fetch(request, pageIndex);
            YouTubePage page;
            try {
                page =
                        YouTubePage.parse(
                                response.body, resource, config.getTable().getSeaTunnelRowType());
            } catch (IOException e) {
                throw pageFailure(pageIndex, e);
            }
            // Reject the whole page before any of its rows reaches the collector, so an over-limit
            // page never leaks partially into a non-transactional sink.
            if (page.rows.size() > config.getMaxRecords() - emitted) {
                throw YouTubePage.failure(
                        "the "
                                + resource.getName()
                                + " listing exceeded max_records ("
                                + config.getMaxRecords()
                                + "); narrow the window or raise the bound");
            }
            if (page.rows.isEmpty()) {
                if (page.nextPageToken != null && ++emptyPages >= MAX_EMPTY_PAGES) {
                    throw YouTubePage.failure(
                            "the "
                                    + resource.getName()
                                    + " listing made no progress across "
                                    + emptyPages
                                    + " consecutive empty pages (stopped at page "
                                    + pageIndex
                                    + "); the server keeps issuing fresh cursors without rows");
                }
            } else {
                emptyPages = 0;
            }
            for (SeaTunnelRow row : page.rows) {
                checkActive();
                output.collect(row);
            }
            emitted += page.rows.size();
            if (page.nextPageToken == null) {
                break;
            }
            if (!followedCursors.add(page.nextPageToken)) {
                throw YouTubePage.failure(
                        "the server returned a repeated nextPageToken for the "
                                + resource.getName()
                                + " listing; the read is stopped at page "
                                + pageIndex
                                + " instead of looping");
            }
            request =
                    resource.pageRequest(
                            config.getChannelId(),
                            config.getPlaylistId(),
                            startIso,
                            endIso,
                            config.getPageSize(),
                            page.nextPageToken);
            pageIndex++;
        }
        checkActive();
        context.signalNoMoreElement();
    }

    /**
     * One request with the bounded retry policy: 429 and 5xx are retried honoring Retry-After
     * (capped), other statuses - including the 403 YouTube answers quota errors with - fail
     * immediately because retrying cannot fix them, and every wait is interruptible. Failure
     * messages report the HTTP status plus the provider's bounded error summary; provider response
     * text is never copied into job diagnostics. An IOException raised while the reader is closed
     * surfaces as a cancellation, not a transport failure.
     */
    private YouTubeHttpTransport.Response fetch(String request, int pageIndex) throws IOException {
        int attempt = 0;
        while (true) {
            checkActive();
            YouTubeHttpTransport.Response response;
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
            String detail = YouTubePage.errorSummary(response.body);
            boolean transientStatus = response.status == 429 || response.status >= 500;
            if (!transientStatus) {
                throw YouTubePage.failure(
                        "the "
                                + config.getResource().getName()
                                + " request failed with HTTP "
                                + response.status
                                + " ("
                                + detail
                                + "); the request itself is wrong or the quota is exhausted, retrying cannot fix it");
            }
            if (attempt >= config.getRetries()) {
                throw YouTubePage.failure(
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
                                + "); re-running the job restarts the whole listing from the first page");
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
                    throw YouTubePage.failure("the retry wait was interrupted");
                }
            }
        }
        checkActive();
    }

    private void checkActive() throws IOException {
        if (closed || Thread.currentThread().isInterrupted()) {
            throw YouTubePage.failure("the reader was cancelled");
        }
    }

    private IOException pageFailure(int pageIndex, IOException cause) {
        StringBuilder scope = new StringBuilder();
        scope.append("the ").append(config.getResource().getName()).append(" listing");
        if (config.getStart() != null) {
            scope.append(" [").append(config.getStart()).append(", ").append(end).append("]");
        }
        return new IOException(
                "YouTube failed reading "
                        + scope
                        + " at page "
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
