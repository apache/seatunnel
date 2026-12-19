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

package org.apache.seatunnel.connectors.seatunnel.openai;

import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.common.source.AbstractSingleSplitReader;
import org.apache.seatunnel.connectors.seatunnel.common.source.SingleSplitReaderContext;

import java.io.IOException;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * Walks the selected list endpoint page by page until has_more=false, a repeated cursor or the
 * max_records bound ends the read. The cursor (after=last_id) is only ever echoed from the previous
 * page of this run and no cursor state is persisted, so a restart re-reads the whole listing
 * (at-least-once).
 */
public class OpenAISourceReader extends AbstractSingleSplitReader<SeaTunnelRow> {
    /** Retry-After is honored but capped, so a hostile header cannot stall a job indefinitely. */
    static final long MAX_RETRY_WAIT_MS = 60000L;

    /**
     * Upper bound on consecutive empty pages that each still return a fresh cursor. The API never
     * pages like that: it either returns records with the cursor or ends the listing. A backend
     * that keeps yielding empty pages with new cursors would otherwise run unbounded while the
     * emitted counter stays flat, so the reader stops with a diagnostic instead of trusting the
     * cursor.
     */
    static final int MAX_EMPTY_PAGES = 16;

    private final OpenAIConfig config;
    private final SingleSplitReaderContext context;
    private final Object cancellation = new Object();
    private volatile boolean closed;
    private volatile OpenAIHttpTransport transport;
    /** Every cursor already followed in this run; a repeat is a paging anomaly and fails. */
    private final Set<String> followedCursors = new HashSet<>();

    OpenAISourceReader(OpenAIConfig config, SingleSplitReaderContext context) {
        this(config, context, null);
    }

    OpenAISourceReader(
            OpenAIConfig config, SingleSplitReaderContext context, OpenAIHttpTransport transport) {
        this.config = config;
        this.context = context;
        this.transport = transport;
    }

    @Override
    public void open() throws IOException {
        synchronized (cancellation) {
            if (closed) {
                throw OpenAIPage.failure("reader is closed");
            }
            if (transport == null) {
                transport = new OpenAIHttpTransport(config);
            }
        }
    }

    @Override
    public void internalPollNext(Collector<SeaTunnelRow> output) throws Exception {
        checkActive();
        OpenAIResource resource = config.getResource();
        followedCursors.clear();
        String request =
                resource.firstPageRequest(
                        config.getPurpose(), config.getPageSize(), config.getOrder());
        long emitted = 0;
        int pageIndex = 0;
        int emptyPages = 0;
        while (true) {
            checkActive();
            OpenAIHttpTransport.Response response = fetch(request, pageIndex);
            OpenAIPage page;
            try {
                page = OpenAIPage.parse(response.body, resource, rowType());
            } catch (IOException e) {
                throw pageFailure(pageIndex, e);
            }
            // Reject the whole page before any of its rows reaches the collector, so an
            // over-limit page never leaks partially into a non-transactional sink.
            if (page.rows.size() > config.getMaxRecords() - emitted) {
                throw OpenAIPage.failure(
                        "the "
                                + resource.getName()
                                + " listing exceeded max_records ("
                                + config.getMaxRecords()
                                + "); narrow the walk or raise the bound");
            }
            for (SeaTunnelRow row : page.rows) {
                checkActive();
                output.collect(row);
            }
            emitted += page.rows.size();
            if (page.rows.isEmpty()) {
                if (page.after != null && ++emptyPages >= MAX_EMPTY_PAGES) {
                    throw OpenAIPage.failure(
                            "the "
                                    + resource.getName()
                                    + " listing made no progress across "
                                    + emptyPages
                                    + " consecutive empty pages (stopped at page "
                                    + pageIndex
                                    + "); the server keeps issuing fresh cursors without records");
                }
            } else {
                emptyPages = 0;
            }
            if (page.after == null) {
                break;
            }
            if (!followedCursors.add(page.after)) {
                throw OpenAIPage.failure(
                        "the server returned a repeated after cursor for the "
                                + resource.getName()
                                + " listing; the read is stopped at page "
                                + pageIndex
                                + " instead of looping");
            }
            request =
                    resource.nextPageRequest(
                            resource.firstPageRequest(
                                    config.getPurpose(), config.getPageSize(), config.getOrder()),
                            page.after);
            pageIndex++;
        }
        checkActive();
        context.signalNoMoreElement();
    }

    private org.apache.seatunnel.api.table.type.SeaTunnelRowType rowType() {
        return config.getTable().getSeaTunnelRowType();
    }

    /**
     * One request with the bounded retry policy: 429 and 5xx are retried honoring Retry-After
     * (capped), other statuses - including the 401/403 OpenAI answers credential problems with -
     * fail immediately because retrying cannot fix them, and every wait is interruptible. Failure
     * messages report the status and the provider's bounded error summary only - never provider
     * response text.
     */
    private OpenAIHttpTransport.Response fetch(String request, int pageIndex) throws IOException {
        int attempt = 0;
        while (true) {
            checkActive();
            OpenAIHttpTransport.Response response;
            try {
                response = transport.get(request);
            } catch (IOException e) {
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
            String detail = OpenAIPage.errorSummary(response.body);
            boolean transientStatus = response.status == 429 || response.status >= 500;
            if (!transientStatus) {
                throw OpenAIPage.failure(
                        "the "
                                + config.getResource().getName()
                                + " request failed with HTTP "
                                + response.status
                                + " ("
                                + detail
                                + "); the request itself or the credential is wrong, retrying cannot fix it");
            }
            if (attempt >= config.getRetries()) {
                throw OpenAIPage.failure(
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
                    throw OpenAIPage.failure("the retry wait was interrupted");
                }
            }
        }
        checkActive();
    }

    private void checkActive() throws IOException {
        if (closed) {
            throw OpenAIPage.failure("the read was cancelled: the reader is closed");
        }
    }

    private IOException pageFailure(int pageIndex, IOException cause) {
        return new IOException(
                "the "
                        + config.getResource().getName()
                        + " request at page "
                        + pageIndex
                        + " failed after transport errors: "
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
