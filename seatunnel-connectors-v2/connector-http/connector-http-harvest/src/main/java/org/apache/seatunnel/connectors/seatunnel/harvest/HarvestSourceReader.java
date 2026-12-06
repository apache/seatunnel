/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.seatunnel.connectors.seatunnel.harvest;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;

import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.common.source.AbstractSingleSplitReader;
import org.apache.seatunnel.connectors.seatunnel.common.source.SingleSplitReaderContext;
import org.apache.seatunnel.format.json.JsonDeserializationSchema;

import org.apache.http.Header;
import org.apache.http.HttpEntity;
import org.apache.http.client.config.RequestConfig;
import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.client.methods.HttpGet;
import org.apache.http.client.utils.URIBuilder;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.impl.client.HttpClients;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.time.Clock;
import java.time.Duration;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

/** Reads one page at a time; network waits never hold the checkpoint lock. */
final class HarvestSourceReader extends AbstractSingleSplitReader<SeaTunnelRow> {
    private static final int RESPONSE_BUFFER_SIZE = 8192;

    private final HarvestSourceConfig config;
    private final SingleSplitReaderContext context;
    private final JsonDeserializationSchema deserializer;
    private final Clock clock;
    private final Sleeper sleeper;
    // HTTP calls and collector callbacks never hold this monitor, so cancel can always proceed.
    private final Object lifecycle = new Object();
    private volatile boolean closed;
    private CloseableHttpClient client;
    private HttpGet activeRequest;
    private ExecutorService requestExecutor;
    private Future<JsonNode> activeRead;
    // Page offsets are deliberately not checkpointed: mutable API pages cannot be resumed safely.
    private long page = 1;
    private final CatalogTable table;
    // A restored terminal split signals completion without making another API request.
    private boolean restoredFinished;

    HarvestSourceReader(
            HarvestSourceConfig config, CatalogTable table, SingleSplitReaderContext context) {
        this(config, table, context, Clock.systemUTC(), null);
    }

    HarvestSourceReader(
            HarvestSourceConfig config,
            CatalogTable table,
            SingleSplitReaderContext context,
            Clock clock,
            Sleeper sleeper) {
        this.config = config;
        this.table = table;
        this.context = context;
        this.deserializer = new JsonDeserializationSchema(table, false, false);
        this.clock = clock;
        this.sleeper = sleeper == null ? Thread::sleep : sleeper;
    }

    /** Configures request timeouts; redirects and implicit transport retries remain disabled. */
    @Override
    public void open() throws IOException {
        synchronized (lifecycle) {
            if (closed) {
                throw failure("reader is closed");
            }
            if (client == null) {
                RequestConfig request =
                        RequestConfig.custom()
                                .setConnectTimeout(config.connectTimeout)
                                .setConnectionRequestTimeout(config.connectTimeout)
                                .setSocketTimeout(config.socketTimeout)
                                .build();
                // Never forward credentials to a redirect or retry an ambiguous transport failure.
                client =
                        HttpClients.custom()
                                .setDefaultRequestConfig(request)
                                .disableRedirectHandling()
                                .disableAutomaticRetries()
                                .build();
                requestExecutor = Executors.newSingleThreadExecutor();
            }
        }
    }

    /**
     * Fetches and converts a page outside the checkpoint lock, then emits it under that lock.
     * Completion is recorded only after every row is collected; failed unfinished reads replay from
     * page one on recovery, so partially collected pages may be emitted again.
     */
    @Override
    public void pollNext(Collector<SeaTunnelRow> output) throws Exception {
        if (closed || noMoreSplits) {
            return;
        }
        if (restoredFinished) {
            synchronized (output.getCheckpointLock()) {
                finish();
            }
            return;
        }
        JsonNode response = readPageInterruptibly();
        JsonNode entries = response.get("time_entries");
        JsonNode current = response.get("page");
        JsonNode next = response.get("next_page");
        if (entries == null
                || !entries.isArray()
                || current == null
                || !current.isIntegralNumber()
                || !current.canConvertToLong()
                || current.longValue() != page
                || next == null) {
            throw failure("invalid time_entries, page or next_page in response");
        }
        if (!next.isNull()
                && (!next.isIntegralNumber()
                        || !next.canConvertToLong()
                        || page == Long.MAX_VALUE
                        || next.longValue() != page + 1)) {
            throw failure("next_page must advance by one");
        }
        if (entries.size() > config.pageSize) {
            throw failure("time_entries exceeds page_size");
        }
        List<SeaTunnelRow> rows = new ArrayList<>(entries.size());
        for (JsonNode entry : entries) {
            if (!entry.isObject()) {
                throw failure("time_entries must contain JSON objects");
            }
            try {
                SeaTunnelRow row = deserializer.convertToRowData(entry);
                deserializer.setCollectorTablePath(row, table);
                rows.add(row);
            } catch (RuntimeException e) {
                // Conversion exceptions can include record contents or echoed credentials.
                throw failure("time entry does not match the configured schema");
            }
        }
        synchronized (output.getCheckpointLock()) {
            for (SeaTunnelRow row : rows) {
                if (closed) {
                    return;
                }
                output.collect(row);
            }
            if (closed) {
                return;
            }
            if (next.isNull()) {
                finish();
            } else {
                page = next.longValue();
            }
        }
    }

    /**
     * Encodes version 1 and the finished flag; credentials and mutable page offsets are excluded.
     */
    @Override
    protected byte[] snapshotStateToBytes(long checkpointId) {
        return new byte[] {1, (byte) ((noMoreSplits || restoredFinished) ? 1 : 0)};
    }

    /** Validates the two-byte state; unfinished splits replay from the initial page. */
    @Override
    protected void restoreState(byte[] state) {
        if (state.length != 2 || state[0] != 1 || (state[1] != 0 && state[1] != 1)) {
            throw new IllegalArgumentException("Invalid Harvest reader checkpoint state");
        }
        restoredFinished = state[1] == 1;
    }

    /**
     * Flink interrupts its task before closing the reader. Classic HTTP socket reads ignore that
     * interrupt, so wait off the I/O thread and route interruption through the same abort lifecycle
     * as an explicit cancel. Only the polling thread emits rows or advances the page.
     */
    private JsonNode readPageInterruptibly() throws Exception {
        if (Thread.currentThread().isInterrupted()) {
            throw new InterruptedException("Harvest page read interrupted");
        }
        Future<JsonNode> read;
        synchronized (lifecycle) {
            ensureOpen();
            read = requestExecutor.submit(this::requestPage);
            activeRead = read;
        }
        try {
            JsonNode response = read.get();
            if (Thread.currentThread().isInterrupted()) {
                throw new InterruptedException("Harvest page read interrupted");
            }
            return response;
        } catch (InterruptedException e) {
            try {
                close();
            } catch (IOException cleanupFailure) {
                e.addSuppressed(cleanupFailure);
            } finally {
                Thread.currentThread().interrupt();
            }
            throw e;
        } catch (CancellationException e) {
            throw failure("reader is closed");
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            if (cause instanceof Exception) {
                throw (Exception) cause;
            }
            throw (Error) cause;
        } finally {
            synchronized (lifecycle) {
                activeRead = null;
            }
        }
    }

    /**
     * Requests the current page, retrying only explicit transient HTTP statuses within configured
     * limits. Responses are closed before sleeping, and neither requests nor waits hold the
     * checkpoint lock.
     */
    private JsonNode requestPage() throws Exception {
        URIBuilder uri = new URIBuilder(config.endpoint);
        uri.addParameter("page", Long.toString(page));
        uri.addParameter("per_page", Integer.toString(config.pageSize));
        for (Map.Entry<String, String> filter : config.filters.entrySet()) {
            uri.addParameter(filter.getKey(), filter.getValue());
        }
        long localDelay = config.backoff;
        for (int attempt = 0; ; attempt++) {
            if (Thread.currentThread().isInterrupted()) {
                throw new InterruptedException("Harvest page read interrupted");
            }
            HttpGet request = new HttpGet(uri.build());
            request.setHeader("Authorization", "Bearer " + config.accessToken);
            request.setHeader("Harvest-Account-Id", config.accountId);
            request.setHeader("User-Agent", "Apache SeaTunnel (https://seatunnel.apache.org/)");
            request.setHeader("Accept", "application/json");
            CloseableHttpClient current;
            synchronized (lifecycle) {
                ensureOpen();
                activeRequest = request;
                current = client;
            }
            long delay;
            try (CloseableHttpResponse response = current.execute(request)) {
                int status = response.getStatusLine().getStatusCode();
                if (status == 200) {
                    byte[] body = readResponse(response.getEntity(), request);
                    try {
                        JsonNode json = deserializer.deserializeToJsonNode(body);
                        if (json == null || !json.isObject()) {
                            throw failure("expected a JSON object");
                        }
                        return json;
                    } catch (IOException | RuntimeException e) {
                        throw failure("invalid JSON response");
                    }
                }
                if (!retryable(status) || attempt >= config.retries) {
                    throw failure("HTTP " + status + " after " + (attempt + 1) + " attempt(s)");
                }
                Header retryAfter = response.getFirstHeader("Retry-After");
                delay = Math.max(localDelay, retryAfterMillis(retryAfter));
                if (delay > config.maxDelay) {
                    throw failure("Retry-After exceeds max_retry_delay_ms");
                }
            } finally {
                synchronized (lifecycle) {
                    activeRequest = null;
                }
                request.releaseConnection();
            }
            // Close each response before waiting so the connection is never held during backoff.
            try {
                sleeper.sleep(delay);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw e;
            }
            localDelay = Math.min((long) config.maxDelay, localDelay * 2);
        }
    }

    /** Bounds decoded bytes, including compressed and chunked responses, before JSON allocation. */
    private byte[] readResponse(HttpEntity entity, HttpGet request) throws IOException {
        if (entity == null) {
            throw failure("empty HTTP response");
        }
        if (entity.getContentLength() > config.maxResponseBytes) {
            request.abort();
            throw failure("response exceeds max_response_bytes");
        }
        try (InputStream input = entity.getContent()) {
            ByteArrayOutputStream body = new ByteArrayOutputStream();
            byte[] buffer = new byte[RESPONSE_BUFFER_SIZE];
            int count;
            // Keep reads positive: readNBytes may issue a zero-length read that waits for the next
            // HTTP chunk even after the byte limit has already been exceeded.
            while ((count =
                            input.read(
                                    buffer,
                                    0,
                                    Math.min(
                                            buffer.length,
                                            config.maxResponseBytes - body.size() + 1)))
                    != -1) {
                if (count > config.maxResponseBytes - body.size()) {
                    // Abort before stream close so it cannot drain an unbounded body.
                    request.abort();
                    throw failure("response exceeds max_response_bytes");
                }
                body.write(buffer, 0, count);
            }
            return body.toByteArray();
        }
    }

    /**
     * Parses seconds or an HTTP date. Overflow exceeds the retry limit; malformed headers use the
     * configured local backoff, as documented for this connector.
     */
    private long retryAfterMillis(Header header) {
        if (header == null) {
            return 0;
        }
        String value = header.getValue().trim();
        if (value.matches("[0-9]+")) {
            try {
                return Math.multiplyExact(Long.parseLong(value), 1000L);
            } catch (ArithmeticException | NumberFormatException e) {
                return Long.MAX_VALUE;
            }
        }
        try {
            return Math.max(
                    0,
                    Duration.between(
                                    clock.instant(),
                                    ZonedDateTime.parse(value, DateTimeFormatter.RFC_1123_DATE_TIME)
                                            .toInstant())
                            .toMillis());
        } catch (DateTimeParseException | ArithmeticException e) {
            // Harvest documents seconds; malformed headers explicitly use local backoff.
            return 0;
        }
    }

    private static boolean retryable(int status) {
        return status == 429 || status == 500 || status == 502 || status == 503 || status == 504;
    }

    private IOException failure(String reason) {
        return new IOException("Harvest time_entries page " + page + ": " + reason);
    }

    /** Records successful completion only while the reader is still active. */
    private void finish() {
        synchronized (lifecycle) {
            if (closed) {
                return;
            }
            noMoreSplits = true;
        }
        // A downstream acknowledgement must not prevent cancellation from acquiring lifecycle.
        context.signalNoMoreElement();
    }

    private void ensureOpen() throws IOException {
        if (closed || client == null) {
            throw failure("reader is not open");
        }
    }

    /** Implements the engine's cancellation hook without marking the split as finished. */
    @Override
    public void cancel() {
        try {
            close();
        } catch (IOException e) {
            throw new IllegalStateException("Harvest reader could not close its HTTP client");
        }
    }

    /** Aborts in-flight I/O and wakes retry waits; repeated cleanup cannot reopen the reader. */
    @Override
    public void close() throws IOException {
        CloseableHttpClient current;
        ExecutorService executor;
        synchronized (lifecycle) {
            closed = true;
            if (activeRequest != null) {
                activeRequest.abort();
            }
            if (activeRead != null) {
                activeRead.cancel(true);
            }
            current = client;
            client = null;
            executor = requestExecutor;
            requestExecutor = null;
        }
        if (executor != null) {
            executor.shutdownNow();
        }
        if (current != null) {
            current.close();
        }
    }

    @FunctionalInterface
    interface Sleeper {
        void sleep(long millis) throws InterruptedException;
    }
}
