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

package org.apache.seatunnel.connectors.seatunnel.pipedrive;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;

import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.common.source.AbstractSingleSplitReader;
import org.apache.seatunnel.connectors.seatunnel.common.source.SingleSplitReaderContext;
import org.apache.seatunnel.format.json.JsonDeserializationSchema;

import org.apache.http.client.config.RequestConfig;
import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.client.methods.HttpGet;
import org.apache.http.client.utils.DateUtils;
import org.apache.http.client.utils.URIBuilder;
import org.apache.http.impl.DefaultConnectionReuseStrategy;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.impl.client.HttpClients;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.text.ParsePosition;
import java.text.SimpleDateFormat;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.Date;
import java.util.HashSet;
import java.util.Locale;
import java.util.Set;
import java.util.TimeZone;

final class PipedriveSourceReader extends AbstractSingleSplitReader<SeaTunnelRow> {
    private static final int MAX_PAGE_BYTES = 32 * 1024 * 1024;
    private final PipedriveConfig config;
    private final SingleSplitReaderContext context;
    private final JsonDeserializationSchema deserializer;
    private final String tableId;
    private final ObjectMapper mapper =
            new ObjectMapper()
                    .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
                    .enable(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY)
                    .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    // Guards client ownership and activeRequest publication/abort; never the collector checkpoint
    // lock. Blocking HTTP runs outside this monitor so close can cancel it and wake retry waits.
    private final Object lifecycle = new Object();
    private volatile boolean closed;
    private CloseableHttpClient client;
    private HttpGet activeRequest;

    PipedriveSourceReader(
            PipedriveConfig config, CatalogTable table, SingleSplitReaderContext context) {
        this.config = config;
        this.context = context;
        deserializer = new JsonDeserializationSchema(table, false, false);
        tableId = table.getTablePath().toString();
    }

    /** Opens an interruptible client with redirects and implicit transport retries disabled. */
    @Override
    public void open() throws IOException {
        synchronized (lifecycle) {
            if (closed) {
                throw new IOException("Pipedrive reader is closed");
            }
            if (client == null) {
                RequestConfig timeouts =
                        RequestConfig.custom()
                                .setConnectTimeout(config.timeoutMs)
                                .setSocketTimeout(config.timeoutMs)
                                .setConnectionRequestTimeout(config.timeoutMs)
                                .setRedirectsEnabled(false)
                                .build();
                client =
                        HttpClients.custom()
                                .setDefaultRequestConfig(timeouts)
                                .setConnectionReuseStrategy(
                                        (response, context) ->
                                                response.getStatusLine().getStatusCode() < 400
                                                        && DefaultConnectionReuseStrategy.INSTANCE
                                                                .keepAlive(response, context))
                                .disableRedirectHandling()
                                .disableAutomaticRetries()
                                .disableCookieManagement()
                                .build();
            }
        }
    }

    /**
     * Reads a single batch. The empty checkpoint split deliberately replays from the first page: an
     * API cursor is not a durable snapshot of mutable CRM data.
     */
    @Override
    public void pollNext(Collector<SeaTunnelRow> output) throws Exception {
        if (closed || noMoreSplits) {
            return;
        }
        String cursor = null;
        CursorHistory cursors = new CursorHistory();
        while (!closed) {
            JsonNode page = requestPage(cursor);
            JsonNode data = page.get("data");
            JsonNode additional = page.get("additional_data");
            if (!page.path("success").isBoolean() || !page.path("success").booleanValue()) {
                throw new IOException("Pipedrive deals response must contain success=true");
            }
            if (data == null
                    || !data.isArray()
                    || data.size() > config.pageSize
                    || additional == null
                    || !additional.isObject()
                    || !additional.has("next_cursor")) {
                throw new IOException(
                        "Pipedrive deals response must contain a data array and additional_data.next_cursor");
            }
            JsonNode next = additional.get("next_cursor");
            if (!next.isNull() && (!next.isTextual() || next.textValue().trim().isEmpty())) {
                throw new IOException("Pipedrive next_cursor must be a nonempty string or null");
            }
            String nextCursor = next.isNull() ? null : next.textValue();
            if (nextCursor != null) {
                cursors.record(nextCursor);
            }
            // Convert the whole page before emission so a malformed row cannot partially pass it.
            SeaTunnelRow[] rows = new SeaTunnelRow[data.size()];
            for (int i = 0; i < rows.length; i++) {
                if (!data.get(i).isObject()) {
                    throw new IOException("Pipedrive deals must be JSON objects");
                }
                try {
                    rows[i] = deserializer.convertToRowData(data.get(i));
                    rows[i].setTableId(tableId);
                } catch (RuntimeException e) {
                    // Conversion exceptions can include deal data. Report the boundary, not values.
                    throw new IOException("Pipedrive deal does not match the configured schema");
                }
            }
            for (SeaTunnelRow row : rows) {
                synchronized (output.getCheckpointLock()) {
                    if (closed) {
                        return;
                    }
                    output.collect(row);
                }
            }
            if (nextCursor == null) {
                boolean finished;
                synchronized (lifecycle) {
                    finished = !closed;
                    if (finished) {
                        noMoreSplits = true;
                    }
                }
                // A remote acknowledgement must not hold the lock needed by cancel().
                if (finished) {
                    context.signalNoMoreElement();
                }
                return;
            }
            cursor = nextCursor;
        }
    }

    /** Keep exact cycle detection without retaining arbitrary amounts of server-provided data. */
    static final class CursorHistory {
        private static final int MAX_CURSOR_LENGTH = 4096;
        private static final int MAX_CURSORS = 100_000;
        private static final int MAX_TOTAL_LENGTH = 8 * 1024 * 1024;
        private final Set<String> seen = new HashSet<>();
        private int totalLength;

        void record(String cursor) throws IOException {
            if (cursor.length() > MAX_CURSOR_LENGTH) {
                throw new IOException(
                        "Pipedrive next_cursor exceeds "
                                + MAX_CURSOR_LENGTH
                                + " UTF-16 code units");
            }
            if (!StandardCharsets.UTF_8.newEncoder().canEncode(cursor)) {
                throw new IOException("Pipedrive next_cursor must be valid Unicode");
            }
            if (seen.contains(cursor)) {
                throw new IOException("Pipedrive deals pagination repeated a cursor");
            }
            if (seen.size() >= MAX_CURSORS || totalLength + cursor.length() > MAX_TOTAL_LENGTH) {
                throw new IOException(
                        "Pipedrive cursor history limit exceeded; narrow the update time range");
            }
            seen.add(cursor);
            totalLength += cursor.length();
        }
    }

    /**
     * Fetches one page with bounded retries for 429/5xx only. Transport, parsing and permanent
     * status errors fail without exposing response bodies or credentials. Unconsumed responses are
     * aborted before close can drain them; lifecycle publication allows concurrent cancellation.
     */
    private JsonNode requestPage(String cursor) throws Exception {
        for (int attempt = 0; ; attempt++) {
            URIBuilder uri =
                    new URIBuilder(config.dealsUri)
                            .addParameter("limit", Integer.toString(config.pageSize))
                            .addParameter("sort_by", "id")
                            .addParameter("sort_direction", "asc");
            if (cursor != null) {
                uri.addParameter("cursor", cursor);
            }
            if (config.updatedSince != null) {
                uri.addParameter("updated_since", config.updatedSince);
            }
            if (config.updatedUntil != null) {
                uri.addParameter("updated_until", config.updatedUntil);
            }
            HttpGet request = new HttpGet(uri.build());
            request.setHeader("x-api-token", config.token);
            request.setHeader("Accept", "application/json");
            CloseableHttpClient httpClient;
            synchronized (lifecycle) {
                ensureOpen();
                activeRequest = request;
                httpClient = client;
            }
            int status;
            long delay = Math.min(60000L, (long) config.backoffMs << attempt);
            byte[] body = null;
            try (CloseableHttpResponse response = httpClient.execute(request)) {
                status = response.getStatusLine().getStatusCode();
                if (status == 200) {
                    if (response.getEntity() == null) {
                        throw new IOException("Missing response");
                    }
                    try (InputStream in = response.getEntity().getContent()) {
                        boolean consumed = false;
                        try {
                            body = readPage(in);
                            consumed = true;
                        } finally {
                            if (!consumed) {
                                // Entity close can drain an unfinished tail. Abort before close.
                                request.abort();
                            }
                        }
                    }
                } else {
                    if (response.getFirstHeader("Retry-After") != null) {
                        delay =
                                retryDelay(
                                        response.getFirstHeader("Retry-After").getValue(), delay);
                    }
                    // Do not drain an error or redirect body, which may be large or never finish.
                    request.abort();
                }
            } catch (PageSizeLimitException e) {
                // Discard suppressed close errors, which can expose response or request values.
                throw new PageSizeLimitException();
            } catch (IOException | RuntimeException e) {
                // Transport errors can expose URI values. No response/error content is surfaced.
                throw new IOException(
                        "Pipedrive GET deals transport/read failed ("
                                + e.getClass().getSimpleName()
                                + ") or reader was closed");
            } finally {
                synchronized (lifecycle) {
                    activeRequest = null;
                }
                request.releaseConnection();
            }
            if (status == 200) {
                try {
                    JsonNode page = mapper.readTree(body);
                    if (page == null) {
                        throw new IOException("Empty response");
                    }
                    return page;
                } catch (IOException e) {
                    throw new IOException("Pipedrive returned invalid JSON");
                }
            }
            if ((status != 429 && (status < 500 || status > 599)) || attempt >= config.retry) {
                throw new IOException("Pipedrive request failed with HTTP " + status);
            }
            if (delay > 60000) {
                throw new IOException(
                        "Pipedrive HTTP "
                                + status
                                + " Retry-After exceeds the 60-second retry wait limit; retry the batch later");
            }
            synchronized (lifecycle) {
                ensureOpen();
                long deadline = System.nanoTime() + delay * 1_000_000L;
                long remaining;
                while ((remaining = deadline - System.nanoTime()) > 0) {
                    try {
                        lifecycle.wait(Math.max(1, remaining / 1_000_000L));
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new IOException("Pipedrive retry interrupted");
                    }
                    ensureOpen();
                }
            }
        }
    }

    private byte[] readPage(InputStream in) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        byte[] buffer = new byte[8192];
        int n;
        while ((n = in.read(buffer)) != -1) {
            if (out.size() > MAX_PAGE_BYTES - n) {
                throw new PageSizeLimitException();
            }
            out.write(buffer, 0, n);
        }
        return out.toByteArray();
    }

    private static final class PageSizeLimitException extends IOException {
        private PageSizeLimitException() {
            super("Pipedrive page exceeds 32 MiB after decompression; reduce page_size");
        }
    }

    /**
     * Resolves Retry-After seconds or an HTTP date, falling back to the configured backoff only
     * when the header is absent or invalid. Delays above 60 seconds fail instead of retrying early.
     * The caller waits on the lifecycle monitor so cancellation can wake the wait immediately.
     */
    private static long retryDelay(String value, long fallback) {
        try {
            long seconds = Long.parseLong(value);
            return seconds < 0 ? fallback : (seconds > 60 ? 60001 : seconds * 1000L);
        } catch (NumberFormatException e) {
            // An overflowing positive delta is still a server-requested wait, not a short retry.
            if (value.matches("[0-9]+")) {
                return 60001;
            }
            return httpDateDelay(value, fallback);
        }
    }

    /** Accept all three HTTP date formats, but never a valid prefix of a malformed header. */
    private static long httpDateDelay(String value, long fallback) {
        String pattern;
        int comma = value.indexOf(',');
        if (comma < 0) {
            pattern = DateUtils.PATTERN_ASCTIME;
        } else {
            pattern = comma == 3 ? DateUtils.PATTERN_RFC1123 : DateUtils.PATTERN_RFC1036;
        }
        SimpleDateFormat format = new SimpleDateFormat(pattern, Locale.US);
        format.setTimeZone(TimeZone.getTimeZone("GMT"));
        format.setLenient(false);
        ZonedDateTime now = ZonedDateTime.now(ZoneOffset.UTC);
        // RFC 850 two-digit years must not resolve more than 50 years into the future.
        format.set2DigitYearStart(Date.from(now.minusYears(50).toInstant()));
        ParsePosition position = new ParsePosition(0);
        Date date = format.parse(value, position);
        if (date == null || position.getIndex() != value.length()) {
            return fallback;
        }
        return Math.max(0, date.getTime() - now.toInstant().toEpochMilli());
    }

    private void ensureOpen() throws IOException {
        if (closed || client == null) {
            throw new IOException("Pipedrive reader is not open");
        }
    }

    @Override
    public void cancel() {
        try {
            close();
        } catch (IOException e) {
            throw new IllegalStateException("Pipedrive reader could not close its HTTP client");
        }
    }

    /** Abort in-flight I/O and wake retry waits without waiting for the checkpoint lock. */
    @Override
    public void close() throws IOException {
        synchronized (lifecycle) {
            closed = true;
            if (activeRequest != null) {
                activeRequest.abort();
            }
            lifecycle.notifyAll();
            if (client != null) {
                client.close();
            }
        }
    }
}
