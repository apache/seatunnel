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

package org.apache.seatunnel.connectors.seatunnel.freshdesk;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;

import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.common.source.AbstractSingleSplitReader;
import org.apache.seatunnel.connectors.seatunnel.common.source.SingleSplitReaderContext;
import org.apache.seatunnel.format.json.JsonDeserializationSchema;

import org.apache.http.Header;
import org.apache.http.HttpStatus;
import org.apache.http.NameValuePair;
import org.apache.http.client.config.RequestConfig;
import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.client.methods.HttpGet;
import org.apache.http.client.utils.URIBuilder;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.impl.client.HttpClients;

import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

final class FreshdeskSourceReader extends AbstractSingleSplitReader<SeaTunnelRow> {
    /**
     * Upper bound for deep pagination. A full final page is ambiguous, so fail before emitting it
     * when the service may have omitted a continuation link.
     */
    private static final int MAX_PAGES = 300;

    private static final int MAX_PAGE_BYTES = 32 * 1024 * 1024;
    private static final long MAX_RETRY_DELAY_MS = 60000;
    private static final Pattern NEXT_LINK =
            Pattern.compile(
                    "\\s*<([^<>]+)>\\s*;\\s*rel\\s*=\\s*(?:\"next\"|next)\\s*",
                    Pattern.CASE_INSENSITIVE);

    private final FreshdeskConfig config;
    private final SingleSplitReaderContext context;
    private final JsonDeserializationSchema deserializer;
    private final String tableId;
    private final String authorization;
    /**
     * Owns the HTTP client, active request and retry waits. Row emission uses the engine checkpoint
     * lock independently.
     */
    private final Object monitor = new Object();

    private final ObjectMapper mapper =
            new ObjectMapper()
                    .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
                    .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    private volatile boolean closed;
    private CloseableHttpClient client;
    private HttpGet activeRequest;

    FreshdeskSourceReader(
            FreshdeskConfig config, CatalogTable table, SingleSplitReaderContext context) {
        this.config = config;
        this.context = context;
        deserializer = new JsonDeserializationSchema(table, false, false);
        tableId = table.getTablePath().toString();
        authorization =
                "Basic "
                        + Base64.getEncoder()
                                .encodeToString(
                                        (config.apiKey + ":X").getBytes(StandardCharsets.UTF_8));
    }

    @Override
    public void open() throws IOException {
        synchronized (monitor) {
            if (closed) {
                throw new IOException("Freshdesk reader is closed");
            }
            if (client != null) {
                return;
            }
            RequestConfig timeouts =
                    RequestConfig.custom()
                            .setConnectTimeout(config.timeoutMs)
                            .setSocketTimeout(config.timeoutMs)
                            .setConnectionRequestTimeout(config.timeoutMs)
                            .build();
            client =
                    HttpClients.custom()
                            .setDefaultRequestConfig(timeouts)
                            .disableRedirectHandling()
                            .disableAutomaticRetries()
                            .disableCookieManagement()
                            .build();
        }
    }

    /**
     * Reads the finite ticket scan and signals completion only after the final page. The split
     * carries no cursor, so engine recovery replays the scan from page one.
     */
    @Override
    public void pollNext(Collector<SeaTunnelRow> output) throws Exception {
        if (noMoreSplits) {
            return;
        }
        for (int number = 1; !closed; number++) {
            Page page = readPage(number);
            if (number == MAX_PAGES && (page.hasNext || page.tickets.size() == config.pageSize)) {
                throw new IOException(
                        "Freshdesk ticket scan reached the 300-page limit; narrow updated_since");
            }
            for (SeaTunnelRow row : page.tickets) {
                synchronized (output.getCheckpointLock()) {
                    if (closed) {
                        return;
                    }
                    output.collect(row);
                }
            }
            if (!page.hasNext) {
                if (!closed) {
                    noMoreSplits = true;
                    context.signalNoMoreElement();
                }
                return;
            }
        }
    }

    /**
     * Reads one page with bounded backoff for rate limits and retryable server responses. Each
     * retry makes a new request for the same page.
     */
    private Page readPage(int number) throws IOException, URISyntaxException {
        URI uri =
                new URIBuilder(config.ticketsUri)
                        .addParameter("updated_since", config.updatedSince)
                        .addParameter("per_page", Integer.toString(config.pageSize))
                        .addParameter("page", Integer.toString(number))
                        .build();
        long backoff = config.backoffMs;
        for (int attempt = 0; ; attempt++) {
            HttpGet request = new HttpGet(uri);
            request.setHeader("Authorization", authorization);
            request.setHeader("Accept", "application/json");
            CloseableHttpClient openClient;
            synchronized (monitor) {
                ensureOpen();
                activeRequest = request;
                openClient = client;
            }
            int status;
            String retryAfter;
            try (CloseableHttpResponse response = execute(openClient, request)) {
                status = response.getStatusLine().getStatusCode();
                if (status == HttpStatus.SC_OK) {
                    boolean hasNext = hasNextPage(response.getHeaders("Link"), number);
                    return new Page(decodeTickets(readBody(response, request)), hasNext);
                }
                Header header = response.getFirstHeader("Retry-After");
                retryAfter = header == null ? null : header.getValue();
            } finally {
                synchronized (monitor) {
                    activeRequest = null;
                }
                request.releaseConnection();
            }
            if ((status != 429 && (status < 500 || status >= 600)) || attempt >= config.retries) {
                throw new IOException("Freshdesk ticket request failed with HTTP " + status);
            }
            waitForRetry(retryDelay(retryAfter, backoff));
            backoff = Math.min(backoff * 2, MAX_RETRY_DELAY_MS);
        }
    }

    private static CloseableHttpResponse execute(CloseableHttpClient client, HttpGet request)
            throws IOException {
        try {
            return client.execute(request);
        } catch (IOException e) {
            throw new IOException("Freshdesk ticket request failed or the reader was closed");
        }
    }

    private boolean hasNextPage(Header[] links, int number) throws IOException {
        if (links.length == 0) {
            return false;
        }
        Matcher next = NEXT_LINK.matcher(links[0].getValue());
        if (links.length != 1 || !next.matches()) {
            throw new IOException("Freshdesk returned an invalid next-page Link header");
        }
        try {
            URI current = config.ticketsUri;
            URI target = current.resolve(new URI(next.group(1).trim()));
            if (!current.getScheme().equalsIgnoreCase(target.getScheme())
                    || !current.getHost().equalsIgnoreCase(target.getHost())
                    || port(current) != port(target)
                    || target.getRawUserInfo() != null
                    || target.getRawFragment() != null
                    || !FreshdeskConfig.TICKETS_PATH.equals(target.getRawPath())) {
                throw new IOException(
                        "Freshdesk next-page link does not match the configured ticket endpoint");
            }
            boolean found = false;
            for (NameValuePair parameter : new URIBuilder(target).getQueryParams()) {
                if ("page".equals(parameter.getName())) {
                    if (found || !Integer.toString(number + 1).equals(parameter.getValue())) {
                        throw new IOException(
                                "Freshdesk next-page link must increment the page by one");
                    }
                    found = true;
                }
            }
            if (!found) {
                throw new IOException("Freshdesk next-page link is missing a page number");
            }
            // Rebuild requests from the configured origin and filters. Never forward credentials
            // to the supplied URL or let it replace the caller's filters.
            return true;
        } catch (URISyntaxException | IllegalArgumentException e) {
            throw new IOException("Freshdesk returned an invalid next-page URI");
        }
    }

    private static int port(URI uri) {
        if (uri.getPort() >= 0) {
            return uri.getPort();
        }
        return "https".equalsIgnoreCase(uri.getScheme()) ? 443 : 80;
    }

    private static byte[] readBody(CloseableHttpResponse response, HttpGet request)
            throws IOException {
        if (response.getEntity() == null) {
            throw new IOException("Freshdesk returned an empty HTTP response");
        }
        byte[] content;
        try (InputStream stream = response.getEntity().getContent()) {
            boolean consumed = false;
            try {
                content = stream.readNBytes(MAX_PAGE_BYTES + 1);
                consumed = content.length <= MAX_PAGE_BYTES;
            } finally {
                if (!consumed) {
                    request.abort();
                }
            }
        } catch (IOException e) {
            // Framing errors can contain bytes from the upstream response.
            throw new IOException("Freshdesk ticket response could not be read");
        }
        if (content.length > MAX_PAGE_BYTES) {
            throw new IOException("Freshdesk ticket page exceeds the response size limit");
        }
        return content;
    }

    private List<SeaTunnelRow> decodeTickets(byte[] body) throws IOException {
        JsonNode tickets;
        try {
            tickets = mapper.readTree(body);
        } catch (IOException e) {
            throw new IOException("Freshdesk ticket response is not valid JSON");
        }
        if (tickets == null || !tickets.isArray() || tickets.size() > config.pageSize) {
            throw new IOException(
                    "Freshdesk ticket response must be a JSON array within the page size");
        }
        List<SeaTunnelRow> rows = new ArrayList<>(tickets.size());
        for (JsonNode ticket : tickets) {
            JsonNode id = ticket.path("id");
            if (!ticket.isObject() || !id.isIntegralNumber() || !id.canConvertToLong()) {
                throw new IOException(
                        "Freshdesk ticket response contains a record without a numeric ID");
            }
            try {
                SeaTunnelRow row = deserializer.convertToRowData(ticket);
                row.setTableId(tableId);
                rows.add(row);
            } catch (Exception e) {
                throw new IOException("Freshdesk ticket does not match the configured schema");
            }
        }
        return rows;
    }

    private static long retryDelay(String value, long fallback) throws IOException {
        if (value == null) {
            return fallback;
        }
        long seconds;
        try {
            seconds = Long.parseLong(value.trim());
        } catch (NumberFormatException e) {
            return fallback;
        }
        if (seconds > TimeUnit.MILLISECONDS.toSeconds(MAX_RETRY_DELAY_MS)) {
            throw new IOException("Freshdesk Retry-After exceeds the 60-second retry budget");
        }
        return seconds < 0 ? fallback : TimeUnit.SECONDS.toMillis(seconds);
    }

    private void waitForRetry(long delay) throws IOException {
        synchronized (monitor) {
            long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(delay);
            long remaining;
            ensureOpen();
            while ((remaining = deadline - System.nanoTime()) > 0) {
                try {
                    TimeUnit.NANOSECONDS.timedWait(monitor, remaining);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException("Freshdesk retry interrupted");
                }
                ensureOpen();
            }
        }
    }

    private void ensureOpen() throws IOException {
        if (closed || client == null) {
            throw new IOException("Freshdesk reader is not open");
        }
    }

    @Override
    public void cancel() {
        try {
            close();
        } catch (IOException e) {
            throw new IllegalStateException("Freshdesk reader could not close its HTTP client");
        }
    }

    /** Aborts the active request, wakes retry waiters and releases the reader-owned HTTP client. */
    @Override
    public void close() throws IOException {
        synchronized (monitor) {
            closed = true;
            if (activeRequest != null) {
                activeRequest.abort();
            }
            monitor.notifyAll();
            if (client != null) {
                CloseableHttpClient closing = client;
                client = null;
                closing.close();
            }
        }
    }

    private static final class Page {
        final List<SeaTunnelRow> tickets;
        final boolean hasNext;

        Page(List<SeaTunnelRow> tickets, boolean hasNext) {
            this.tickets = tickets;
            this.hasNext = hasNext;
        }
    }
}
