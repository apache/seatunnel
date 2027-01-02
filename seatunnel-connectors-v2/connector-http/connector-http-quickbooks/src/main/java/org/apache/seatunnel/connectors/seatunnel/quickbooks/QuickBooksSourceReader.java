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

package org.apache.seatunnel.connectors.seatunnel.quickbooks;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;

import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.common.source.AbstractSingleSplitReader;
import org.apache.seatunnel.connectors.seatunnel.common.source.SingleSplitReaderContext;

import org.apache.http.client.config.RequestConfig;
import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.client.methods.HttpGet;
import org.apache.http.client.utils.URIBuilder;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.impl.client.HttpClients;

import java.io.IOException;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.format.DateTimeParseException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

final class QuickBooksSourceReader extends AbstractSingleSplitReader<SeaTunnelRow> {
    private static final ObjectMapper MAPPER =
            new ObjectMapper()
                    .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
                    .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    private final QuickBooksSourceOptions options;
    private final SingleSplitReaderContext context;
    private final String tableId;
    private CloseableHttpClient client;
    private final CountDownLatch closed = new CountDownLatch(1);

    QuickBooksSourceReader(
            QuickBooksSourceOptions options, CatalogTable table, SingleSplitReaderContext context) {
        this.options = options;
        this.context = context;
        tableId = table.getTablePath().toString();
    }

    @Override
    public void open() {
        RequestConfig timeouts =
                RequestConfig.custom()
                        .setConnectTimeout(30000)
                        .setSocketTimeout(30000)
                        .setConnectionRequestTimeout(30000)
                        .build();
        client =
                HttpClients.custom()
                        .useSystemProperties()
                        .disableRedirectHandling()
                        .disableAutomaticRetries()
                        .disableCookieManagement()
                        .setDefaultRequestConfig(timeouts)
                        .build();
    }

    @Override
    public void pollNext(Collector<SeaTunnelRow> output) throws Exception {
        if (noMoreSplits || isClosed()) {
            return;
        }
        long position = 1;
        while (!isClosed()) {
            SeaTunnelRow[] rows = readPage(position);
            for (SeaTunnelRow row : rows) {
                synchronized (output.getCheckpointLock()) {
                    if (isClosed()) {
                        return;
                    }
                    output.collect(row);
                }
            }
            if (rows.length < options.pageSize) {
                noMoreSplits = true;
                if (!isClosed()) {
                    context.signalNoMoreElement();
                }
                return;
            }
            position += rows.length;
        }
    }

    private SeaTunnelRow[] readPage(long position) throws Exception {
        JsonNode result = request(position);
        // A successful query beyond the last invoice returns an empty QueryResponse.
        if (result.isObject() && result.size() == 0) {
            return new SeaTunnelRow[0];
        }
        JsonNode invoices = result.path("Invoice");
        if (!invoices.isArray()
                || invoices.size() > options.pageSize
                || !matchesIfPresent(result.get("startPosition"), position)
                || !matchesIfPresent(result.get("maxResults"), invoices.size())) {
            throw new IOException("Invalid QuickBooks invoice page");
        }
        // Validate the entire page before emitting any of its invoices.
        SeaTunnelRow[] rows = new SeaTunnelRow[invoices.size()];
        for (int i = 0; i < rows.length; i++) {
            rows[i] = toRow(invoices.get(i));
        }
        return rows;
    }

    private static boolean matchesIfPresent(JsonNode value, long expected) {
        return value == null
                || (value.isIntegralNumber()
                        && value.canConvertToLong()
                        && value.longValue() == expected);
    }

    private boolean isClosed() {
        return closed.getCount() == 0;
    }

    private JsonNode request(long position) throws Exception {
        String query =
                "SELECT * FROM Invoice ORDERBY TxnDate ASC, Id ASC STARTPOSITION "
                        + position
                        + " MAXRESULTS "
                        + options.pageSize;
        HttpGet get =
                new HttpGet(new URIBuilder(options.endpoint).addParameter("query", query).build());
        get.setHeader("Authorization", "Bearer " + options.token);
        get.setHeader("Accept", "application/json");
        for (int attempt = 0; ; attempt++) {
            try (CloseableHttpResponse response = client.execute(get)) {
                int status = response.getStatusLine().getStatusCode();
                if (status == 401) {
                    throw new IOException(
                            "QuickBooks HTTP 401: renew the access token and restart the job from the first page.");
                }
                if (status == 200) {
                    if (response.getEntity() == null) {
                        throw new IOException("Empty QuickBooks response");
                    }
                    JsonNode body;
                    try {
                        body = MAPPER.readTree(response.getEntity().getContent());
                    } catch (IOException invalid) {
                        throw new IOException("Cannot read QuickBooks JSON response");
                    }
                    if (body == null || body.has("Fault") || !body.has("QueryResponse")) {
                        throw new IOException(
                                "QuickBooks query failed or returned an invalid response");
                    }
                    return body.get("QueryResponse");
                }
                if (isClosed()
                        || attempt >= options.retry
                        || (status != 429 && (status < 500 || status >= 600))) {
                    throw new IOException("QuickBooks invoice query failed with HTTP " + status);
                }
            }
            try {
                if (closed.await(Math.min(30000L, 1000L << attempt), TimeUnit.MILLISECONDS)) {
                    throw new IOException("QuickBooks reader closed during retry");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw e;
            }
        }
    }

    private SeaTunnelRow toRow(JsonNode invoice) throws IOException {
        String id = text(invoice.path("Id"));
        if (id == null
                || id.chars()
                        .allMatch(c -> Character.isWhitespace(c) || Character.isSpaceChar(c))) {
            throw new IOException("Missing QuickBooks invoice Id");
        }
        SeaTunnelRow row =
                new SeaTunnelRow(
                        new Object[] {
                            id,
                            text(invoice.path("DocNumber")),
                            reference(invoice.path("CustomerRef")),
                            reference(invoice.path("CurrencyRef")),
                            date(invoice.path("TxnDate")),
                            date(invoice.path("DueDate")),
                            amount(invoice.path("TotalAmt")),
                            amount(invoice.path("Balance"))
                        });
        row.setTableId(tableId);
        return row;
    }

    private static String reference(JsonNode ref) throws IOException {
        if (ref.isMissingNode() || ref.isNull()) {
            return null;
        }
        if (!ref.isObject()) {
            throw new IOException("Invalid QuickBooks reference");
        }
        return text(ref.path("value"));
    }

    private static String text(JsonNode value) throws IOException {
        if (value.isNull() || value.isMissingNode()) {
            return null;
        }
        if (!value.isTextual()) {
            throw new IOException("Expected QuickBooks string field");
        }
        return value.textValue();
    }

    private static LocalDate date(JsonNode value) throws IOException {
        String date = text(value);
        try {
            return date == null ? null : LocalDate.parse(date);
        } catch (DateTimeParseException invalid) {
            throw new IOException("Invalid QuickBooks invoice date");
        }
    }

    private static BigDecimal amount(JsonNode value) throws IOException {
        if (value.isNull() || value.isMissingNode()) {
            return null;
        }
        if (!value.isNumber()) {
            throw new IOException("Expected QuickBooks numeric amount");
        }
        BigDecimal amount = value.decimalValue().stripTrailingZeros();
        int scale = QuickBooksSource.MONEY.getScale();
        if (amount.scale() > scale
                || amount.precision() - amount.scale()
                        > QuickBooksSource.MONEY.getPrecision() - scale) {
            throw new IOException("QuickBooks amount exceeds DECIMAL(38,6)");
        }
        return amount.setScale(scale);
    }

    @Override
    public void close() throws IOException {
        closed.countDown();
        if (client != null) {
            client.close();
        }
    }
}
