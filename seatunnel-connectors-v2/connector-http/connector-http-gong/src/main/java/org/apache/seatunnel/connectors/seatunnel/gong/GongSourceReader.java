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

package org.apache.seatunnel.connectors.seatunnel.gong;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.api.serialization.DeserializationSchema;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.common.exception.CommonErrorCodeDeprecated;
import org.apache.seatunnel.common.utils.JsonUtils;
import org.apache.seatunnel.connectors.seatunnel.common.source.SingleSplitReaderContext;
import org.apache.seatunnel.connectors.seatunnel.http.client.HttpClientProvider;
import org.apache.seatunnel.connectors.seatunnel.http.client.HttpResponse;
import org.apache.seatunnel.connectors.seatunnel.http.config.HttpParameter;
import org.apache.seatunnel.connectors.seatunnel.http.config.JsonField;
import org.apache.seatunnel.connectors.seatunnel.http.config.PageInfo;
import org.apache.seatunnel.connectors.seatunnel.http.exception.HttpConnectorException;
import org.apache.seatunnel.connectors.seatunnel.http.source.HttpSourceReader;

import lombok.extern.slf4j.Slf4j;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;

/**
 * Reader that paces every Gong wire attempt (pages, status retries and automatic transport retries
 * inside the HTTP client) to at most 3 requests per second, and retries HTTP 429 and 5xx with
 * exponential backoff.
 */
@Slf4j
public class GongSourceReader extends HttpSourceReader {

    /** Minimum spacing between request starts: Gong allows at most 3 requests per second. */
    private static final long MIN_REQUEST_INTERVAL_NANOS = 334_000_000L;

    /** Shared across readers in this JVM so parallel readers cannot burst past the limit. */
    private static long lastRequestStartNanos;

    public GongSourceReader(
            HttpParameter httpParameter,
            SingleSplitReaderContext readerContext,
            DeserializationSchema<SeaTunnelRow> deserializationSchema,
            JsonField jsonField,
            String contentField,
            PageInfo pageInfo) {
        super(
                httpParameter,
                readerContext,
                deserializationSchema,
                jsonField,
                contentField,
                pageInfo);
    }

    @Override
    protected HttpClientProvider createHttpClientProvider() {
        // The pacer runs as an HTTP request interceptor, so automatic transport retries
        // inside the client are spaced exactly like pages and status retries.
        return new HttpClientProvider(httpParameter, GongSourceReader::paceRequest);
    }

    @Override
    protected HttpResponse executeRequest() throws Exception {
        int maxRetries = httpParameter.getRetry();
        long waitMillis = httpParameter.getRetryBackoffMultiplierMillis();
        long maxWaitMillis = httpParameter.getRetryBackoffMaxMillis();
        int attempt = 1;
        while (true) {
            HttpResponse response = super.executeRequest();
            int code = response.getCode();
            boolean retryable = code == 429 || (code >= 500 && code < 600);
            if (!retryable) {
                return response;
            }
            if (attempt > maxRetries) {
                throw new HttpConnectorException(
                        CommonErrorCodeDeprecated.ILLEGAL_ARGUMENT,
                        String.format(
                                "Gong request failed with HTTP %d after %d attempt(s) (retry=%d)%s",
                                code, attempt, maxRetries, errorDetails(response)));
            }
            log.warn(
                    "Gong returned HTTP {}; retry {}/{} in {} ms",
                    code,
                    attempt,
                    maxRetries,
                    waitMillis);

            try {
                Thread.sleep(waitMillis);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException(
                        String.format(
                                "Interrupted while backing off after Gong HTTP %d (attempt %d)",
                                code, attempt),
                        e);
            }
            waitMillis = Math.min(waitMillis * 2, maxWaitMillis);
            attempt++;
        }
    }

    /**
     * Waits until the next request may start without exceeding Gong's limit of 3 requests per
     * second per company. Runs as an HTTP request interceptor before every wire attempt, so cursor
     * pages, status retries and automatic transport retries are paced as well; retry backoff alone
     * does not bound the page request rate.
     */
    private static synchronized void paceRequest() {
        long now = System.nanoTime();
        if (lastRequestStartNanos != 0L) {
            long waitNanos = lastRequestStartNanos + MIN_REQUEST_INTERVAL_NANOS - now;
            if (waitNanos > 0L) {
                try {
                    Thread.sleep(waitNanos / 1_000_000L, (int) (waitNanos % 1_000_000L));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException("Interrupted while pacing Gong request", e);
                }
            }
        }
        lastRequestStartNanos = System.nanoTime();
    }
}
