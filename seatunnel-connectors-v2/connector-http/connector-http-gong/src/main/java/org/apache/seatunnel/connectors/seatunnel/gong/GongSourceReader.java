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
import java.util.Collections;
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
     * Extracts only {@code requestId} and {@code errors} from the final error response, sanitized
     * and length-capped, so users can report the failure to Gong without leaking credentials or
     * arbitrary response content into logs.
     */
    private String errorDetails(HttpResponse response) {
        try {
            String body = response.getContent();
            if (body == null || body.trim().isEmpty()) {
                return "";
            }
            ObjectNode root = JsonUtils.parseObject(body);
            if (root == null) {
                return "";
            }
            StringBuilder details = new StringBuilder();
            JsonNode requestId = root.get("requestId");
            if (requestId != null && !requestId.isNull()) {
                String sanitized =
                        sanitize(requestId.isTextual() ? requestId.asText() : requestId.toString());
                if (!sanitized.isEmpty()) {
                    details.append(", requestId=").append(sanitized);
                }
            }
            JsonNode errors = root.get("errors");
            if (errors != null && !errors.isNull()) {
                List<String> sanitizedErrors = new ArrayList<>();
                for (JsonNode error :
                        errors.isArray() ? errors : Collections.singletonList(errors)) {
                    if (sanitizedErrors.size() >= 5) {
                        break;
                    }
                    if (!error.isNull()) {
                        String sanitized =
                                sanitize(error.isTextual() ? error.asText() : error.toString());
                        if (!sanitized.isEmpty()) {
                            sanitizedErrors.add(sanitized);
                        }
                    }
                }
                if (!sanitizedErrors.isEmpty()) {
                    details.append(", errors=[")
                            .append(String.join("; ", sanitizedErrors))
                            .append("]");
                }
            }
            return details.toString();
        } catch (Exception e) {
            return "";
        }
    }

    private String scrubSecrets(String value) {
        String result = value;
        if (httpParameter.getHeaders() != null) {
            for (String headerValue : httpParameter.getHeaders().values()) {
                if (headerValue == null || headerValue.length() < 4) {
                    continue;
                }
                result = result.replace(headerValue, "***");
                int space = headerValue.indexOf(' ');
                if (space >= 0 && headerValue.length() - space > 4) {
                    String token = headerValue.substring(space + 1).trim();
                    result = result.replace(token, "***");
                    try {
                        String decoded =
                                new String(
                                        Base64.getDecoder().decode(token), StandardCharsets.UTF_8);
                        for (String part : decoded.split(":", -1)) {
                            if (part.length() >= 4) {
                                result = result.replace(part, "***");
                            }
                        }
                    } catch (Exception ignored) {
                    }
                }
            }
        }
        return result;
    }

    private String sanitize(String value) {
        value = scrubSecrets(value);
        StringBuilder sanitized = new StringBuilder();
        for (int i = 0; i < value.length() && sanitized.length() < 200; i++) {
            char c = value.charAt(i);
            if (Character.isLetterOrDigit(c) || " .,_-:/()[]".indexOf(c) >= 0) {
                sanitized.append(c);
            } else {
                sanitized.append('?');
            }
        }
        String result = sanitized.toString().trim();
        if (httpParameter.getHeaders() != null) {
            for (String headerValue : httpParameter.getHeaders().values()) {
                if (headerValue != null && headerValue.length() >= 4) {
                    result = result.replace(headerValue, "***");
                    int space = headerValue.indexOf(' ');
                    if (space >= 0 && headerValue.length() - space > 4) {
                        String token = headerValue.substring(space + 1);
                        result = result.replace(token, "***");
                        try {
                            String decoded =
                                    new String(
                                            Base64.getDecoder().decode(token),
                                            StandardCharsets.UTF_8);
                            for (String part : decoded.split(":", -1)) {
                                if (part.length() >= 4) {
                                    result = result.replace(part, "***");
                                }
                            }
                        } catch (IllegalArgumentException ignored) {
                            // Not a Base64 credential; the raw token is already scrubbed.
                        }
                    }
                }
            }
        }
        return result;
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
