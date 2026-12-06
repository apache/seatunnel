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

package org.apache.seatunnel.e2e.connector.harvest;

import org.junit.jupiter.api.Assertions;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/** Holds an oversized chunked response open until the engine has rejected it. */
final class HarvestResponseFixture implements HttpHandler, AutoCloseable {
    static final int BYTE_LIMIT = 1024;

    private final AtomicInteger requests = new AtomicInteger();
    private final AtomicReference<IOException> serverFailure = new AtomicReference<>();
    private final CountDownLatch bodySent = new CountDownLatch(1);
    private final CountDownLatch releaseBody = new CountDownLatch(1);
    private final CountDownLatch bodyFinished = new CountDownLatch(1);

    static byte[] padToBytes(String body, int bytes) {
        byte[] json = body.getBytes(StandardCharsets.UTF_8);
        Assertions.assertTrue(json.length <= bytes);
        byte[] padded = Arrays.copyOf(json, bytes);
        Arrays.fill(padded, json.length, bytes, (byte) ' ');
        return padded;
    }

    @Override
    public void handle(HttpExchange exchange) throws IOException {
        requests.incrementAndGet();
        try {
            String rawQuery = exchange.getRequestURI().getRawQuery();
            if (rawQuery == null) {
                throw new IOException("Harvest page request has no query");
            }
            List<String> query = Arrays.asList(rawQuery.split("&"));
            if (!"GET".equals(exchange.getRequestMethod())
                    || !query.contains("page=1")
                    || !query.contains("per_page=2")) {
                throw new IOException(
                        "Unexpected Harvest page request: " + exchange.getRequestURI());
            }
            exchange.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
            // Zero selects chunked encoding, with no Content-Length for the reader to trust.
            exchange.sendResponseHeaders(200, 0);
            try (OutputStream output = exchange.getResponseBody()) {
                byte[] response =
                        padToBytes(
                                "{\"page\":1,\"next_page\":null,\"time_entries\":[{\"id\":1},{\"id\":2}]}",
                                BYTE_LIMIT + 1);
                output.write(response);
                output.flush();
                bodySent.countDown();
                if (!releaseBody.await(4, TimeUnit.MINUTES)) {
                    throw new IOException("Reader did not abort the oversized response before EOF");
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            IOException failure = new IOException("Harvest response handler interrupted", e);
            serverFailure.compareAndSet(null, failure);
            throw failure;
        } catch (IOException e) {
            serverFailure.compareAndSet(null, e);
            throw e;
        } finally {
            exchange.close();
            bodyFinished.countDown();
        }
    }

    void assertRequestedPage() {
        Assertions.assertNull(serverFailure.get(), "HTTP fixture failed");
        Assertions.assertEquals(
                1, requests.get(), "The configured source must reach its first page");
        Assertions.assertEquals(0, bodySent.getCount(), "The HTTP 200 body must have been sent");
    }

    void assertBodyStillOpen() {
        Assertions.assertEquals(1, releaseBody.getCount());
        Assertions.assertEquals(
                1, bodyFinished.getCount(), "The job must reject the body without waiting for EOF");
    }

    @Override
    public void close() throws InterruptedException {
        releaseBody.countDown();
        if (requests.get() > 0) {
            Assertions.assertTrue(
                    bodyFinished.await(10, TimeUnit.SECONDS), "HTTP response handler did not stop");
        }
    }
}
