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

package org.apache.seatunnel.connectors.seatunnel.meilisearch.sink;

import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonGenerator;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.type.RowKind;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;

import org.apache.http.ContentTooLongException;
import org.apache.http.HttpResponse;
import org.apache.http.client.config.RequestConfig;
import org.apache.http.client.methods.HttpGet;
import org.apache.http.client.methods.HttpPost;
import org.apache.http.client.methods.HttpRequestBase;
import org.apache.http.impl.nio.client.CloseableHttpAsyncClient;
import org.apache.http.impl.nio.client.HttpAsyncClients;
import org.apache.http.impl.nio.reactor.IOReactorConfig;
import org.apache.http.nio.client.methods.HttpAsyncMethods;

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpTimeoutException;
import java.nio.charset.StandardCharsets;
import java.util.Optional;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

final class MeilisearchSinkWriter implements SinkWriter<SeaTunnelRow, Void, Void> {
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private final CloseableHttpAsyncClient client;
    private final URI base;
    private final URI documents;
    private final String apiKey;
    private final int batchSize;
    private final int timeoutMillis;
    private final int keyIndex;
    private final DocumentEncoder encoder;
    private final int maxBatchBytes;
    private final RequestBuffer document;
    private final RequestBuffer batch;
    private int count;
    private boolean failed;

    MeilisearchSinkWriter(SeaTunnelRowType type, ReadonlyConfig options) {
        base = URI.create(options.get(MeilisearchSinkOptions.HOST).replaceAll("/+$", "") + "/");
        if (base.getHost() == null
                || !("http".equals(base.getScheme()) || "https".equals(base.getScheme()))
                || base.getUserInfo() != null
                || base.getQuery() != null
                || base.getFragment() != null) {
            throw new IllegalArgumentException("Invalid Meilisearch host");
        }
        String index = options.get(MeilisearchSinkOptions.INDEX);
        if (!index.matches("[A-Za-z0-9_-]+")) {
            throw new IllegalArgumentException("Invalid Meilisearch index UID");
        }
        String key = options.get(MeilisearchSinkOptions.PRIMARY_KEY);
        keyIndex = type.indexOf(key);
        documents =
                base.resolve(
                        "indexes/"
                                + index
                                + "/documents?primaryKey="
                                + URLEncoder.encode(key, StandardCharsets.UTF_8));
        apiKey = options.getOptional(MeilisearchSinkOptions.API_KEY).orElse(null);
        batchSize = options.get(MeilisearchSinkOptions.BATCH_SIZE);
        timeoutMillis = options.get(MeilisearchSinkOptions.TIMEOUT);
        if (batchSize < 1 || timeoutMillis < 1) {
            throw new IllegalArgumentException("batch_size and request_timeout must be positive");
        }
        maxBatchBytes = options.get(MeilisearchSinkOptions.MAX_BATCH_BYTES);
        if (maxBatchBytes < 4) {
            throw new IllegalArgumentException("max_batch_bytes must be at least 4");
        }
        document = new RequestBuffer(maxBatchBytes - 2);
        batch = new RequestBuffer(maxBatchBytes);
        encoder = DocumentEncoder.forType(type, MAPPER);
        client =
                HttpAsyncClients.custom()
                        .setDefaultIOReactorConfig(
                                IOReactorConfig.custom().setIoThreadCount(1).build())
                        .setDefaultRequestConfig(
                                RequestConfig.custom().setRedirectsEnabled(false).build())
                        .disableCookieManagement()
                        .build();
        client.start();
    }

    @Override
    public void write(SeaTunnelRow row) throws IOException {
        ensureActive();
        if (row.getRowKind() != RowKind.INSERT && row.getRowKind() != RowKind.UPDATE_AFTER) {
            throw new IOException("Unsupported Meilisearch row kind: " + row.getRowKind());
        }
        if (row.getField(keyIndex) == null) {
            throw new IOException("Missing Meilisearch primary key");
        }
        document.reset();
        try (JsonGenerator json = MAPPER.getFactory().createGenerator(document)) {
            json.enable(JsonGenerator.Feature.WRITE_BIGDECIMAL_AS_PLAIN);
            encoder.write(json, row);
        } catch (IOException | RuntimeException error) {
            failed = true;
            if (document.exceededLimit()) {
                throw new IOException(
                        "Meilisearch document exceeds max_batch_bytes (" + maxBatchBytes + ")");
            }
            throw new IOException("Unable to encode Meilisearch document");
        }

        // Include the separator before the document and the closing bracket reserved for flush.
        if (count > 0 && document.size() > maxBatchBytes - batch.size() - 2) {
            flush();
        }
        batch.write(count == 0 ? '[' : ',');
        batch.append(document);
        if (++count == batchSize) {
            flush();
        }
    }

    /** A checkpoint may advance only after Meilisearch completes all preceding document writes. */
    @Override
    public Optional<Void> prepareCommit() throws IOException {
        flush();
        return Optional.empty();
    }

    private void ensureActive() throws IOException {
        if (failed) {
            throw new IOException("A previous Meilisearch batch failed");
        }
    }

    private void flush() throws IOException {
        ensureActive();
        if (count == 0) {
            return;
        }
        batch.write(']');
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
        failed = true;
        long uid;
        try {
            uid = submitBatch(deadline);
        } catch (HttpTimeoutException timeout) {
            throw new IOException(
                    "Timed out submitting Meilisearch batch (delivery unknown)", timeout);
        }
        try {
            awaitTask(uid, deadline);
        } catch (HttpTimeoutException timeout) {
            throw new IOException("Timed out waiting for Meilisearch task " + uid, timeout);
        }
        batch.reset();
        count = 0;
        failed = false;
    }

    private long submitBatch(long deadline) throws IOException {
        HttpPost post = new HttpPost(documents);
        post.setEntity(batch.asEntity());
        JsonNode uid = execute(post, 202, deadline).path("taskUid");
        if (!uid.isIntegralNumber() || !uid.canConvertToLong() || uid.asLong() < 0) {
            throw new IOException("No valid Meilisearch task UID in submission response");
        }
        return uid.asLong();
    }

    private void awaitTask(long uid, long deadline) throws IOException {
        URI task = base.resolve("tasks/" + uid);
        while (true) {
            JsonNode result = execute(new HttpGet(task), 200, deadline);
            String status = result.path("status").asText();
            switch (status) {
                case "succeeded":
                    return;
                case "failed":
                case "canceled":
                    String code = result.path("error").path("code").asText("");
                    throw new IOException(
                            "Meilisearch task "
                                    + uid
                                    + " "
                                    + status
                                    + ": "
                                    + (code.matches("[a-z0-9_]{1,100}") ? code : "unknown"));
                case "enqueued":
                case "processing":
                    try {
                        TimeUnit.NANOSECONDS.sleep(
                                Math.min(TimeUnit.MILLISECONDS.toNanos(100), remaining(deadline)));
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        throw new IOException("Interrupted waiting for Meilisearch task " + uid);
                    }
                    break;
                default:
                    throw new IOException("Unknown status for Meilisearch task " + uid);
            }
        }
    }

    private static long remaining(long deadline) throws HttpTimeoutException {
        long nanos = deadline - System.nanoTime();
        if (nanos <= 0) {
            throw new HttpTimeoutException("Meilisearch batch timed out");
        }
        return nanos;
    }

    private JsonNode execute(HttpRequestBase request, int expected, long deadline)
            throws IOException {
        remaining(deadline);
        if (apiKey != null) {
            request.setHeader("Authorization", "Bearer " + apiKey);
        }
        Future<HttpResponse> call =
                client.execute(
                        HttpAsyncMethods.create(request), new BoundedResponseConsumer(), null);
        try {
            HttpResponse response = call.get(remaining(deadline), TimeUnit.NANOSECONDS);
            int status = response.getStatusLine().getStatusCode();
            if (status != expected) {
                throw new IOException("Unexpected Meilisearch HTTP status " + status);
            }
            try {
                JsonNode json =
                        response.getEntity() == null
                                ? null
                                : MAPPER.readTree(response.getEntity().getContent());
                if (json != null && json.isObject()) {
                    return json;
                }
            } catch (IOException ignored) {
                // Parser errors can contain document data or the raw response.
            }
            throw new IOException("Invalid Meilisearch response");
        } catch (InterruptedException interrupted) {
            call.cancel(true);
            Thread.currentThread().interrupt();
            throw new IOException("Meilisearch request interrupted");
        } catch (TimeoutException | HttpTimeoutException timeout) {
            call.cancel(true);
            throw new HttpTimeoutException("Meilisearch batch timed out");
        } catch (ExecutionException ex) {
            if (ex.getCause() instanceof ContentTooLongException) {
                throw new IOException(
                        "Meilisearch response exceeds "
                                + BoundedResponseConsumer.MAX_BYTES
                                + " bytes");
            }
            throw new IOException("Meilisearch request failed");
        }
    }

    @Override
    public void abortPrepare() {
        failed = true;
    }

    @Override
    public void close() throws IOException {
        // A task can be closed after failure. Deliver buffered data only in write/prepareCommit.
        batch.reset();
        count = 0;
        client.close();
    }
}
