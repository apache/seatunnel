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

package org.apache.seatunnel.connectors.seatunnel.sonarqube;

import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonParser;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;

import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.common.source.AbstractSingleSplitReader;
import org.apache.seatunnel.connectors.seatunnel.common.source.SingleSplitReaderContext;

import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.client.methods.HttpGet;
import org.apache.http.impl.client.CloseableHttpClient;

import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Validates one bounded project response off the collector monitor and accepts one row per poll.
 * Inherited null split state deliberately replays the whole current read after restoration.
 */
final class SonarQubeSourceReader extends AbstractSingleSplitReader<SeaTunnelRow> {
    private static final int TIMEOUT_MS = 30000;
    private static final int MAX_RESPONSE_BYTES = 2 * 1024 * 1024;
    private static final int FETCH_BUDGET_MS = 120000;
    // The template is unparsed; default number/node semantics and strict validation remain native.
    private static final ObjectMapper MAPPER =
            new ObjectMapper(
                            JsonFactory.builder()
                                    .disable(JsonFactory.Feature.INTERN_FIELD_NAMES)
                                    .enable(JsonFactory.Feature.CANONICALIZE_FIELD_NAMES)
                                    .build())
                    .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                    .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION);

    // The request exists before open, so sticky cancellation also prevents later dispatch.
    private final HttpGet request;
    private final String projectKey;
    private final Set<String> keys;
    private final String tokenEnv;
    private final SingleSplitReaderContext context;
    private final long fetchBudgetNanos;
    // Publication/detachment only: no network work or cancellation runs under this monitor.
    private final Object lifecycle = new Object();
    private volatile boolean cancelled;
    private volatile boolean closed;
    private Resources resources;
    // Poll owns the future assignment; concurrent cancellation may cancel that one operation.
    private volatile Future<List<SeaTunnelRow>> pending;
    // The marker/timestamp cover active fetch/decode only, never prepared-row/collector waiting.
    private final AtomicBoolean active = new AtomicBoolean();
    private final AtomicBoolean expired = new AtomicBoolean();
    private volatile long started;
    // Only the poll thread owns the fully validated list/index; no new checkpoint field is added.
    private List<SeaTunnelRow> rows;
    private int index;

    SonarQubeSourceReader(
            URI endpoint,
            String projectKey,
            Set<String> keys,
            String tokenEnv,
            SingleSplitReaderContext context) {
        this(endpoint, projectKey, keys, tokenEnv, context, FETCH_BUDGET_MS);
    }

    SonarQubeSourceReader(
            URI endpoint,
            String projectKey,
            Set<String> keys,
            String tokenEnv,
            SingleSplitReaderContext context,
            long fetchBudgetMillis) {
        request = new HttpGet(endpoint);
        this.projectKey = projectKey;
        this.keys = keys;
        this.tokenEnv = tokenEnv;
        this.context = context;
        this.fetchBudgetNanos = TimeUnit.MILLISECONDS.toNanos(fetchBudgetMillis);
    }

    /**
     * Resolves the existing optional worker secret without anonymous fallback and publishes owned
     * resources only if cancellation/close has not already won their initialization race.
     */
    @Override
    public void open() throws IOException {
        if (cancelled || closed) {
            return;
        }
        boolean published = false;
        Resources created = null;
        try {
            request.setHeader("Accept", "application/json");
            if (tokenEnv != null) {
                String token = System.getenv(tokenEnv);
                if (token == null || !token.matches("[A-Za-z0-9._~+/=-]+")) {
                    throw new Failure(
                            "SonarQube bearer token environment variable is missing or invalid");
                }
                request.setHeader("Authorization", "Bearer " + token);
            }
            created = createResources();
            synchronized (lifecycle) {
                if (!cancelled && !closed) {
                    resources = created;
                    published = true;
                }
            }
        } finally {
            if (!published) {
                try {
                    if (created != null) {
                        created.close();
                    }
                } finally {
                    request.removeHeaders("Authorization");
                }
            }
        }
    }

    /**
     * Returns while remote work is pending, then accepts one validated row before yielding to the
     * native checkpoint handoff. Network time never includes collector/backpressure waiting.
     */
    @Override
    public void pollNext(Collector<SeaTunnelRow> output) throws IOException {
        if (cancelled || closed || noMoreSplits) {
            return;
        }
        if (rows == null) {
            if (pending == null) {
                Resources owner;
                synchronized (lifecycle) {
                    owner = resources;
                }
                if (owner == null) {
                    throw new Failure("SonarQube reader is not open");
                }
                try {
                    pending = owner.worker.submit(() -> fetch(owner));
                } catch (RejectedExecutionException error) {
                    if (cancelled || closed) {
                        return;
                    }
                    throw new Failure("SonarQube fetch worker is unavailable");
                }
                if (cancelled || closed) {
                    pending.cancel(true);
                }
                return;
            }
            checkDeadline();
            if (!pending.isDone()) {
                return;
            }
            try {
                rows = pending.get();
            } catch (InterruptedException error) {
                Thread.currentThread().interrupt();
                throw new Failure("SonarQube reader interrupted");
            } catch (CancellationException error) {
                if (cancelled || closed) {
                    return;
                }
                throw new Failure("SonarQube request was unexpectedly canceled");
            } catch (ExecutionException error) {
                if (cancelled || closed) {
                    return;
                }
                Throwable failure = error.getCause();
                if (failure instanceof Failure) {
                    throw (Failure) failure;
                }
                throw new Failure("SonarQube request failed (details withheld)");
            }
            pending = null;
        }
        if (cancelled || closed) {
            return;
        }
        synchronized (output.getCheckpointLock()) {
            if (cancelled || closed || noMoreSplits) {
                return;
            }
            if (index < rows.size()) {
                output.collect(rows.get(index));
                index++;
            }
            noMoreSplits = index == rows.size();
        }
        if (noMoreSplits && !cancelled && !closed) {
            context.signalNoMoreElement();
        }
    }

    @Override
    public void internalPollNext(Collector<SeaTunnelRow> output) throws IOException {
        pollNext(output);
    }

    /**
     * Aborts without acquiring reader/collector monitors and suppresses late success. Any native
     * cancellation failure is reported with fixed text while all cancellation actions still run.
     */
    @Override
    public void cancel() {
        cancelled = true;
        RuntimeException failure = null;
        try {
            request.abort();
        } catch (RuntimeException error) {
            failure =
                    new IllegalStateException(
                            "SonarQube request cancellation failed (details withheld)");
        }
        try {
            Future<List<SeaTunnelRow>> operation = pending;
            if (operation != null) {
                operation.cancel(true);
            }
        } catch (RuntimeException error) {
            RuntimeException safe =
                    new IllegalStateException(
                            "SonarQube fetch cancellation failed (details withheld)");
            if (failure == null) {
                failure = safe;
            } else {
                failure.addSuppressed(safe);
            }
        }
        if (failure != null) {
            throw failure;
        }
    }

    /**
     * Detaches owned resources once, aborts first and clears Authorization even if cleanup fails.
     * Resource closures emit only fixed connector failures, including suppressed diagnostics.
     */
    @Override
    public void close() throws IOException {
        Resources owned;
        synchronized (lifecycle) {
            closed = true;
            owned = resources;
            resources = null;
        }
        try (Closeable clearHeader = () -> request.removeHeaders("Authorization");
                Resources closeResources = owned) {
            cancel();
        }
    }

    /*
     * Requires the requested project, valid typed measures and unique requested metric keys.
     * Absent metrics are allowed; absent overall value/bestValue stay null while period JSON is retained.
     * No row is emitted until the entire response passes validation.
     */
    static List<SeaTunnelRow> parseMeasures(
            byte[] payload, String expectedProject, Set<String> expectedMetrics)
            throws IOException {
        if (payload.length > MAX_RESPONSE_BYTES) {
            throw new Failure("SonarQube project measures response exceeds 2 MiB");
        }
        // Every response owns fresh byte/character symbols; the template never parses input.
        ObjectMapper response = MAPPER.copy();
        final JsonNode root;
        try {
            root = response.readTree(payload);
        } catch (IOException | RuntimeException e) {
            throw new Failure("SonarQube project measures response is not valid JSON");
        }
        if (root == null || !root.isObject()) {
            throw new Failure("SonarQube project measures response must be an object");
        }
        JsonNode component = root.path("component");
        JsonNode project = component.path("key");
        JsonNode name = component.path("name");
        JsonNode measures = component.path("measures");
        if (!project.isTextual()
                || !expectedProject.equals(project.textValue())
                || !name.isTextual()
                || !"TRK".equals(component.path("qualifier").textValue())
                || !measures.isArray()) {
            throw new Failure(
                    "SonarQube response did not identify the requested project and measures");
        }
        Set<String> seen = new HashSet<>();
        List<SeaTunnelRow> rows = new ArrayList<>();
        for (JsonNode measure : measures) {
            JsonNode metric = measure.path("metric");
            JsonNode value = measure.path("value");
            JsonNode best = measure.path("bestValue");
            if (!metric.isTextual()
                    || !expectedMetrics.contains(metric.textValue())
                    || !seen.add(metric.textValue())
                    || !isNullable(value, value.isTextual())
                    || !isNullable(best, best.isBoolean())) {
                throw new Failure(
                        "SonarQube response contains an invalid, unrequested or duplicated measure");
            }
            rows.add(
                    new SeaTunnelRow(
                            new Object[] {
                                expectedProject,
                                name.textValue(),
                                metric.textValue(),
                                value.textValue(),
                                best.isBoolean() ? best.booleanValue() : null,
                                measure.toString()
                            }));
        }
        return rows;
    }

    private static boolean isNullable(JsonNode node, boolean validType) {
        return node.isMissingNode() || node.isNull() || validType;
    }

    /*
     * Initializes only this reader's owners and cleans every successfully created resource if a
     * later initialization step fails, retaining fixed diagnostics rather than native causes.
     */
    private Resources createResources() throws IOException {
        CloseableHttpClient client = null;
        ExecutorService worker = null;
        ScheduledExecutorService timer = null;
        try {
            client = SonarQubeHttpClient.create(TIMEOUT_MS);
            worker =
                    Executors.newSingleThreadExecutor(
                            task -> {
                                Thread thread = new Thread(task, "sonarqube-source-fetch");
                                thread.setDaemon(true);
                                return thread;
                            });
            timer =
                    Executors.newSingleThreadScheduledExecutor(
                            task -> {
                                Thread thread = new Thread(task, "sonarqube-source-deadline");
                                thread.setDaemon(true);
                                return thread;
                            });
            return new Resources(client, worker, timer);
        } catch (RuntimeException error) {
            Failure failure =
                    new Failure("SonarQube HTTP initialization failed (details withheld)");
            try {
                closeResources(client, worker, timer);
            } catch (IOException cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    /*
     * Owns the single execute/read/validate operation and its elapsed timer. Completion disarms
     * the marker before prepared rows wait for polling; entity cleanup aborts before unread close.
     */
    private List<SeaTunnelRow> fetch(Resources owner) throws IOException {
        if (cancelled || closed) {
            throw new Failure("SonarQube read canceled");
        }
        started = System.nanoTime();
        active.set(true);
        ScheduledFuture<?> expiry = null;
        try {
            expiry =
                    owner.timer.schedule(
                            () -> {
                                if (active.compareAndSet(true, false)) {
                                    expired.set(true);
                                    request.abort();
                                }
                            },
                            fetchBudgetNanos,
                            TimeUnit.NANOSECONDS);
            List<SeaTunnelRow> result;
            try (Exchange exchange = new Exchange(request)) {
                exchange.response = owner.client.execute(request);
                int code = exchange.response.getStatusLine().getStatusCode();
                if (code != 200 || exchange.response.getEntity() == null) {
                    throw new Failure("SonarQube project measures request returned HTTP " + code);
                }
                exchange.body = exchange.response.getEntity().getContent();
                byte[] payload = exchange.body.readNBytes(MAX_RESPONSE_BYTES + 1);
                if (payload.length > MAX_RESPONSE_BYTES) {
                    throw new Failure("SonarQube project measures response exceeds 2 MiB");
                }
                result = parseMeasures(payload, projectKey, keys);
            }
            checkDeadline();
            return result;
        } catch (Failure failure) {
            if (expired.get() || System.nanoTime() - started >= fetchBudgetNanos) {
                throw new Failure("SonarQube fetch/decode deadline exceeded");
            }
            throw failure;
        } catch (SonarQubeHttpClient.ProxyBodyLimitException failure) {
            throw new Failure("SonarQube proxy response exceeds the 2 MiB limit");
        } catch (IOException | RuntimeException error) {
            if (expired.get() || System.nanoTime() - started >= fetchBudgetNanos) {
                throw new Failure("SonarQube fetch/decode deadline exceeded");
            }
            throw new Failure("SonarQube request failed (transport details withheld)");
        } finally {
            active.set(false);
            if (expiry != null) {
                expiry.cancel(false);
            }
        }
    }

    /*
     * Lets polling reject an expired pending operation even if platform I/O has not returned.
     * A completed operation no longer spends its budget while waiting for downstream collection.
     */
    private void checkDeadline() throws IOException {
        if (expired.get() || active.get() && System.nanoTime() - started >= fetchBudgetNanos) {
            expired.set(true);
            try {
                request.abort();
            } catch (RuntimeException ignored) {
                // The fixed deadline failure remains primary; raw abort details are not retained.
            }
            throw new Failure("SonarQube fetch/decode deadline exceeded");
        }
    }

    private static void safeClose(Closeable value, String message) throws IOException {
        if (value == null) {
            return;
        }
        try {
            value.close();
        } catch (IOException | RuntimeException error) {
            throw new Failure(message);
        }
    }

    private static void stop(ExecutorService executor, String message) throws IOException {
        if (executor != null) {
            try {
                executor.shutdownNow();
            } catch (RuntimeException error) {
                throw new Failure(message);
            }
        }
    }

    /*
     * Stops both private executors even when client cleanup fails; all propagated cleanup errors
     * have already been reduced to fixed connector-owned diagnostics.
     */
    private static void closeResources(
            CloseableHttpClient client, ExecutorService worker, ScheduledExecutorService timer)
            throws IOException {
        try (Closeable stopTimer = () -> stop(timer, "SonarQube deadline cleanup failed");
                Closeable stopWorker = () -> stop(worker, "SonarQube worker cleanup failed")) {
            safeClose(client, "SonarQube HTTP cleanup failed");
        }
    }

    /**
     * Carries only trusted fixed diagnostics/status codes. Native messages, causes and suppressed
     * transport data are never attached to this exception before the engine can log it.
     */
    private static final class Failure extends IOException {
        private static final long serialVersionUID = 1L;

        private Failure(String message) {
            super(message);
        }
    }

    /**
     * Groups the reader's private client/worker/timer for complete initialization and idempotent
     * lifecycle detachment. No shared executor or engine resource is closed here.
     */
    private static final class Resources implements Closeable {
        private final CloseableHttpClient client;
        private final ExecutorService worker;
        private final ScheduledExecutorService timer;

        private Resources(
                CloseableHttpClient client,
                ExecutorService worker,
                ScheduledExecutorService timer) {
            this.client = client;
            this.worker = worker;
            this.timer = timer;
        }

        @Override
        public void close() throws IOException {
            closeResources(client, worker, timer);
        }
    }

    /**
     * Aborts before closing unread or rejected entities. Every close failure is sanitized before
     * try-with-resources can attach it as a suppressed diagnostic to another failure.
     */
    private static final class Exchange implements Closeable {
        private final HttpGet request;
        private CloseableHttpResponse response;
        private InputStream body;

        private Exchange(HttpGet request) {
            this.request = request;
        }

        @Override
        public void close() throws IOException {
            try (Closeable closeResponse =
                            () -> safeClose(response, "SonarQube response cleanup failed");
                    Closeable closeBody = () -> safeClose(body, "SonarQube body cleanup failed")) {
                try {
                    request.abort();
                } catch (RuntimeException error) {
                    throw new Failure("SonarQube request cleanup failed");
                }
            }
        }
    }
}
