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
package org.apache.seatunnel.connectors.seatunnel.convex;

import okhttp3.Call;
import okhttp3.ConnectionPool;
import okhttp3.HttpUrl;
import okhttp3.MediaType;
import okhttp3.OkHttpClient;
import okhttp3.Request;
import okhttp3.RequestBody;
import okhttp3.Response;
import okhttp3.ResponseBody;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLException;
import javax.net.ssl.TrustManager;
import javax.net.ssl.TrustManagerFactory;
import javax.net.ssl.X509TrustManager;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.Proxy;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.time.DateTimeException;
import java.time.Duration;
import java.time.Instant;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Restricted Convex HTTPS client for one worker.
 *
 * <p>Every request stays on the configured origin. The deadline covers pacing, retries and parsing.
 * A custom trust store belongs to this client alone.
 */
final class ConvexTransport implements AutoCloseable {
    private static final int MAX_PEM_BYTES = 65536;
    private static final MediaType JSON = MediaType.get("application/json; charset=utf-8");
    private final ConvexConnection options;
    private final HttpUrl origin;
    private final OkHttpClient client;

    // The same monitor binds close to the active call.
    private Call running;
    private boolean closed;
    // Only the acquisition worker changes the next permitted HTTP start time.
    private long nextRequestAt = System.nanoTime();

    ConvexTransport(ConvexConnection options) throws ConvexReadException {
        this.options = options;
        origin = HttpUrl.get(options.origin);
        OkHttpClient.Builder builder =
                new OkHttpClient.Builder()
                        .proxy(Proxy.NO_PROXY)
                        .followRedirects(false)
                        .followSslRedirects(false)
                        .retryOnConnectionFailure(false)
                        .connectionPool(new ConnectionPool(1, 20L, TimeUnit.SECONDS))
                        .connectTimeout(options.timeout, TimeUnit.MILLISECONDS)
                        .readTimeout(options.timeout, TimeUnit.MILLISECONDS)
                        .callTimeout(options.timeout, TimeUnit.MILLISECONDS)
                        .addNetworkInterceptor(
                                chain -> {
                                    Response response = chain.proceed(chain.request());
                                    String retry = response.header("Retry-After");
                                    // The library reissues 503/zero even with connection retries
                                    // disabled.
                                    if (response.code() == 503
                                            && retry != null
                                            && retry.matches("0+")) {
                                        List<String> values = response.headers("Retry-After");
                                        Response.Builder bounded =
                                                response.newBuilder().removeHeader("Retry-After");
                                        if (values.size() > 1) {
                                            // Preserve malformed timing while preventing the
                                            // implicit follow-up.
                                            bounded.header(
                                                    "Retry-After", String.join(", ", values));
                                        }
                                        return bounded.build();
                                    }
                                    return response;
                                });
        if (options.trustCertificate != null) {
            loadTrust(builder);
        }
        client = builder.build();
    }

    /**
     * Sends a read-only GET or POST on the fixed Convex deployment.
     *
     * <p>The bounded retries apply to requests which do not mutate provider state.
     */
    byte[] read(String operation, HttpUrl url, String body, long deadline)
            throws ConvexReadException, InterruptedException {
        return execute(operation, request(url, body), true, deadline);
    }

    /**
     * Issues one native mutation and requires the provider's empty acknowledgement.
     *
     * <p>The server can commit a prefix before an error arrives, so a dispatched mutation is never
     * automatically repeated.
     */
    void mutate(String operation, HttpUrl url, String body, long deadline)
            throws ConvexReadException, InterruptedException {
        execute(operation, request(url, body), false, deadline);
    }

    private Request request(HttpUrl url, String body) {
        Request.Builder request =
                new Request.Builder()
                        .url(url)
                        .header("Authorization", "Convex " + options.token)
                        .header("Accept", "application/json")
                        .header("User-Agent", "Apache-SeaTunnel-Convex/1.0");
        return (body == null ? request.get() : request.post(RequestBody.create(body, JSON)))
                .build();
    }

    private byte[] execute(String operation, Request request, boolean reading, long deadline)
            throws ConvexReadException, InterruptedException {
        int attempts = reading ? options.attempts : 1;
        String exhausted = "HTTPS retry budget exhausted";
        for (int attempt = 0; attempt < attempts; attempt++) {
            checkDeadline(operation, deadline);
            pace(operation, deadline);
            Call call = begin(request, operation, deadline);
            long delay = 200L << attempt;
            try (Response response = call.execute()) {
                int status = response.code();
                if (status == 200) {
                    if (reading) {
                        return readBody(response, operation);
                    }
                    ResponseBody body = response.body();
                    if (body != null && body.byteStream().read() != -1) {
                        throw failure(
                                operation,
                                "invalid mutation acknowledgement; outcome may be partial or unknown");
                    }
                    return new byte[0];
                }
                if (!reading && status != 401 && status != 403) {
                    throw failure(
                            operation,
                            "mutation not acknowledged (HTTP "
                                    + status
                                    + "); outcome may be partial or unknown");
                }
                if (!retryable(status)) {
                    if (status == 401 || status == 403) {
                        throw failure(
                                operation,
                                "access denied (HTTP "
                                        + status
                                        + "); verify the API key and selected resource permissions");
                    }
                    throw failure(operation, "provider rejected the request (HTTP " + status + ")");
                }
                if (status == 429) {
                    delay = 1000L << attempt;
                }
                delay = Math.max(delay, serverDelay(response, operation));
                exhausted = "HTTP " + status + " retry budget exhausted";
            } catch (ConvexReadException failure) {
                throw failure;
            } catch (SSLException failure) {
                throw failure(operation, "TLS certificate or hostname validation failed");
            } catch (IOException failure) {
                if (!reading) {
                    throw failure(
                            operation,
                            "mutation reply was lost; outcome may be partial or unknown");
                }
                checkDeadline(operation, deadline);
                if (call.isCanceled() || Thread.currentThread().isInterrupted()) {
                    throw failure(operation, "HTTPS request was cancelled");
                }
                exhausted = "HTTPS retry budget exhausted";
            } finally {
                // Measure from completion so a slow handshake cannot consume the gap at the server.
                nextRequestAt = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(options.interval);
                released(call);
            }
            if (attempt + 1 < attempts) {
                if (delay >= TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime())) {
                    throw failure(operation, "retry delay exceeds request deadline");
                }
                Thread.sleep(delay);
            }
        }
        throw failure(operation, exhausted);
    }

    HttpUrl.Builder target() {
        return origin.newBuilder();
    }

    private static ConvexReadException failure(String operation, String detail) {
        return new ConvexReadException(operation, detail);
    }

    private static boolean retryable(int code) {
        return code == 408
                || code == 429
                || code == 500
                || code == 502
                || code == 503
                || code == 504;
    }

    private static long serverDelay(Response response, String operation)
            throws ConvexReadException {
        List<String> timing = response.headers("Retry-After");
        if (timing.isEmpty()) {
            return 0L;
        }
        if (timing.size() != 1 || timing.get(0).isEmpty() || timing.get(0).length() > 96) {
            throw failure(operation, "provider sent invalid retry timing");
        }
        String value = timing.get(0);
        try {
            if (value.matches("[0-9]+")) {
                return Math.multiplyExact(Long.parseLong(value), 1000L);
            }
            return until(
                    Instant.now(),
                    ZonedDateTime.parse(value, DateTimeFormatter.RFC_1123_DATE_TIME).toInstant());
        } catch (ArithmeticException | NumberFormatException overflow) {
            return Long.MAX_VALUE;
        } catch (DateTimeException invalid) {
            throw failure(operation, "provider sent invalid retry timing");
        }
    }

    private void pace(String operation, long deadline)
            throws ConvexReadException, InterruptedException {
        for (long remaining = nextRequestAt - System.nanoTime();
                remaining > 0;
                remaining = nextRequestAt - System.nanoTime()) {
            if (remaining >= deadline - System.nanoTime()) {
                throw failure(operation, "request spacing exceeds the page deadline");
            }
            TimeUnit.NANOSECONDS.sleep(remaining);
        }
        checkDeadline(operation, deadline);
    }

    private static long until(Instant now, Instant target) {
        Duration remaining = Duration.between(now, target);
        if (remaining.isZero() || remaining.isNegative()) {
            return 0L;
        }
        // Round up: never retry just before the advertised boundary.
        return Math.addExact(remaining.toMillis(), remaining.getNano() % 1000000 == 0 ? 0L : 1L);
    }

    private byte[] readBody(Response response, String operation) throws IOException {
        // OkHttp unwraps negotiated gzip and exposes decoded bytes to the limit below.
        String encoding = response.header("Content-Encoding");
        if (encoding != null && !"identity".equalsIgnoreCase(encoding)) {
            throw failure(operation, "unsupported response compression");
        }
        ResponseBody body = response.body();
        MediaType type = body == null ? null : body.contentType();
        if (type == null
                || !"application".equals(type.type())
                || !"json".equals(type.subtype())
                || (type.parameter("charset") != null
                        && !StandardCharsets.UTF_8.equals(type.charset()))) {
            throw failure(operation, "expected Content-Type application/json with UTF-8");
        }
        if (body.contentLength() > options.maxBytes) {
            throw failure(operation, "response exceeds max_response_bytes");
        }
        try (InputStream source = body.byteStream();
                ByteArrayOutputStream captured = new ByteArrayOutputStream()) {
            byte[] buffer = new byte[8192];
            for (int count; (count = source.read(buffer)) >= 0; ) {
                if (count > options.maxBytes - captured.size()) {
                    throw failure(operation, "response exceeds max_response_bytes");
                }
                captured.write(buffer, 0, count);
            }
            return captured.toByteArray();
        }
    }

    private synchronized Call begin(Request request, String operation, long deadline)
            throws ConvexReadException {
        if (closed) {
            throw failure(operation, "HTTPS request was cancelled");
        }
        running = client.newCall(request);
        running.timeout().deadlineNanoTime(deadline);
        return running;
    }

    private synchronized void released(Call call) {
        if (running == call) {
            running = null;
        }
    }

    static void checkDeadline(String operation, long deadline) throws ConvexReadException {
        if (System.nanoTime() - deadline >= 0L) {
            throw failure(operation, "request deadline exceeded");
        }
    }

    /**
     * Cancels in-flight I/O and releases this connector's private connection pool.
     *
     * <p>The JVM trust configuration and other clients are untouched.
     */
    @Override
    public synchronized void close() {
        if (!closed) {
            closed = true;
            if (running != null) {
                running.cancel();
            }
            client.connectionPool().evictAll();
            client.dispatcher().executorService().shutdownNow();
        }
    }

    private void loadTrust(OkHttpClient.Builder builder) throws ConvexReadException {
        try {
            Path path = Path.of(options.trustCertificate);
            if (!Files.isRegularFile(path)) {
                throw new ConvexReadException(
                        "transport", "trust_certificate is not a regular file");
            }
            byte[] pem;
            try (InputStream source = Files.newInputStream(path)) {
                pem = source.readNBytes(MAX_PEM_BYTES + 1);
            }
            if (pem.length == 0 || pem.length > MAX_PEM_BYTES) {
                throw new ConvexReadException("transport", "trust_certificate has an invalid size");
            }
            Collection<? extends Certificate> certificates =
                    CertificateFactory.getInstance("X.509")
                            .generateCertificates(new ByteArrayInputStream(pem));
            if (certificates.isEmpty() || certificates.size() > 16) {
                throw new ConvexReadException(
                        "transport", "trust_certificate must contain a bounded X.509 chain");
            }
            KeyStore store = KeyStore.getInstance(KeyStore.getDefaultType());
            store.load(null);
            int index = 0;
            for (Certificate certificate : certificates) {
                store.setCertificateEntry("ca-" + index++, certificate);
            }
            TrustManagerFactory factory =
                    TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            factory.init(store);
            for (TrustManager trust : factory.getTrustManagers()) {
                if (trust instanceof X509TrustManager) {
                    X509TrustManager manager = (X509TrustManager) trust;
                    SSLContext tls = SSLContext.getInstance("TLS");
                    tls.init(null, new TrustManager[] {manager}, null);
                    builder.sslSocketFactory(tls.getSocketFactory(), manager);
                    return;
                }
            }
        } catch (ConvexReadException failure) {
            throw failure;
        } catch (IOException | GeneralSecurityException | RuntimeException failure) {
            throw new ConvexReadException("transport", "could not load trust_certificate");
        }
        throw new ConvexReadException("transport", "could not establish X.509 trust");
    }
}
