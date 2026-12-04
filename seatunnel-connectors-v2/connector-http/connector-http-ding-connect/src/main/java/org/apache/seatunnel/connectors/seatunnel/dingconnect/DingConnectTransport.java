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
package org.apache.seatunnel.connectors.seatunnel.dingconnect;

import okhttp3.Call;
import okhttp3.ConnectionPool;
import okhttp3.HttpUrl;
import okhttp3.MediaType;
import okhttp3.OkHttpClient;
import okhttp3.Request;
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
 * Makes explicitly bounded read-only requests to one Ding Connect HTTPS origin.
 *
 * <p>Authentication stays on the configured origin, while custom trust and cancellation are
 * isolated to this reader.
 */
final class DingConnectTransport implements AutoCloseable {
    private static final String RETRY_AFTER = "Retry-After";

    private final DingConnectConfig options;
    private final HttpUrl origin;
    private final OkHttpClient client;

    // Binding and removing the current call uses the same monitor as close.
    private Call running;
    private boolean closed;
    // Only the worker updates the next scheduled request time.
    private long nextRequestAt = System.nanoTime();

    DingConnectTransport(DingConnectConfig options) throws DingConnectReadException {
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
                                chain -> bindRetryAfter(chain.proceed(chain.request())));
        if (options.trustCertificate != null) {
            loadTrust(builder);
        }
        client = builder.build();
    }

    HttpUrl target(DingConnectResource resource) {
        return origin.newBuilder()
                .addPathSegment("api")
                .addPathSegment("V1")
                .addPathSegment(resource.method)
                .build();
    }

    /**
     * Reads a whole response under the deadline for this logical resource.
     *
     * <p>Only pre-response I/O and documented HTTP 429/503 are retried. A damaged success body
     * fails without claiming that the provider returned an empty catalog.
     */
    byte[] get(DingConnectResource resource, HttpUrl url, long deadline)
            throws DingConnectReadException, InterruptedException {
        Request.Builder request =
                new Request.Builder()
                        .url(url)
                        .header("api_key", options.token)
                        .header("Accept", "application/json")
                        .header("User-Agent", "Apache-SeaTunnel-DingConnect/1.0")
                        .get();
        if (options.correlationId != null) {
            request.header("X-Correlation-Id", options.correlationId);
        }
        Request read = request.build();
        String exhausted = "HTTPS retry budget exhausted";
        for (int attempt = 0; attempt < options.attempts; attempt++) {
            pace(resource, deadline);
            Call call = begin(read, resource, deadline);
            long delay = 200L << attempt;
            try (Response response = call.execute()) {
                int status = response.code();
                if (status == 200) {
                    return readBody(response, resource, deadline);
                }
                if (status != 429 && status != 503) {
                    if (status == 401 || status == 403) {
                        throw resource.failure(
                                "access denied (HTTP "
                                        + status
                                        + "); verify the API key and resource permissions");
                    }
                    throw resource.failure("provider rejected the request (HTTP " + status + ")");
                }
                exhausted = "HTTP " + status + " retry budget exhausted";
                if (attempt + 1 < options.attempts) {
                    delay = Math.max(delay, providerDelay(response, resource));
                }
            } catch (DingConnectReadException failure) {
                throw failure;
            } catch (SSLException failure) {
                throw resource.failure("TLS certificate or hostname validation failed");
            } catch (IOException failure) {
                checkDeadline(resource, deadline);
                if (call.isCanceled()) {
                    throw resource.failure("HTTPS request was cancelled");
                }
                exhausted = "HTTPS retry budget exhausted";
            } finally {
                nextRequestAt = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(options.interval);
                released(call);
            }
            if (attempt + 1 < options.attempts) {
                if (delay >= TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime())) {
                    throw resource.failure(exhausted + "; retry delay exceeds request deadline");
                }
                Thread.sleep(delay);
            }
        }
        throw resource.failure(exhausted);
    }

    /**
     * Keeps OkHttp's 503 follow-up from bypassing our attempt budget or parsing an oversized
     * numeric header as an integer. The maximum possible reader deadline is 600 seconds.
     */
    private static Response bindRetryAfter(Response response) {
        if (response.code() != 503) {
            return response;
        }
        List<String> values = response.headers(RETRY_AFTER);
        if (values.isEmpty()) {
            return response;
        }
        String value = values.get(0);
        if (values.size() != 1 || value.length() > 96) {
            return response.newBuilder().header(RETRY_AFTER, "invalid").build();
        }
        if (value.matches("[0-9]+")) {
            String seconds = value.replaceFirst("^0+", "");
            if (seconds.isEmpty()) {
                // An elapsed HTTP-date still means zero wait to the connector.
                return response.newBuilder()
                        .header(RETRY_AFTER, "Thu, 1 Jan 1970 00:00:00 GMT")
                        .build();
            }
            if (seconds.length() > 9) {
                // Any such interval exceeds even the maximum possible resource deadline.
                return response.newBuilder().header(RETRY_AFTER, "601").build();
            }
        }
        return response;
    }

    private static long providerDelay(Response response, DingConnectResource resource)
            throws DingConnectReadException {
        List<String> values = response.headers(RETRY_AFTER);
        if (values.isEmpty()) {
            if (response.code() == 429) {
                throw resource.failure(
                        "HTTP 429 did not supply Retry-After; cannot determine when quota is available");
            }
            return 0L;
        }
        if (values.size() != 1 || values.get(0).isEmpty() || values.get(0).length() > 96) {
            throw resource.failure("provider sent invalid Retry-After");
        }
        String value = values.get(0);
        try {
            if (value.matches("[0-9]+")) {
                return Math.multiplyExact(Long.parseLong(value), 1000L);
            }
            Instant when =
                    ZonedDateTime.parse(value, DateTimeFormatter.RFC_1123_DATE_TIME).toInstant();
            Duration delay = Duration.between(Instant.now(), when);
            if (delay.isNegative() || delay.isZero()) {
                return 0L;
            }
            // Round up to avoid retrying before the absolute server time.
            return Math.addExact(delay.toMillis(), delay.getNano() % 1000000 == 0 ? 0L : 1L);
        } catch (ArithmeticException | NumberFormatException overflow) {
            return Long.MAX_VALUE;
        } catch (DateTimeException invalid) {
            throw resource.failure("provider sent invalid Retry-After");
        }
    }

    private void pace(DingConnectResource resource, long deadline)
            throws DingConnectReadException, InterruptedException {
        for (long remaining = nextRequestAt - System.nanoTime();
                remaining > 0;
                remaining = nextRequestAt - System.nanoTime()) {
            if (remaining >= deadline - System.nanoTime()) {
                throw resource.failure("request spacing exceeds the resource deadline");
            }
            TimeUnit.NANOSECONDS.sleep(remaining);
        }
        checkDeadline(resource, deadline);
    }

    private byte[] readBody(Response response, DingConnectResource resource, long deadline)
            throws DingConnectReadException {
        // OkHttp strips negotiated gzip after installing the decoder; the following cap is decoded.
        String encoding = response.header("Content-Encoding");
        if (encoding != null && !"identity".equalsIgnoreCase(encoding)) {
            throw resource.failure("unsupported response compression");
        }
        ResponseBody body = response.body();
        MediaType type = body == null ? null : body.contentType();
        if (type == null
                || !"application".equals(type.type())
                || !"json".equals(type.subtype())
                || (type.parameter("charset") != null
                        && !StandardCharsets.UTF_8.equals(type.charset()))) {
            throw resource.failure("expected Content-Type application/json with UTF-8");
        }
        if (body.contentLength() > options.maxBytes) {
            throw resource.failure("response exceeds max_response_bytes");
        }
        try (InputStream source = body.byteStream();
                ByteArrayOutputStream captured = new ByteArrayOutputStream()) {
            byte[] buffer = new byte[8192];
            for (int count; (count = source.read(buffer)) >= 0; ) {
                checkDeadline(resource, deadline);
                if (count > options.maxBytes - captured.size()) {
                    throw resource.failure("response exceeds max_response_bytes");
                }
                captured.write(buffer, 0, count);
            }
            return captured.toByteArray();
        } catch (DingConnectReadException failure) {
            throw failure;
        } catch (IOException failure) {
            checkDeadline(resource, deadline);
            throw resource.failure("could not read the complete HTTPS response body");
        }
    }

    private synchronized Call begin(Request request, DingConnectResource resource, long deadline)
            throws DingConnectReadException {
        if (closed) {
            throw resource.failure("HTTPS request was cancelled");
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

    static void checkDeadline(DingConnectResource resource, long deadline)
            throws DingConnectReadException {
        if (System.nanoTime() - deadline >= 0L) {
            throw resource.failure("request deadline exceeded");
        }
        if (Thread.currentThread().isInterrupted()) {
            throw resource.failure("HTTPS request was cancelled");
        }
    }

    /**
     * Cancels the current request and releases the worker's private HTTP resources.
     *
     * <p>Cancellation prevents later attempts from opening a call on this client.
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

    private void loadTrust(OkHttpClient.Builder builder) throws DingConnectReadException {
        try {
            byte[] pem = options.trustCertificate.getBytes(StandardCharsets.US_ASCII);
            Collection<? extends Certificate> certificates =
                    CertificateFactory.getInstance("X.509")
                            .generateCertificates(new ByteArrayInputStream(pem));
            if (certificates.isEmpty() || certificates.size() > 16) {
                throw new DingConnectReadException(
                        "transport",
                        "trust_certificate must contain one to sixteen X.509 certificates");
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
        } catch (DingConnectReadException failure) {
            throw failure;
        } catch (IOException | GeneralSecurityException | RuntimeException failure) {
            throw new DingConnectReadException("transport", "could not load trust_certificate");
        }
        throw new DingConnectReadException("transport", "could not establish X.509 trust");
    }
}
