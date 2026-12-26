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

package org.apache.seatunnel.connectors.seatunnel.customerio;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;

import org.apache.seatunnel.connectors.seatunnel.customerio.CustomerIOJson.Failure;

import org.apache.http.Header;
import org.apache.http.HttpEntity;
import org.apache.http.HttpException;
import org.apache.http.HttpRequest;
import org.apache.http.HttpResponse;
import org.apache.http.NoHttpResponseException;
import org.apache.http.config.ConnectionConfig;
import org.apache.http.config.MessageConstraints;
import org.apache.http.entity.ByteArrayEntity;
import org.apache.http.entity.ContentType;
import org.apache.http.impl.DefaultBHttpClientConnection;
import org.apache.http.impl.DefaultBHttpClientConnectionFactory;
import org.apache.http.message.BasicHttpEntityEnclosingRequest;
import org.apache.http.message.BasicHttpRequest;
import org.apache.http.protocol.BasicHttpContext;
import org.apache.http.protocol.HttpRequestExecutor;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.SSLSocketFactory;
import javax.net.ssl.TrustManagerFactory;

import java.io.ByteArrayInputStream;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.Arrays;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.zip.GZIPInputStream;
import java.util.zip.ZipException;

/**
 * Fixed-origin REST transport with one bounded read operation at a time. HTTP framing is handled
 * without installing request, URI, or wire loggers.
 */
final class CustomerIOHttp implements AutoCloseable {
    private static final DefaultBHttpClientConnectionFactory CONNECTIONS =
            new DefaultBHttpClientConnectionFactory(
                    ConnectionConfig.custom()
                            .setMessageConstraints(
                                    MessageConstraints.custom()
                                            .setMaxHeaderCount(64)
                                            .setMaxLineLength(8192)
                                            .build())
                            .build());

    private final CustomerIOTransport config;
    private final String authorization;
    private final ExecutorService worker =
            Executors.newSingleThreadExecutor(
                    job -> {
                        Thread thread = new Thread(job, "seatunnel-customerio-https");
                        thread.setDaemon(true);
                        return thread;
                    });
    private final AtomicReference<Socket> connection = new AtomicReference<>();
    private final AtomicReference<Future<Reply>> inFlight = new AtomicReference<>();
    private final Object waitLock = new Object();
    private volatile boolean closed;
    private SSLSocketFactory sockets;

    CustomerIOHttp(CustomerIOTransport config) {
        this.config = config;
        this.authorization = config.authorization;
    }

    /**
     * Reads App API data under one deadline, including retries of read-only search POSTs.
     *
     * <p>Repeating a stable search body has no remote write effects.
     */
    JsonNode read(String target, byte[] body) throws IOException {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(config.deadlineMs);
        for (int attempt = 1; ; attempt++) {
            checkActive(deadline);
            Reply reply = exchange(target, body, false, deadline);
            if (reply.status == 200) {
                checkActive(deadline);
                return CustomerIOJson.parse(reply.body);
            }
            boolean retry =
                    reply.status == 0
                            || reply.status == 408
                            || reply.status == 429
                            || reply.status == 500
                            || reply.status == 502
                            || reply.status == 503
                            || reply.status == 504;
            if (!retry || attempt == config.maxAttempts) {
                throw CustomerIOJson.failure(statusDetail(reply.status, retry));
            }
            long baseMs = 200L << Math.min(attempt - 1, 5);
            long delay =
                    Math.max(
                            reply.retryAfter,
                            ThreadLocalRandom.current().nextLong(baseMs, baseMs * 2));
            await(deadline, delay);
        }
    }

    /**
     * Sends one side-effecting batch. Every response or transport failure is returned once.
     *
     * <p>A timeout or disconnect can occur after the provider has accepted an entry.
     */
    Reply write(byte[] body) throws IOException {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(config.deadlineMs);
        checkActive(deadline);
        Reply reply = exchange("/api/v2/batch", body, true, deadline);
        checkActive(deadline);
        return reply;
    }

    private void checkActive(long deadline) throws Failure {
        if (closed || Thread.currentThread().isInterrupted()) {
            throw CustomerIOJson.failure("request canceled");
        }
        if (deadline - System.nanoTime() <= 0) {
            throw CustomerIOJson.failure("request deadline exceeded");
        }
    }

    private static String statusDetail(int status, boolean retry) {
        if (status == 0) {
            return "retry limit reached after a temporary HTTPS connection failure";
        }
        if (status == 401) {
            return "HTTP 401; check the App API bearer key and region";
        }
        if (status == 403) {
            return "HTTP 403; check the App API key's endpoint permissions";
        }
        return (retry ? "retry limit reached after " : "") + "HTTP " + status;
    }

    private Reply exchange(String target, byte[] body, boolean write, long deadline)
            throws IOException {
        Future<Reply> future;
        try {
            future = worker.submit(() -> request(target, body, write, deadline));
        } catch (RejectedExecutionException e) {
            throw CustomerIOJson.failure("request canceled");
        }
        inFlight.set(future);
        try {
            if (closed) {
                throw CustomerIOJson.failure("request canceled");
            }
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0) {
                throw CustomerIOJson.failure("request deadline exceeded");
            }
            return future.get(remaining, TimeUnit.NANOSECONDS);
        } catch (TimeoutException e) {
            throw CustomerIOJson.failure("request deadline exceeded");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw CustomerIOJson.failure("request canceled");
        } catch (CancellationException e) {
            throw CustomerIOJson.failure("request canceled");
        } catch (ExecutionException e) {
            if (e.getCause() instanceof Failure) {
                throw (Failure) e.getCause();
            }
            throw CustomerIOJson.failure("HTTPS or TLS exchange failed");
        } finally {
            inFlight.compareAndSet(future, null);
            if (!future.isDone()) {
                future.cancel(true);
                closeSocket(connection.getAndSet(null));
            }
        }
    }

    /**
     * Opens a cancellable TLS socket for one request. Using the HTTP framing layer directly keeps
     * redirect, proxy, credential and wire logging policies local to the configured site.
     */
    private Reply request(String target, byte[] body, boolean write, long deadline)
            throws IOException {
        Socket raw = new Socket();
        connection.set(raw);
        try {
            if (closed || Thread.currentThread().isInterrupted()) {
                throw CustomerIOJson.failure("request canceled");
            }
            raw.connect(
                    new InetSocketAddress(config.host, 443),
                    timeout(deadline, config.connectTimeout));
            raw.setSoTimeout(timeout(deadline, config.readTimeout));
            SSLSocketFactory factory = socketFactory();
            try (SSLSocket tls = (SSLSocket) factory.createSocket(raw, config.host, 443, true)) {
                SSLParameters parameters = tls.getSSLParameters();
                parameters.setEndpointIdentificationAlgorithm("HTTPS");
                tls.setSSLParameters(parameters);
                tls.setEnabledProtocols(
                        Arrays.stream(tls.getEnabledProtocols())
                                .filter(value -> "TLSv1.2".equals(value) || "TLSv1.3".equals(value))
                                .toArray(String[]::new));
                tls.startHandshake();
                tls.setSoTimeout(timeout(deadline, config.readTimeout));
                DefaultBHttpClientConnection protocol = CONNECTIONS.createConnection(tls);
                HttpRequest request = buildRequest(target, body);
                request.setHeader("Host", config.host);
                request.setHeader("Cache-Control", "no-cache");
                request.setHeader("Authorization", authorization);
                request.setHeader("Accept", "application/json");
                request.setHeader("Accept-Encoding", "gzip");
                request.setHeader("Connection", "close");
                request.setHeader("User-Agent", "Apache-SeaTunnel-CustomerIO");
                HttpResponse response =
                        new HttpRequestExecutor()
                                .execute(request, protocol, new BasicHttpContext());
                int status = response.getStatusLine().getStatusCode();
                byte[] payload = null;
                if ((!write && status == 200) || (write && status == 207)) {
                    payload = readBody(response, config.maxBytes);
                }
                return new Reply(payload, status, write ? 0 : retryAfter(response));
            }
        } catch (SafeFailure e) {
            throw CustomerIOJson.failure(e.getMessage());
        } catch (Failure error) {
            throw error;
        } catch (SocketTimeoutException | SocketException | NoHttpResponseException ignored) {
            checkActive(deadline);
            return new Reply(null, 0, 0);
        } catch (ZipException ignored) {
            throw CustomerIOJson.failure("malformed gzip response");
        } catch (IOException | HttpException | IllegalArgumentException ignored) {
            if (deadline - System.nanoTime() <= 0) {
                throw CustomerIOJson.failure("request deadline exceeded");
            }
            throw CustomerIOJson.failure(
                    closed ? "request canceled" : "HTTPS or TLS exchange failed");
        } finally {
            connection.compareAndSet(raw, null);
            closeSocket(raw);
        }
    }

    private HttpRequest buildRequest(String target, byte[] body) {
        if (body == null) {
            return new BasicHttpRequest("GET", target);
        }
        BasicHttpEntityEnclosingRequest request =
                new BasicHttpEntityEnclosingRequest("POST", target);
        request.setEntity(new ByteArrayEntity(body, ContentType.APPLICATION_JSON));
        request.setHeader("Content-Length", Integer.toString(body.length));
        request.setHeader("Content-Type", "application/json");
        return request;
    }

    /**
     * Loads an optional engine-local trust anchor with a finite read size.
     *
     * <p>This factory is confined to this connector instance. The request always verifies the
     * configured regional Customer.io hostname and uses the default JVM trust anchors when no file
     * is configured.
     */
    private SSLSocketFactory socketFactory() throws IOException {
        if (sockets != null) {
            return sockets;
        }
        if (config.trustCertificate == null) {
            sockets = (SSLSocketFactory) SSLSocketFactory.getDefault();
            return sockets;
        }
        int limit = 1024 * 1024;
        try {
            Path path = Path.of(config.trustCertificate);
            if (!Files.isRegularFile(path) || Files.size(path) > limit) {
                throw new SafeFailure("tls_trust_certificate must be a regular file up to 1 MiB");
            }
            byte[] bytes;
            try (InputStream input = Files.newInputStream(path)) {
                bytes = input.readNBytes(limit + 1);
            }
            if (bytes.length == 0 || bytes.length > limit) {
                throw new SafeFailure(
                        "tls_trust_certificate must contain a PEM or DER certificate");
            }
            KeyStore trust = KeyStore.getInstance(KeyStore.getDefaultType());
            trust.load(null, null);
            int number = 0;
            for (Certificate entry :
                    CertificateFactory.getInstance("X.509")
                            .generateCertificates(new ByteArrayInputStream(bytes))) {
                trust.setCertificateEntry("customerio-ca-" + number++, entry);
            }
            if (number == 0) {
                throw new SafeFailure(
                        "tls_trust_certificate must contain a PEM or DER certificate");
            }
            TrustManagerFactory managers =
                    TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            managers.init(trust);
            SSLContext context = SSLContext.getInstance("TLS");
            context.init(null, managers.getTrustManagers(), null);
            sockets = context.getSocketFactory();
            return sockets;
        } catch (SafeFailure known) {
            throw known;
        } catch (IOException | GeneralSecurityException | IllegalArgumentException ignored) {
            throw new SafeFailure("could not read tls_trust_certificate");
        }
    }

    private void await(long deadline, long delayMs) throws IOException {
        long nanos = TimeUnit.MILLISECONDS.toNanos(delayMs);
        long now = System.nanoTime();
        if (deadline - now <= nanos) {
            throw CustomerIOJson.failure(
                    delayMs == 0
                            ? "request deadline exceeded"
                            : "retry delay exceeds request deadline");
        }
        long wake = now + nanos;
        synchronized (waitLock) {
            while (!closed && wake - System.nanoTime() > 0) {
                try {
                    TimeUnit.NANOSECONDS.timedWait(waitLock, Math.max(1, wake - System.nanoTime()));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw CustomerIOJson.failure("request canceled");
                }
            }
        }
    }

    private static int timeout(long deadline, int cap) throws IOException {
        long remaining = deadline - System.nanoTime();
        if (remaining <= 0) {
            throw new SafeFailure("request deadline exceeded");
        }
        return (int) Math.min(cap, Math.max(1, TimeUnit.NANOSECONDS.toMillis(remaining)));
    }

    /**
     * Cancels a pending exchange and retry wait without acquiring reader progress locks.
     *
     * <p>Closing the active socket also interrupts a reader blocked in TLS or the response body.
     */
    @Override
    public void close() {
        closed = true;
        Future<Reply> future = inFlight.getAndSet(null);
        if (future != null) {
            future.cancel(true);
        }
        closeSocket(connection.getAndSet(null));
        worker.shutdownNow();
        synchronized (waitLock) {
            waitLock.notifyAll();
        }
    }

    private static void closeSocket(Socket raw) {
        if (raw != null) {
            try {
                raw.close();
            } catch (IOException ignored) {
                // The safe request failure or cancellation is reported by the reader.
            }
        }
    }

    /**
     * Carries a validated success body or a status code and sanitized retry delay.
     *
     * <p>Only a sanitized retry delay is kept from rate-limit response metadata.
     */
    static final class Reply {
        final byte[] body;
        final int status;
        final long retryAfter;

        Reply(byte[] body, int status, long retryAfter) {
            this.body = body;
            this.status = status;
            this.retryAfter = retryAfter;
        }
    }

    /**
     * A bounded-I/O or framing error with a fixed message suitable for the job log.
     *
     * <p>Only locally defined bounds and framing messages may be carried by this error.
     */
    private static final class SafeFailure extends IOException {
        SafeFailure(String reason) {
            super(reason);
        }
    }

    /**
     * Bounds both encoded and decoded bodies, including responses with unknown wire length.
     *
     * @param response HTTP response to decode
     * @param limit maximum wire and expanded byte count
     * @return the decoded body
     * @throws IOException if response framing or size is invalid
     */
    private static byte[] readBody(HttpResponse response, int limit) throws IOException {
        HttpEntity entity = response.getEntity();
        Header[] lengths = response.getHeaders("Content-Length");
        Header[] transfer = response.getHeaders("Transfer-Encoding");
        Header[] encoding = response.getHeaders("Content-Encoding");
        if (entity == null
                || lengths.length > 1
                || transfer.length > 1
                || encoding.length > 1
                || response.containsHeader("Content-Range")
                || (transfer.length > 0
                        && (lengths.length > 0
                                || !"chunked".equalsIgnoreCase(transfer[0].getValue())))) {
            throw new SafeFailure("malformed or partial response framing");
        }
        if (entity.getContentLength() > limit) {
            throw new SafeFailure("response exceeds max_response_bytes");
        }
        InputStream wire = new Bounded(entity.getContent(), limit);
        String coding = encoding.length == 0 ? "identity" : encoding[0].getValue().trim();
        if ("identity".equalsIgnoreCase(coding)) {
            return wire.readAllBytes();
        }
        if (!"gzip".equalsIgnoreCase(coding)) {
            throw new SafeFailure("unsupported Content-Encoding");
        }
        try (InputStream gzip = new GZIPInputStream(wire)) {
            byte[] result = new Bounded(gzip, limit).readAllBytes();
            if (wire.read() != -1) {
                throw new SafeFailure("unexpected trailing compressed response bytes");
            }
            return result;
        }
    }

    private static long retryAfter(HttpResponse response) {
        long now = System.currentTimeMillis();
        Header header = response.getFirstHeader("Retry-After");
        Long seconds = unsigned(header);
        long delay = seconds == null ? 0 : TimeUnit.SECONDS.toMillis(seconds);
        if (header != null && seconds == null) {
            try {
                long date =
                        ZonedDateTime.parse(
                                        header.getValue().trim(),
                                        DateTimeFormatter.RFC_1123_DATE_TIME)
                                .toInstant()
                                .toEpochMilli();
                delay = Math.max(0, date - now);
            } catch (DateTimeParseException | ArithmeticException ignored) {
                // Invalid retry advice falls back to the finite local retry schedule.
            }
        }
        return delay;
    }

    private static Long unsigned(Header header) {
        if (header == null) {
            return null;
        }
        String value = header.getValue().trim();
        if (value.isEmpty() || !value.chars().allMatch(ch -> ch >= '0' && ch <= '9')) {
            return null;
        }
        try {
            return Long.parseLong(value);
        } catch (NumberFormatException ignored) {
            return Long.MAX_VALUE;
        }
    }

    /**
     * Limits wire or decoded bytes without draining unfinished HTTP response entities. Underlying
     * streams are owned by the socket lifecycle.
     */
    private static final class Bounded extends FilterInputStream {
        private int remaining;

        Bounded(InputStream input, int limit) {
            super(input);
            remaining = limit;
        }

        @Override
        public int read() throws IOException {
            int value = in.read();
            if (value >= 0 && remaining-- == 0) {
                throw new SafeFailure("response exceeds max_response_bytes");
            }
            return value;
        }

        @Override
        public int read(byte[] values, int offset, int count) throws IOException {
            int size = in.read(values, offset, Math.min(count, remaining + 1));
            if (size > remaining) {
                throw new SafeFailure("response exceeds max_response_bytes");
            }
            if (size > 0) {
                remaining -= size;
            }
            return size;
        }

        @Override
        public void close() {}
    }
}
