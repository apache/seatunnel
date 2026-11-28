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

package org.apache.seatunnel.connectors.seatunnel.httpserver;

import org.apache.seatunnel.connectors.seatunnel.httpserver.HttpServerLedger.Admission;
import org.apache.seatunnel.connectors.seatunnel.httpserver.HttpServerLedger.Receipt;
import org.apache.seatunnel.connectors.seatunnel.httpserver.HttpServerLedger.Request;
import org.apache.seatunnel.connectors.seatunnel.httpserver.HttpServerPayload.InvalidPayload;

import org.apache.http.Header;
import org.apache.http.HttpEntity;
import org.apache.http.HttpEntityEnclosingRequest;
import org.apache.http.HttpException;
import org.apache.http.HttpRequest;
import org.apache.http.HttpResponse;
import org.apache.http.HttpVersion;
import org.apache.http.ProtocolVersion;
import org.apache.http.config.ConnectionConfig;
import org.apache.http.config.MessageConstraints;
import org.apache.http.impl.DefaultBHttpServerConnection;
import org.apache.http.impl.DefaultBHttpServerConnectionFactory;
import org.apache.http.impl.EnglishReasonPhraseCatalog;
import org.apache.http.message.BasicHttpResponse;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLServerSocket;

import java.io.ByteArrayInputStream;
import java.io.EOFException;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.KeyStore.PrivateKeyEntry;
import java.security.MessageDigest;
import java.util.Arrays;
import java.util.Enumeration;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Pattern;
import java.util.zip.GZIPInputStream;
import java.util.zip.ZipException;

/**
 * Hosts a bounded HTTP/1.1 receiver on the source worker.
 *
 * <p>The connection owns one request, with separate finite upload and response phases.
 */
final class HttpServerTransport implements AutoCloseable {
    private static final int KEYSTORE_LIMIT = 2 * 1024 * 1024;
    private static final Pattern MEDIA = Pattern.compile("[a-z0-9!#$&^_.+-]+/[a-z0-9!#$&^_.+-]+");
    private static final DefaultBHttpServerConnectionFactory CONNECTIONS =
            new DefaultBHttpServerConnectionFactory(
                    ConnectionConfig.custom()
                            .setMessageConstraints(
                                    MessageConstraints.custom()
                                            .setMaxHeaderCount(32)
                                            .setMaxLineLength(8192)
                                            .build())
                            .build());

    private final HttpServerConfig config;
    private final HttpServerLedger ledger;
    private final byte[] tokenHash;
    private final AtomicReference<ServerSocket> listener = new AtomicReference<>();
    private final Set<Socket> sockets = ConcurrentHashMap.newKeySet();
    private final AtomicBoolean closed = new AtomicBoolean();
    private final AtomicReference<IOException> failure = new AtomicReference<>();
    private final ScheduledThreadPoolExecutor deadlines =
            new ScheduledThreadPoolExecutor(
                    1, work -> daemon(work, "seatunnel-http-server-deadline"));
    private final ThreadPoolExecutor handlers;

    HttpServerTransport(HttpServerConfig config, HttpServerLedger ledger) {
        this.config = config;
        this.ledger = ledger;
        this.tokenHash = config.token == null ? null : HttpServerPayload.tokenDigest(config.token);
        deadlines.setRemoveOnCancelPolicy(true);
        handlers =
                new ThreadPoolExecutor(
                        config.maxClients,
                        config.maxClients,
                        0L,
                        TimeUnit.MILLISECONDS,
                        new SynchronousQueue<>(),
                        worker -> daemon(worker, "seatunnel-http-server-request"));
    }

    /**
     * Binds exactly one configured port after the source owns its restored split.
     *
     * <p>On sticky cancellation no socket can remain open after a racing bind.
     */
    void start() throws IOException {
        if (closed.get() || listener.get() != null) {
            return;
        }
        ServerSocket bound = serverSocket();
        if (!listener.compareAndSet(null, bound)) {
            bound.close();
            return;
        }
        try {
            if (!closed.get()) {
                bound.setReuseAddress(true);
                bound.bind(new InetSocketAddress(config.address, config.port), config.maxClients);
                if (!closed.get()) {
                    daemon(() -> accept(bound), "seatunnel-http-server-listener").start();
                    return;
                }
            }
        } catch (IOException ignored) {
            if (!closed.get()) {
                throw new IOException("HttpServer source: could not bind the configured listener");
            }
        } finally {
            if (!bound.isBound() || closed.get()) {
                listener.compareAndSet(bound, null);
                bound.close();
            }
        }
    }

    void checkFailure() throws IOException {
        IOException cause = failure.get();
        if (cause != null && !closed.get()) {
            throw cause;
        }
    }

    private void accept(ServerSocket bound) {
        while (!closed.get()) {
            Socket socket;
            try {
                socket = bound.accept();
            } catch (IOException ignored) {
                if (!closed.get()) {
                    failure.set(
                            new IOException(
                                    "HttpServer source: listener stopped receiving connections"));
                }
                return;
            }
            sockets.add(socket);
            try {
                if (!closed.get()) {
                    handlers.execute(() -> handle(socket));
                    continue;
                }
            } catch (RejectedExecutionException ignored) {
                // A saturated handler pool does not queue any more open connections.
            }
            forget(socket);
        }
    }

    /**
     * Enforces a wall-clock upload limit even while a client continually sends bytes.
     *
     * <p>Waiting for acknowledgement never holds the reader or ledger lock.
     */
    private void handle(Socket socket) {
        ScheduledFuture<?> deadline = null;
        try {
            if (closed.get()) {
                return;
            }
            long expires = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(config.readTimeoutMs);
            deadline =
                    deadlines.schedule(
                            () -> closeSocket(socket), config.readTimeoutMs, TimeUnit.MILLISECONDS);
            socket.setSoTimeout(config.readTimeoutMs);
            DefaultBHttpServerConnection connection = CONNECTIONS.createConnection(socket);
            Decision decision = receive(connection, expires);
            deadline.cancel(false);
            deadline =
                    deadlines.schedule(
                            () -> closeSocket(socket),
                            config.ackTimeoutMs + 1000L,
                            TimeUnit.MILLISECONDS);
            int status = decision.status();
            if (!closed.get()) {
                respond(connection, status, status == 202 ? decision.requestId : null);
            }
        } catch (IOException | HttpException | RejectedExecutionException ignored) {
            // A closed, timed out or incomplete connection is an unknown outcome for its sender.
        } finally {
            if (deadline != null) {
                deadline.cancel(false);
            }
            forget(socket);
        }
    }

    private Decision receive(DefaultBHttpServerConnection connection, long expires)
            throws IOException, HttpException {
        HttpRequest message;
        try {
            message = connection.receiveRequestHeader();
        } catch (HttpException ignored) {
            return new Decision(400);
        }
        ProtocolVersion version = message.getRequestLine().getProtocolVersion();
        if (!HttpVersion.HTTP_1_1.equals(version) && !HttpVersion.HTTP_1_0.equals(version)) {
            return new Decision(505);
        }
        if (HttpVersion.HTTP_1_1.equals(version)
                && (message.getHeaders("Host").length != 1
                        || message.getFirstHeader("Host").getValue().isBlank())) {
            return new Decision(400);
        }
        String target = message.getRequestLine().getUri();
        if (!config.path.equals(target)) {
            return new Decision(404);
        }
        String method = message.getRequestLine().getMethod();
        if (!"POST".equals(method) && !"PUT".equals(method)) {
            return new Decision(405);
        }
        if (!authorized(message)) {
            return new Decision(401);
        }
        if (!(message instanceof HttpEntityEnclosingRequest)) {
            return new Decision(400);
        }
        try {
            return decode(connection, (HttpEntityEnclosingRequest) message, method, expires);
        } catch (InvalidPayload rejected) {
            return new Decision(rejected.status);
        } catch (HttpException | EOFException | ZipException ignored) {
            return new Decision(400);
        }
    }

    private Decision decode(
            DefaultBHttpServerConnection connection,
            HttpEntityEnclosingRequest message,
            String method,
            long expires)
            throws IOException, HttpException {
        checkFraming(message);
        String id = atMostOne(message, "X-Request-Id");
        if (id == null) {
            id = UUID.randomUUID().toString();
        } else if (!HttpServerLedger.REQUEST_ID.matcher(id).matches()) {
            throw new InvalidPayload(400);
        }
        String type = atMostOne(message, "Content-Type");
        String media = type == null ? null : type.split(";", 2)[0].trim().toLowerCase(Locale.ROOT);
        if (media != null && (media.length() > 128 || !MEDIA.matcher(media).matches())) {
            throw new InvalidPayload(400);
        }
        String encoding = atMostOne(message, "Content-Encoding");
        if (encoding != null
                && !encoding.equalsIgnoreCase("identity")
                && !encoding.equalsIgnoreCase("gzip")) {
            throw new InvalidPayload(415);
        }
        String expectation = atMostOne(message, "Expect");
        if (expectation != null) {
            if (!expectation.equalsIgnoreCase("100-continue")) {
                throw new InvalidPayload(417);
            }
            connection.sendResponseHeader(response(100));
            connection.flush();
        }
        connection.receiveRequestEntity(message);
        HttpEntity entity = message.getEntity();
        byte[] body = body(entity, "gzip".equalsIgnoreCase(encoding));
        List<Object> rows = HttpServerPayload.decode(config.format, body);
        Receipt receipt =
                new Receipt(id, HttpServerPayload.requestDigest(method, config.path, media, body));
        if (closed.get()) {
            return new Decision(503);
        }
        if (expires - System.nanoTime() <= 0) {
            return new Decision(408);
        }
        return new Decision(
                id, ledger.admit(new Request(receipt, method, config.path, media, rows)));
    }

    private void checkFraming(HttpRequest message) throws InvalidPayload {
        String length = atMostOne(message, "Content-Length");
        String transfer = atMostOne(message, "Transfer-Encoding");
        if (transfer != null && (length != null || !"chunked".equalsIgnoreCase(transfer))) {
            throw new InvalidPayload(400);
        }
        if (length != null) {
            if (!length.matches("[0-9]{1,10}")) {
                throw new InvalidPayload(400);
            }
            if (Long.parseLong(length) > config.maxRequestBytes) {
                throw new InvalidPayload(413);
            }
        }
    }

    private byte[] body(HttpEntity entity, boolean gzip) throws IOException {
        if (entity == null) {
            return new byte[0];
        }
        InputStream wire = new LimitedBody(entity.getContent(), config.maxRequestBytes);
        if (!gzip) {
            return wire.readAllBytes();
        }
        try (InputStream decoded = new GZIPInputStream(wire)) {
            byte[] bytes = new LimitedBody(decoded, config.maxRequestBytes).readAllBytes();
            if (wire.read() != -1) {
                throw new InvalidPayload(400);
            }
            return bytes;
        }
    }

    private boolean authorized(HttpRequest request) {
        if (tokenHash == null) {
            return true;
        }
        Header[] headers = request.getHeaders("Authorization");
        if (headers.length != 1) {
            return false;
        }
        String value = headers[0].getValue();
        if (value.length() <= 7
                || value.length() > 4103
                || !value.regionMatches(true, 0, "Bearer ", 0, 7)) {
            return false;
        }
        String token = value.substring(7);
        return token.chars().allMatch(ch -> ch >= 33 && ch <= 126)
                && MessageDigest.isEqual(tokenHash, HttpServerPayload.tokenDigest(token));
    }

    private static String atMostOne(HttpRequest request, String name) throws InvalidPayload {
        Header[] headers = request.getHeaders(name);
        if (headers.length > 1) {
            throw new InvalidPayload(400);
        }
        return headers.length == 1 ? headers[0].getValue().trim() : null;
    }

    private void respond(DefaultBHttpServerConnection connection, int status, String id)
            throws IOException, HttpException {
        HttpResponse response = response(status);
        response.setHeader("Connection", "close");
        response.setHeader("Content-Length", "0");
        response.setHeader("Cache-Control", "no-store");
        if (status == 405) {
            response.setHeader("Allow", "POST, PUT");
        }
        if (status == 401) {
            response.setHeader("WWW-Authenticate", "Bearer");
        }
        if (status == 503) {
            response.setHeader("Retry-After", "1");
        }
        if (id != null) {
            response.setHeader("X-Request-Id", id);
            response.setHeader("X-SeaTunnel-Ack", config.mode.id);
        }
        connection.sendResponseHeader(response);
        connection.flush();
    }

    private static HttpResponse response(int status) {
        return new BasicHttpResponse(
                HttpVersion.HTTP_1_1,
                status,
                EnglishReasonPhraseCatalog.INSTANCE.getReason(status, Locale.ROOT));
    }

    private ServerSocket serverSocket() throws IOException {
        if (config.keyStorePath == null) {
            return new ServerSocket();
        }
        char[] password = config.password.toCharArray();
        try {
            KeyStore keys = KeyStore.getInstance("PKCS12");
            Path path = Path.of(config.keyStorePath);
            if (!Files.isRegularFile(path) || Files.size(path) > KEYSTORE_LIMIT) {
                throw new IOException();
            }
            byte[] store;
            try (InputStream input = Files.newInputStream(path)) {
                store = input.readNBytes(KEYSTORE_LIMIT + 1);
            }
            if (store.length > KEYSTORE_LIMIT) {
                throw new IOException();
            }
            keys.load(new ByteArrayInputStream(store), password);
            if (!hasCertificate(keys)) {
                throw new IOException();
            }
            KeyManagerFactory managers =
                    KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
            managers.init(keys, password);
            SSLContext tls = SSLContext.getInstance("TLS");
            tls.init(managers.getKeyManagers(), null, null);
            SSLServerSocket bound =
                    (SSLServerSocket) tls.getServerSocketFactory().createServerSocket();
            bound.setEnabledProtocols(new String[] {"TLSv1.3", "TLSv1.2"});
            return bound;
        } catch (IOException | GeneralSecurityException | IllegalArgumentException ignored) {
            throw new IOException("HttpServer source: cannot load the configured TLS key store");
        } finally {
            Arrays.fill(password, (char) 0);
        }
    }

    private static boolean hasCertificate(KeyStore keys) throws GeneralSecurityException {
        Enumeration<String> aliases = keys.aliases();
        while (aliases.hasMoreElements()) {
            if (keys.entryInstanceOf(aliases.nextElement(), PrivateKeyEntry.class)) {
                return true;
            }
        }
        return false;
    }

    private static Thread daemon(Runnable action, String name) {
        Thread thread = new Thread(action, name);
        thread.setDaemon(true);
        return thread;
    }

    private void forget(Socket socket) {
        sockets.remove(socket);
        closeSocket(socket);
    }

    private static void closeSocket(Socket socket) {
        try {
            socket.close();
        } catch (IOException ignored) {
            // No bound socket or request remains owned after cancellation.
        }
    }

    /**
     * Releases the acceptor, every active socket and the bounded executors without blocking.
     *
     * <p>A concurrent handler observes sticky closure before sending any further responses.
     */
    @Override
    public void close() {
        if (closed.compareAndSet(false, true)) {
            ServerSocket bound = listener.getAndSet(null);
            if (bound != null) {
                try {
                    bound.close();
                } catch (IOException ignored) {
                    // Bound listener is no longer eligible for use.
                }
            }
            sockets.forEach(HttpServerTransport::closeSocket);
            handlers.shutdownNow();
            deadlines.shutdownNow();
        }
    }

    /**
     * Waits for a covering checkpoint and returns only a synthetic HTTP status.
     *
     * <p>Timeout does not cancel the admitted request, which can still be emitted later.
     */
    private final class Decision {
        final String requestId;
        final Admission admission;

        Decision(int status) {
            this(null, new Admission(status));
        }

        Decision(String requestId, Admission admission) {
            this.requestId = requestId;
            this.admission = admission;
        }

        int status() {
            if (admission.acknowledgement == null) {
                return admission.status;
            }
            try {
                admission.acknowledgement.get(config.ackTimeoutMs, TimeUnit.MILLISECONDS);
                return admission.status;
            } catch (TimeoutException ignored) {
                return 504;
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
                return 503;
            } catch (ExecutionException | CancellationException ignored) {
                return 503;
            }
        }
    }

    /**
     * Caps a stream before excess bytes become part of a request.
     *
     * <p>The socket owns the underlying framing stream. Closing a decoder never drains it.
     */
    private static final class LimitedBody extends FilterInputStream {
        private int remaining;

        LimitedBody(InputStream in, int limit) {
            super(in);
            remaining = limit;
        }

        @Override
        public int read() throws IOException {
            int value = in.read();
            if (value != -1 && remaining-- == 0) {
                throw new InvalidPayload(413);
            }
            return value;
        }

        @Override
        public int read(byte[] bytes, int offset, int limit) throws IOException {
            int actual = in.read(bytes, offset, Math.min(limit, remaining + 1));
            if (actual > remaining) {
                throw new InvalidPayload(413);
            }
            if (actual > 0) {
                remaining -= actual;
            }
            return actual;
        }

        @Override
        public void close() {}
    }
}
