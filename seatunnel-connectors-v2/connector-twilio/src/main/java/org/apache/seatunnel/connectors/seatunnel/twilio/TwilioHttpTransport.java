/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.seatunnel.connectors.seatunnel.twilio;

import java.io.ByteArrayOutputStream;
import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * One authenticated GET path over the JDK's blocking URLConnection: HTTP Basic with the account SID
 * and auth token, and a bounded exchange. One {@code request_timeout_ms} deadline is enforced
 * across connect, headers and the whole body - socket-level inactivity timeouts alone cannot bound
 * a slow drip-feed server that keeps each read under the gap, so every read re-checks the deadline
 * and the exchange is closed the moment it passes. The transport also owns the active connection:
 * {@link #close()} interrupts an in-flight exchange so reader close cancels a stuck read without
 * waiting for the socket, and admission and close share one lifecycle lock, so a close that races
 * request startup either sees the live handles or the next request is rejected before any socket
 * I/O. No redirects, cookies or retries here - the reader owns the retry policy so that it stays
 * interruptible and bounded. The blocking client is deliberate: long-lived engines (Zeta keeps one
 * JVM for every job) must not be left waiting for garbage collection on a hidden HTTP client
 * selector thread after the reader closes.
 */
class TwilioHttpTransport implements Closeable {
    /**
     * Header reads wait under the caller's elapsed deadline instead of blocking inline: {@link
     * HttpURLConnection#getResponseCode()} is a single blocking call whose internal reads only
     * respect the socket inactivity gap, a server that drips header bytes - each within the gap -
     * would keep that call active forever while the reader holds the checkpoint lock. The pool
     * threads are ephemeral and daemon with a short idle timeout: they shrink back to zero three
     * seconds after the last task, so repeated create/read/close cycles across jobs leave nothing
     * behind in a Zeta JVM (unlike a shared HTTP client selector) - bounded retirement is asserted
     * by the unit tests.
     */
    private static final ExecutorService HEADER_READERS = createHeaderReaders();

    private static ExecutorService createHeaderReaders() {
        AtomicInteger seq = new AtomicInteger();
        ThreadFactory factory =
                r -> {
                    Thread thread = new Thread(r, "twilio-header-reader-" + seq.incrementAndGet());
                    thread.setDaemon(true);
                    return thread;
                };
        return new ThreadPoolExecutor(
                0, Integer.MAX_VALUE, 3, TimeUnit.SECONDS, new SynchronousQueue<>(), factory);
    }

    /** Test-visible: once every header-worker thread has retired after its task. */
    static boolean headerWorkersRetired() {
        return ((ThreadPoolExecutor) HEADER_READERS).getPoolSize() == 0;
    }

    /** Test-visible: the number of header workers currently inside a task. */
    static int activeHeaderReaders() {
        return ((ThreadPoolExecutor) HEADER_READERS).getActiveCount();
    }

    /** Bound for a single response body, so a broken server cannot exhaust the heap. */
    static final int MAX_RESPONSE_BYTES = 33554432;

    private final String baseUrl;
    private final String authorization;
    private final int timeout;

    /** The in-flight connection, so a close from another thread can abort a stuck read. */
    private volatile HttpURLConnection active;

    /** The in-flight header read, cancelled by {@link #close()} to cut a blocked header phase. */
    private volatile Future<Integer> activeHeaderRead;

    /**
     * Guards the transport lifecycle: admission and handle publication happen under this lock, and
     * close marks the transport under the same lock, so a close can never slip between a caller's
     * open-check and the publication of a cancellable handle.
     */
    private final Object lifecycleLock = new Object();

    /** Set once by {@link #close()}; checked under {@link #lifecycleLock} at admission. */
    private boolean lifecycleClosed;

    TwilioHttpTransport(TwilioConfig config) {
        this.baseUrl = config.getBaseUrl();
        this.authorization =
                "Basic "
                        + Base64.getEncoder()
                                .encodeToString(
                                        (config.getAccountSid() + ":" + config.getAuthToken())
                                                .getBytes(StandardCharsets.UTF_8));
        this.timeout = config.getTimeout();
    }

    /**
     * GETs {@code pathAndQuery} (relative, starting with '/' and already encoded) against the
     * configured origin. The reader owns the retry policy, so waits stay interruptible and per
     * window; the socket is released before this method returns, whatever the status. The whole
     * exchange is bounded by one elapsed deadline.
     */
    Response get(String pathAndQuery) throws IOException {
        URL url = URI.create(baseUrl + pathAndQuery).toURL();
        HttpURLConnection connection = (HttpURLConnection) url.openConnection();
        // Admission fence: close and registration share one lifecycle lock. A close that raced
        // this call either already marked the transport (the request is rejected before any
        // socket I/O starts) or will see this connection once it grabs the lock. openConnection()
        // only allocates the object - the blocking network I/O stays outside the lock.
        synchronized (lifecycleLock) {
            if (lifecycleClosed) {
                throw new IOException("the read was cancelled: the reader is closed");
            }
            active = connection;
        }
        try {
            connection.setConnectTimeout(timeout);
            // The gap bounds each individual socket read (headers and body); it cannot by itself
            // bound a server that keeps every read progressing, so the elapsed deadline below
            // governs the whole exchange and the header phase waits under it (see
            // awaitHeaders) rather than blocking inline.
            connection.setReadTimeout(headerGap());
            connection.setInstanceFollowRedirects(false);
            connection.setRequestMethod("GET");
            connection.setRequestProperty("Authorization", authorization);
            connection.setRequestProperty("Accept", "application/json");
            long deadline = System.nanoTime() + timeout * 1_000_000L;
            int status = awaitHeaders(connection, deadline);
            try (InputStream body =
                    status >= 400 ? connection.getErrorStream() : connection.getInputStream()) {
                return Response.of(
                        status,
                        readAll(body, connection, deadline),
                        connection.getHeaderField("Retry-After"));
            }
        } finally {
            active = null;
            activeHeaderRead = null;
            connection.disconnect();
        }
    }

    /**
     * Waits for the response headers within the shared elapsed deadline. The blocking {@link
     * HttpURLConnection#getResponseCode()} call runs on a pool thread and this method waits for it
     * with the deadline's remaining budget, so a server that drips header bytes with progress under
     * every socket gap still fails exactly at the deadline, and {@link #close()} cancels the wait
     * immediately instead of waiting for the socket. A close from another thread surfaces as a
     * cancellation, not a transport failure.
     */
    private int awaitHeaders(HttpURLConnection connection, long deadline) throws IOException {
        FutureTask<Integer> reading = new FutureTask<>(connection::getResponseCode);
        // Publish the handle and hand the task to a worker under the same lifecycle lock, in
        // one step: either close already marked the transport and the wait is rejected before
        // any network I/O, or the close that follows sees the live handle and cancels it in
        // place. A header task can therefore never start after close - a worker that begins
        // the GET is always one close already knows how to cancel. The lock covers only the
        // handoff, never the blocking exchange itself.
        synchronized (lifecycleLock) {
            if (lifecycleClosed) {
                connection.disconnect();
                throw new IOException("the read was cancelled: the reader is closed");
            }
            activeHeaderRead = reading;
            HEADER_READERS.execute(reading);
        }
        try {
            while (true) {
                long remainingMs = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime());
                if (remainingMs <= 0) {
                    throw new SocketTimeoutException(
                            "Twilio headers exceeded the request_timeout_ms deadline");
                }
                try {
                    return reading.get(remainingMs, TimeUnit.MILLISECONDS);
                } catch (TimeoutException notYet) {
                    // One more bounded wait; the loop head re-checks the deadline.
                    continue;
                } catch (ExecutionException failed) {
                    if (failed.getCause() instanceof SocketTimeoutException) {
                        // The socket stayed idle for the whole gap inside the header phase; the
                        // connection is no longer usable after that, so fail fast instead of
                        // spinning until the deadline.
                        throw new SocketTimeoutException(
                                "Twilio response headers stalled: no bytes within the socket"
                                        + " inactivity gap");
                    }
                    if (failed.getCause() instanceof IOException) {
                        throw (IOException) failed.getCause();
                    }
                    throw new IOException("Twilio response headers failed", failed.getCause());
                } catch (CancellationException cancelled) {
                    throw new IOException("the read was cancelled: the reader is closed");
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    reading.cancel(true);
                    throw new IOException("the read was cancelled: the reader is closed");
                }
            }
        } finally {
            activeHeaderRead = null;
            // Whatever happened to the wait, the pool thread must not dangle on a closed
            // exchange; disconnect() breaks its blocked read promptly.
            if (!reading.isDone()) {
                reading.cancel(true);
                connection.disconnect();
            }
        }
    }

    /** The per-read gap, well under the configured timeout so the deadline is the real bound. */
    private int headerGap() {
        return Math.max(1, Math.min(timeout, 1000));
    }

    /**
     * Reads the body within the shared elapsed deadline (started at request build). Each read
     * checks the deadline, so a server that drips data forever with each chunk under the socket
     * read timeout still fails at the deadline; {@code close()} interrupts an in-flight exchange by
     * disconnecting the connection.
     */
    private byte[] readAll(InputStream input, HttpURLConnection connection, long deadline)
            throws IOException {
        if (input == null) {
            return new byte[0];
        }
        ByteArrayOutputStream output = new ByteArrayOutputStream(8192);
        byte[] buffer = new byte[8192];
        while (true) {
            if (System.nanoTime() >= deadline) {
                input.close();
                throw new SocketTimeoutException(
                        "Twilio response exceeded the request_timeout_ms deadline");
            }
            // Keep the socket read gap well under the deadline margin so the deadline, not the
            // socket timer, is what bounds a slow drip-feed server.
            connection.setReadTimeout(headerGap());
            int count;
            try {
                count = input.read(buffer);
            } catch (SocketTimeoutException noDataYet) {
                // No bytes arrived within the gap; the loop re-checks the shared deadline.
                continue;
            }
            if (count == -1) {
                return output.toByteArray();
            }
            if (output.size() + count > MAX_RESPONSE_BYTES) {
                input.close();
                throw new IOException("Twilio response exceeded the maximum body size");
            }
            output.write(buffer, 0, count);
        }
    }

    @Override
    public void close() {
        // Mark the transport closed and grab the live handles under the admission lock: a
        // request that already registered gets its handle cancelled below, and any future
        // request is rejected at admission without touching the network. Cancelling and
        // disconnecting deliberately stay outside the lock - they must never delay admission.
        Future<Integer> pendingHeader;
        HttpURLConnection inFlight;
        synchronized (lifecycleLock) {
            lifecycleClosed = true;
            pendingHeader = activeHeaderRead;
            inFlight = active;
        }
        if (pendingHeader != null) {
            // Cancelling the future wakes a caller blocked in awaitHeaders immediately; the
            // pool thread itself unblocks from its socket read within one gap at the latest,
            // helped by the disconnect below.
            pendingHeader.cancel(true);
        }
        if (inFlight != null) {
            // Close-interrupts-read cannot be relied on once the JDK is serving the exchange
            // (disconnect only marks a connected connection), so tighten the next read to a
            // 1 ms gap as well: an in-flight body read surfaces as a SocketTimeoutException
            // almost immediately, and the reader's checkActive turns it into a cancellation.
            try {
                inFlight.setReadTimeout(1);
            } catch (RuntimeException ignored) {
                // The connection may already be finished; nothing to tighten.
            }
            inFlight.disconnect();
        }
    }

    /** One list-page response: status, body bytes and the Retry-After header when present. */
    static final class Response {
        final int status;
        final byte[] body;
        final String retryAfter;

        Response(int status, String retryAfter) {
            this(status, new byte[0], retryAfter);
        }

        Response(int status, byte[] body, String retryAfter) {
            this.status = status;
            this.body = body;
            this.retryAfter = retryAfter;
        }

        static Response of(int status, byte[] body, String retryAfter) {
            return new Response(status, body, retryAfter);
        }
    }
}
