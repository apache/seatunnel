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

package org.apache.seatunnel.connectors.seatunnel.opendatadc;

import org.apache.http.HttpClientConnection;
import org.apache.http.HttpEntity;
import org.apache.http.HttpException;
import org.apache.http.HttpRequest;
import org.apache.http.HttpResponse;
import org.apache.http.entity.HttpEntityWrapper;
import org.apache.http.protocol.HttpContext;
import org.apache.http.protocol.HttpRequestExecutor;

import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;

/**
 * Admits proxy CONNECT refusals before native tunnel buffering or authentication cleanup. The
 * caller supplies the existing finite response envelope; normal HTTP execution remains native.
 */
final class OpenDataDcRequestExecutor extends HttpRequestExecutor {
    private final int limit;

    /**
     * Uses the caller-validated report envelope: four MiB in production and the existing smaller
     * component budget for controlled peers. This is not a new public tuning option.
     */
    OpenDataDcRequestExecutor(int limit) {
        this.limit = limit;
    }

    /**
     * Leaves native continue/status handling intact and bounds only non-successful tunnel bodies,
     * which otherwise reach BufferedHttpEntity before the reader can inspect report bytes.
     */
    @Override
    protected HttpResponse doReceiveResponse(
            HttpRequest request, HttpClientConnection connection, HttpContext context)
            throws HttpException, IOException {
        HttpResponse response = super.doReceiveResponse(request, connection, context);
        HttpEntity entity = response.getEntity();
        if ("CONNECT".equalsIgnoreCase(request.getRequestLine().getMethod())
                && response.getStatusLine().getStatusCode() > 299
                && entity != null) {
            if (entity.getContentLength() > limit) {
                throw excess(connection);
            }
            response.setEntity(new Refusal(entity, connection, limit));
        }
        return response;
    }

    // Abort before any native buffering or unread-stream cleanup can continue.
    private static IOException excess(HttpClientConnection connection) {
        IOException failure =
                new IOException("Open Data DC proxy CONNECT response exceeds the byte budget");
        shutdown(connection, failure);
        return failure;
    }

    private static void shutdown(HttpClientConnection connection, IOException failure) {
        try {
            connection.shutdown();
        } catch (IOException cleanup) {
            failure.addSuppressed(cleanup);
        }
    }

    /**
     * All content views share one count, including native writeTo buffering and close-only 407
     * consumption. Overflow shuts down before underlying streams can drain rejected content.
     */
    private static final class Refusal extends HttpEntityWrapper {
        private final HttpClientConnection connection;
        private final int limit;
        // All stream views share this execution-thread-owned consumption count.
        private long consumed;
        // Sticky overflow prevents a fresh content view from restarting admission.
        private boolean exceeded;

        private Refusal(HttpEntity entity, HttpClientConnection connection, int limit) {
            super(entity);
            this.connection = connection;
            this.limit = limit;
        }

        /**
         * Every view uses the same entity-owned budget, including close-only authentication reads.
         * Opening another view cannot reset either consumed bytes or terminal overflow.
         */
        @Override
        public InputStream getContent() throws IOException {
            return new FilterInputStream(super.getContent()) {
                // Repeated close on this view must not re-drain the shared native entity.
                private boolean closed;

                @Override
                public int read() throws IOException {
                    check();
                    int value = in.read();
                    if (value >= 0) {
                        charge(1);
                    }
                    return value;
                }

                @Override
                public int read(byte[] value, int offset, int length) throws IOException {
                    if (length == 0) {
                        return 0;
                    }
                    check();
                    int count =
                            in.read(value, offset, (int) Math.min(length, limit - consumed + 1));
                    if (count > 0) {
                        charge(count);
                    }
                    return count;
                }

                @Override
                public long skip(long count) throws IOException {
                    byte[] buffer = new byte[8192];
                    long skipped = 0;
                    while (skipped < count) {
                        int size = read(buffer, 0, (int) Math.min(buffer.length, count - skipped));
                        if (size < 0) {
                            break;
                        }
                        skipped += size;
                    }
                    return skipped;
                }

                @Override
                public void close() throws IOException {
                    if (closed) {
                        return;
                    }
                    closed = true;
                    IOException failure = null;
                    try {
                        check();
                        byte[] buffer = new byte[8192];
                        while (read(buffer) != -1) {
                            // Native 407 cleanup must pass through the same finite admission gate.
                        }
                    } catch (IOException error) {
                        failure = error;
                        shutdown(connection, failure);
                    } finally {
                        try {
                            in.close();
                        } catch (IOException cleanup) {
                            if (failure == null) {
                                failure = cleanup;
                            } else {
                                failure.addSuppressed(cleanup);
                            }
                        }
                    }
                    if (failure != null) {
                        throw failure;
                    }
                }
            };
        }

        /**
         * Native BufferedHttpEntity calls writeTo rather than getContent directly; keep its entire
         * copy behind the same admission and abort-before-close boundary.
         */
        @Override
        public void writeTo(OutputStream output) throws IOException {
            try (InputStream input = getContent()) {
                byte[] buffer = new byte[8192];
                int count;
                while ((count = input.read(buffer)) != -1) {
                    output.write(buffer, 0, count);
                }
            }
        }

        private void check() throws IOException {
            if (exceeded) {
                throw excess(connection);
            }
        }

        private void charge(int bytes) throws IOException {
            consumed += bytes;
            if (consumed > limit) {
                exceeded = true;
                throw excess(connection);
            }
        }
    }
}
