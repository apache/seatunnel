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

package org.apache.seatunnel.engine.server.process.ipc;

import com.hazelcast.internal.serialization.InternalSerializationService;
import com.hazelcast.internal.serialization.impl.ObjectDataOutputStream;

import java.io.IOException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

/**
 * One large response may be encoded, in transit or decoding in the opposite JVM. Reserve the window
 * only when the response outgrows its small frame. No size probe serializes the payload a second
 * time. The caller is a handler, never the reader or the pipe writer.
 */
final class ReplyWindow {
    private final Semaphore full = new Semaphore(1, true);
    private volatile boolean closed;
    private long owner;
    private int outstandingBytes;

    IpcFrame encode(
            InternalSerializationService serializer,
            long id,
            String command,
            Object value,
            int maxBytes,
            boolean priority)
            throws IOException {
        // Priority replies have a dedicated allowance. They never acquire the full-reply window.
        IpcFrame frame =
                priority
                        ? new IpcFrame(maxBytes, ignored -> true)
                        : new IpcFrame(maxBytes, ignored -> true, this::reserve);
        boolean encoded = false;
        try {
            try (ObjectDataOutputStream data = new ObjectDataOutputStream(frame, serializer)) {
                data.writeLong(id);
                data.writeString(command);
                data.writeObject(value);
            }
            if (!priority && frame.size() > IpcFrame.SMALL_REPLY) {
                synchronized (this) {
                    owner = id;
                    outstandingBytes = frame.size();
                }
            }
            encoded = true;
            return frame;
        } finally {
            if (!priority && !encoded && frame.capacity() > IpcFrame.SMALL_REPLY) {
                full.release();
            }
        }
    }

    /** One fair window per direction, shared by a large reply and a terminal overflow. */
    void reserve() {
        try {
            if (closed || !full.tryAcquire(60, TimeUnit.SECONDS)) {
                throw new java.util.concurrent.RejectedExecutionException(
                        "Timed out waiting for the previous IPC reply to drain");
            }
            if (closed) {
                full.release();
                throw new java.util.concurrent.RejectedExecutionException("Job channel closed");
            }
        } catch (InterruptedException stopped) {
            Thread.currentThread().interrupt();
            throw new java.util.concurrent.RejectedExecutionException(
                    "Reply encoder interrupted", stopped);
        }
    }

    void releaseTerminal() {
        full.release();
    }

    void close() {
        closed = true;
        // Wake a blocked encoder. Each rejected waiter passes the permit along.
        full.release();
    }

    synchronized void acknowledge(long id, int bytes) throws IOException {
        if (id != owner || outstandingBytes == 0) {
            return;
        }
        if (outstandingBytes != bytes) {
            throw new IOException("Invalid IPC reply credit for request " + id);
        }
        outstandingBytes = 0;
        full.release();
    }
}
