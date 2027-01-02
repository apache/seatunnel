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

package org.apache.seatunnel.resource.process.ipc.transport;

import org.apache.seatunnel.resource.process.ipc.codec.OutboundFrame;

import java.io.DataOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.util.ArrayDeque;
import java.util.Iterator;
import java.util.function.Consumer;

/**
 * Serializes outgoing requests and replies onto one pipe. Producers and shutdown never wait for a
 * blocked pipe write.
 */
final class IpcWriter implements AutoCloseable {
    private final DataOutputStream output;
    private final int capacity;
    private final ArrayDeque<OutboundFrame> calls = new ArrayDeque<>();
    private final ArrayDeque<OutboundFrame> renewals = new ArrayDeque<>();
    private Thread thread;
    private volatile boolean closed;
    private boolean lastWasRenewal;
    // Count only replies in the ordinary FIFO. Large checkpoint segments can then skip the
    // queue scan entirely while tasks are uploading requests in the same direction.
    private int smallReplies;

    IpcWriter(OutputStream output, int capacity) {
        this.output = new DataOutputStream(output);
        this.capacity = capacity;
    }

    boolean isClosed() {
        return closed;
    }

    /** Admit at most one request and one reply per outstanding call on the connection. */
    synchronized void enqueue(OutboundFrame frame, Consumer<Throwable> disconnect)
            throws IOException {
        if (closed || calls.size() + renewals.size() >= capacity) {
            frame.written();
            throw new IOException("IPC writer is closed or overloaded");
        }
        if (frame.isRenewal()) {
            renewals.addLast(frame);
        } else {
            calls.addLast(frame);
            if (frame.isSmallReply()) {
                smallReplies++;
            }
        }
        if (thread == null) {
            thread = new Thread(() -> drain(disconnect), "job-ipc-writer");
            thread.setDaemon(true);
            thread.start();
        }
        notifyAll();
    }

    /** Alternate when both queues have work. Tasks and control calls retain their FIFO order. */
    private synchronized OutboundFrame next() throws InterruptedException {
        while (!closed && calls.isEmpty() && renewals.isEmpty()) {
            wait();
        }
        if (closed) {
            return null;
        }
        lastWasRenewal = !renewals.isEmpty() && (!lastWasRenewal || calls.isEmpty());
        if (lastWasRenewal) {
            return renewals.removeFirst();
        }
        OutboundFrame frame = calls.removeFirst();
        if (frame.isSmallReply()) {
            smallReplies--;
        }
        return frame;
    }

    /** A reply is matched by ID and can unblock a peer waiting inside a nested call. */
    private synchronized OutboundFrame pollInterleaved() {
        if (!renewals.isEmpty()) {
            return renewals.removeFirst();
        }
        if (smallReplies == 0) {
            return null;
        }
        Iterator<OutboundFrame> pending = calls.iterator();
        while (pending.hasNext()) {
            OutboundFrame frame = pending.next();
            if (frame.isSmallReply()) {
                pending.remove();
                smallReplies--;
                return frame;
            }
        }
        return null;
    }

    private void drain(Consumer<Throwable> disconnect) {
        try {
            OutboundFrame frame;
            while ((frame = next()) != null) {
                try {
                    frame.writeFrameTo(output, this::pollInterleaved);
                    output.flush();
                } finally {
                    frame.written();
                }
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            if (!closed) {
                disconnect.accept(interrupted);
            }
        } catch (IOException | RuntimeException failure) {
            disconnect.accept(failure);
        }
    }

    /** The active frame is released by the writer. Return all queued reply reservations here. */
    @Override
    public synchronized void close() {
        closed = true;
        calls.forEach(OutboundFrame::written);
        renewals.forEach(OutboundFrame::written);
        calls.clear();
        smallReplies = 0;
        renewals.clear();
        if (thread != null && thread != Thread.currentThread()) {
            thread.interrupt();
        }
    }
}
