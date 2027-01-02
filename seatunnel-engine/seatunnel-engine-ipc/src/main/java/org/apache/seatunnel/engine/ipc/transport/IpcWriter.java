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

package org.apache.seatunnel.engine.ipc.transport;

import org.apache.seatunnel.engine.ipc.codec.EncodedFrame;
import org.apache.seatunnel.engine.ipc.protocol.IpcFrameHeader;
import org.apache.seatunnel.engine.ipc.protocol.IpcFramingProfile;

import java.io.DataOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.util.ArrayDeque;
import java.util.function.Consumer;

/**
 * Serializes writes from concurrent producers. Queue access is synchronized, but stream I/O and
 * callbacks always run outside the monitor. Each queued frame already owns a slot and its bytes.
 */
final class IpcWriter implements AutoCloseable {
    private final DataOutputStream output;
    private final IpcFramingProfile profile;
    private final ArrayDeque<EncodedFrame> normal = new ArrayDeque<>();
    private final ArrayDeque<EncodedFrame> priority = new ArrayDeque<>();
    // Bound once, outside the per-frame path. Only the drain thread touches the stream.
    private final EncodedFrame.SegmentBoundary boundary = this::writeBoundary;
    private boolean profileWritten;
    private boolean lastWasPriority;
    private boolean closed;

    IpcWriter(OutputStream output, IpcFramingProfile profile) {
        this.output = new DataOutputStream(output);
        this.profile = profile;
    }

    synchronized void enqueue(EncodedFrame frame) throws IOException {
        if (closed) {
            throw new IOException("IPC writer closed");
        }
        (frame.isPriority() ? priority : normal).addLast(frame);
        notifyAll();
    }

    private synchronized EncodedFrame next() throws InterruptedException {
        while (!closed && normal.isEmpty() && priority.isEmpty()) {
            wait();
        }
        if (closed) {
            return null;
        }
        // Alternate at frame boundaries so a stream of priority messages cannot starve data.
        lastWasPriority = !priority.isEmpty() && (!lastWasPriority || normal.isEmpty());
        return lastWasPriority ? priority.removeFirst() : normal.removeFirst();
    }

    private synchronized EncodedFrame pollPriority() {
        if (closed) {
            throw new IllegalStateException("IPC writer closed during a segmented write");
        }
        return priority.pollFirst();
    }

    void drain(Consumer<Throwable> disconnect) {
        try {
            EncodedFrame frame;
            while ((frame = next()) != null) {
                writeFrame(frame, false);
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            disconnect.accept(interrupted);
        } catch (Throwable failure) {
            disconnect.accept(failure);
        }
    }

    private void writeBoundary() throws IOException {
        EncodedFrame frame = pollPriority();
        if (frame == null) {
            output.writeByte(IpcFrameHeader.CONTINUE_PAYLOAD);
        } else {
            // A priority frame always fits one segment, so it cannot yield another boundary.
            writeFrame(frame, true);
        }
    }

    private void writeFrame(EncodedFrame frame, boolean interleaved) throws IOException {
        try {
            // A silent connection writes nothing. Either traffic class can win the first dequeue.
            if (!profileWritten) {
                profile.writeTo(output);
                profileWritten = true;
            }
            if (interleaved) {
                output.writeByte(IpcFrameHeader.INTERLEAVED_FRAME);
            }
            frame.writeSegments(output, profile.segmentBytes, boundary);
            output.flush();
        } finally {
            // Includes failures while writing a prefix or marker, before the frame header.
            frame.release();
        }
    }

    @Override
    public synchronized void close() {
        closed = true;
        // The drain loop owns any frame it has removed, including an interleaved frame.
        normal.forEach(EncodedFrame::release);
        priority.forEach(EncodedFrame::release);
        normal.clear();
        priority.clear();
        notifyAll();
    }
}
