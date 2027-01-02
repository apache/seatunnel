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
import org.apache.seatunnel.engine.ipc.codec.SchedulableFrame;
import org.apache.seatunnel.engine.ipc.protocol.IpcFrameHeader;
import org.apache.seatunnel.engine.ipc.protocol.IpcFramingProfile;

import java.io.DataOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.util.Objects;
import java.util.function.Consumer;

/**
 * Serializes writes from concurrent producers. Only queue operations run under the monitor. Stream
 * I/O and disconnect callbacks run outside it. Each queued frame already owns a slot and its bytes.
 */
final class IpcWriter<K> implements AutoCloseable {
    private final DataOutputStream output;
    private final IpcFramingProfile profile;
    private final IpcWriteScheduler<K> scheduler;
    private final Class<K> keyType;
    private final EncodedFrame.SegmentBoundary<K> boundary;
    private boolean profileWritten;
    private boolean closed;

    IpcWriter(
            OutputStream output,
            IpcFramingProfile profile,
            Class<K> keyType,
            IpcWriteScheduler<K> scheduler) {
        this.output = new DataOutputStream(output);
        this.profile = profile;
        this.scheduler = Objects.requireNonNull(scheduler, "scheduler");
        this.keyType = Objects.requireNonNull(keyType, "keyType");
        // Bind once per writer so yielding between segments never allocates a callback.
        this.boundary = this::writeBoundary;
    }

    /**
     * The pipeline matches the erased frame class. Check the sole key field before narrowing this
     * immutable frame even if a manually assembled pipeline bypassed the encoder.
     */
    @SuppressWarnings("unchecked")
    synchronized void enqueue(EncodedFrame<?> frame) throws IOException {
        if (closed) {
            throw new IOException("IPC writer closed");
        }
        keyType.cast(frame.orderingKey());
        scheduler.offer((EncodedFrame<K>) frame);
        notifyAll();
    }

    /** Schedulers return the original instance. Only the writer accesses its encoded bytes. */
    private static <K> EncodedFrame<K> encoded(SchedulableFrame<K> frame) {
        return (EncodedFrame<K>) frame;
    }

    private synchronized EncodedFrame<K> next() throws InterruptedException {
        while (!closed) {
            EncodedFrame<K> frame = encoded(scheduler.poll());
            if (frame != null) {
                return frame;
            }
            wait();
        }
        return null;
    }

    private synchronized EncodedFrame<K> pollInterleaved(EncodedFrame<K> current) {
        if (closed) {
            throw new IllegalStateException("IPC writer closed during a segmented write");
        }
        return encoded(scheduler.pollInterleaved(current));
    }

    void drain(Consumer<Throwable> disconnect) {
        try {
            EncodedFrame<K> frame;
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

    /** Bound each interruption even if producers keep filling the scheduler during writes. */
    private void writeBoundary(EncodedFrame<K> current) throws IOException {
        for (int count = 0; count < profile.maxInterleavedFrames; count++) {
            EncodedFrame<K> frame = pollInterleaved(current);
            if (frame == null) {
                break;
            }
            writeFrame(frame, true);
        }
        output.writeByte(IpcFrameHeader.CONTINUE_PAYLOAD);
    }

    private void writeFrame(EncodedFrame<K> frame, boolean interleaved) throws IOException {
        try {
            // A silent connection writes nothing. Either traffic class can win the first dequeue.
            if (!profileWritten) {
                profile.writeTo(output);
                profileWritten = true;
            }
            if (interleaved) {
                // Scheduling selects the class. The wire forbids a nested segment boundary.
                if (frame.header().length > profile.segmentBytes) {
                    throw new IOException("Interleaved IPC payload exceeds one segment");
                }
                output.writeByte(IpcFrameHeader.INTERLEAVED_FRAME);
            }
            frame.writeSegments(output, profile.segmentBytes, boundary);
            output.flush();
        } finally {
            // Includes failures while writing a prefix or marker, before the frame header.
            frame.release();
        }
    }

    /** Drain the scheduler once, even if several shutdown paths stop the transport. */
    @Override
    public synchronized void close() {
        if (closed) {
            return;
        }
        closed = true;
        // The drain loop owns any frame it has removed, including an interleaved frame.
        notifyAll();
        scheduler.drain(frame -> encoded(frame).release());
    }
}
