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

package org.apache.seatunnel.engine.ipc.protocol;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.SequenceInputStream;
import java.nio.ByteBuffer;
import java.util.Enumeration;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;

/**
 * An immutable IPC payload backed by the original heap arrays. Ownership passes to this value at
 * construction, including when a later enqueue fails. The producer must relinquish all writable
 * aliases. The value can be shared across writes or retained for asynchronous work. Its storage is
 * reclaimed by the JVM when the last reference is dropped.
 *
 * <p>Use a regular {@link OutboundFrame.PayloadWriter} for mutable or pooled scratch storage. Local
 * admission never grants permission to overwrite a transferred array.
 */
public final class IpcPayload implements OutboundFrame.PayloadWriter {
    private final List<byte[]> segments;
    private final int length;

    private IpcPayload(List<byte[]> segments) {
        this.segments = segments;
        int size = segments.get(0).length;
        int last = segments.size() - 1;
        for (int i = 0; i < last; i++) {
            if (segments.get(i).length != size || size == 0) {
                throw new IllegalArgumentException("Only the final IPC segment may be short");
            }
        }
        int tail = segments.get(last).length;
        if (tail > size || (last > 0 && tail == 0)) {
            throw new IllegalArgumentException("Invalid final IPC segment");
        }
        length = Math.addExact(Math.multiplyExact(last, size), tail);
    }

    /** Transfer a complete array without copying it. The array may be empty. */
    public static IpcPayload takeOwnership(byte[] bytes) {
        return new IpcPayload(List.of(bytes));
    }

    /**
     * Transfer full segments followed by an optional short final segment. Only the list of
     * references is copied. The decoder can deliver or forward these bytes without coalescing.
     */
    public static IpcPayload takeOwnership(List<byte[]> segments) {
        if (segments.isEmpty()) {
            throw new IllegalArgumentException("Missing IPC segments");
        }
        return new IpcPayload(List.copyOf(segments));
    }

    public int length() {
        return length;
    }

    public int segmentCount() {
        return segments.size();
    }

    /** A fresh read-only cursor. Changing its position cannot affect other readers or writes. */
    public ByteBuffer segment(int index) {
        return ByteBuffer.wrap(segments.get(index)).asReadOnlyBuffer();
    }

    InputStream openStream() {
        if (segments.size() == 1) {
            return new ByteArrayInputStream(segments.get(0));
        }
        // A forwarding handler can ignore the stream. Create cursors only as a stream reader
        // reaches each segment, without building a second list of wrappers for the entire frame.
        return new SequenceInputStream(
                new Enumeration<ByteArrayInputStream>() {
                    private final Iterator<byte[]> remaining = segments.iterator();

                    @Override
                    public boolean hasMoreElements() {
                        return remaining.hasNext();
                    }

                    @Override
                    public ByteArrayInputStream nextElement() {
                        return new ByteArrayInputStream(remaining.next());
                    }
                });
    }

    @Override
    public void writeTo(OutputStream output) throws IOException {
        writeTo(output, 0, length);
    }

    /**
     * Write a wire segment directly from the backing arrays. The outbound connection may have a
     * different segment size from the connection that supplied these bytes.
     */
    public void writeTo(OutputStream output, int offset, int count) throws IOException {
        Objects.checkFromIndexSize(offset, count, length);
        if (segments.size() == 1) {
            output.write(segments.get(0), offset, count);
            return;
        }
        int size = segments.get(0).length;
        while (count > 0) {
            byte[] segment = segments.get(offset / size);
            int start = offset % size;
            int chunk = Math.min(count, segment.length - start);
            output.write(segment, start, chunk);
            offset += chunk;
            count -= chunk;
        }
    }
}
