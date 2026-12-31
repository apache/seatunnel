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

import java.io.IOException;
import java.io.OutputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.RejectedExecutionException;
import java.util.function.IntPredicate;

/** One serialization pass. Charge each segment before allocation, then stream it without a copy. */
final class IpcFrame extends OutputStream {
    /** Only an actual encoder limit, never capacity pressure or a serializer error. */
    static final class LimitExceeded extends IllegalStateException {
        LimitExceeded(int limit) {
            super("Job IPC outbound byte limit exceeded: " + limit);
        }
    }

    static final class OutOfCredit extends RejectedExecutionException {
        OutOfCredit() {
            super("Job IPC outbound byte budget saturated");
        }
    }

    static final int SMALL_REPLY = 512;
    static final int PAGE = 64 * 1024;
    Object orderingKey;
    boolean checkpoint;
    private final int limit;
    private final IntPredicate acquire;
    private final Runnable expand;
    private final int expansionPoint;
    private final List<byte[]> pages = new ArrayList<>();
    private byte[] page;
    private int offset;
    private int capacity;
    private int size;

    IpcFrame(int limit, IntPredicate acquire) {
        this(limit, acquire, () -> {});
    }

    IpcFrame(int limit, IntPredicate acquire, Runnable expand) {
        this(limit, acquire, SMALL_REPLY, expand);
    }

    IpcFrame(int limit, IntPredicate acquire, int expansionPoint, Runnable expand) {
        this.expansionPoint = expansionPoint;
        this.limit = limit;
        this.acquire = acquire;
        this.expand = expand;
    }

    int size() {
        return size;
    }

    int capacity() {
        return capacity;
    }

    @Override
    public void write(int value) {
        ensureSpace(1);
        page[offset++] = (byte) value;
        size++;
    }

    @Override
    public void write(byte[] bytes, int from, int length) {
        Objects.checkFromIndexSize(from, length, bytes.length);
        while (length > 0) {
            ensureSpace(length);
            int n = Math.min(length, page.length - offset);
            System.arraycopy(bytes, from, page, offset, n);
            size += n;
            offset += n;
            from += n;
            length -= n;
        }
    }

    private void ensureSpace(int length) {
        if (length > limit - size) {
            throw new LimitExceeded(limit);
        }
        if (page != null && offset < page.length) {
            return;
        }
        // Small replies have a separate budget. Grow to a page boundary only when needed.
        if (capacity == expansionPoint) {
            expand.run();
        }
        int allocation = capacity == 0 ? SMALL_REPLY : PAGE - capacity % PAGE;
        int bytes = Math.min(limit - capacity, allocation);
        if (!acquire.test(bytes)) {
            throw new OutOfCredit();
        }
        capacity += bytes;
        page = new byte[bytes];
        pages.add(page);
        offset = 0;
    }

    @FunctionalInterface
    interface Boundary {
        void yieldToSmallFrames() throws IOException;
    }

    void writeTo(OutputStream output, Boundary boundary) throws IOException {
        int sent = 0;
        for (byte[] segment : pages) {
            int length = segment == page ? offset : segment.length;
            output.write(segment, 0, length);
            sent += length;
            if (sent < size && sent % PAGE == 0) {
                boundary.yieldToSmallFrames();
            }
        }
    }
}
