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
import java.util.Arrays;
import java.util.Enumeration;
import java.util.List;
import java.util.Objects;

/**
 * An immutable IPC payload backed by the original heap arrays. Ownership passes to this value at
 * construction, including when a later enqueue fails. The producer must relinquish all writable
 * aliases. The value can be shared across writes or retained for asynchronous work. Its storage is
 * reclaimed by the JVM when the last reference is dropped.
 *
 * <p>Segments describe local storage. The wire carries one sequence of bytes, so applications that
 * need field boundaries must encode their own lengths. A receiver can replace a prefix with {@link
 * #compose} and {@link #slice} without assembling a contiguous message.
 *
 * <p>Use a regular {@link OutboundFrame.PayloadWriter} for mutable or pooled scratch storage. Local
 * admission never grants permission to overwrite a transferred array.
 */
public final class IpcPayload implements OutboundFrame.PayloadWriter {
    private static final IpcPayload EMPTY = takeOwnership(new byte[0]);

    /** A single whole array, including the empty payload, needs no segment metadata. */
    private final byte[] single;
    /** Backing arrays for regular pages, irregular pages and sliced views. */
    private final byte[][] segments;
    /** Physical starts in backing arrays. Payloads built from whole arrays omit this table. */
    private final int[] offsets;
    /** Exclusive logical ends. Regular whole pages can use division instead. */
    private final int[] ends;

    private final int length;
    private final long retainedBytes;

    private IpcPayload(byte[] bytes) {
        this.single = bytes;
        this.length = bytes.length;
        this.retainedBytes = bytes.length;
        this.segments = null;
        this.offsets = null;
        this.ends = null;
    }

    private IpcPayload(byte[][] segments, int[] offsets, int[] ends, long retainedBytes) {
        this.single = null;
        this.segments = segments;
        this.offsets = offsets;
        this.ends = ends;
        this.retainedBytes = retainedBytes;
        if (ends == null) {
            this.length = Math.toIntExact(retainedBytes);
        } else {
            this.length = ends[ends.length - 1];
        }
    }

    /** Transfer a complete array without copying it. The array may be empty. */
    public static IpcPayload takeOwnership(byte[] bytes) {
        return new IpcPayload(bytes);
    }

    /**
     * Transfer a nonempty list of arrays of any size in order. Only the references are copied.
     * Empty arrays contribute no bytes and an empty payload has one empty segment.
     */
    public static IpcPayload takeOwnership(List<byte[]> segments) {
        if (segments.isEmpty()) {
            throw new IllegalArgumentException("Missing IPC segments");
        }
        if (segments.size() == 1) {
            return takeOwnership(segments.get(0));
        }
        return fromArrays(segments.toArray(new byte[0][]));
    }

    /** Only whole pages of equal width, with an optional short final page, can skip the index. */
    private static boolean isRegular(byte[][] arrays) {
        int width = arrays[0].length;
        int last = arrays.length - 1;
        int tail = arrays[last].length;
        if (tail == 0 || tail > width) {
            return false;
        }
        for (int i = 1; i < last; i++) {
            if (arrays[i].length != width) {
                return false;
            }
        }
        return true;
    }

    /** Keep regular pages unindexed and compact empty segments out of irregular layouts. */
    private static IpcPayload fromArrays(byte[][] arrays) {
        if (isRegular(arrays)) {
            int last = arrays.length - 1;
            long size = (long) last * arrays[0].length + arrays[last].length;
            return new IpcPayload(arrays, null, null, size);
        }

        int[] ends = new int[arrays.length];
        int count = 0;
        int size = 0;
        for (byte[] bytes : arrays) {
            if (bytes.length > 0) {
                size = Math.addExact(size, bytes.length);
                arrays[count] = bytes;
                ends[count++] = size;
            }
        }
        if (count == 0) {
            return EMPTY;
        }
        if (count == 1) {
            return takeOwnership(arrays[0]);
        }
        if (count != arrays.length) {
            arrays = Arrays.copyOf(arrays, count);
            ends = Arrays.copyOf(ends, count);
        }
        return new IpcPayload(arrays, null, ends, size);
    }

    /**
     * Concatenate immutable payloads without copying their bytes. Flatten the segment references so
     * repeated forwarding never builds a chain of parent payloads. Inputs remain reusable.
     */
    public static IpcPayload compose(IpcPayload... parts) {
        int count = 0;
        int nonempty = 0;
        long capacity = 0;
        boolean hasViews = false;
        IpcPayload only = EMPTY;
        for (IpcPayload part : parts) {
            if (part.length == 0) {
                continue;
            }
            nonempty++;
            count = Math.addExact(count, part.segmentCount());
            capacity += part.retainedBytes;
            hasViews |= part.offsets != null;
            only = part;
        }
        if (nonempty < 2) {
            return only;
        }
        byte[][] arrays = new byte[count][];
        int[] offsets = null;
        int[] ends = null;
        if (hasViews) {
            offsets = new int[count];
            ends = new int[count];
        }
        int index = 0;
        int position = 0;
        for (IpcPayload part : parts) {
            if (part.length == 0) {
                continue;
            }
            int size = part.segmentCount();
            part.copyReferences(arrays, index);
            if (hasViews) {
                if (part.offsets != null) {
                    System.arraycopy(part.offsets, 0, offsets, index, size);
                }
                for (int i = 0; i < size; i++) {
                    position = Math.addExact(position, part.segmentLength(i));
                    ends[index + i] = position;
                }
            }
            index += size;
        }
        if (hasViews) {
            return new IpcPayload(arrays, offsets, ends, capacity);
        }
        return fromArrays(arrays);
    }

    /** Append this part's original arrays to a flattened composite without copying bytes. */
    private void copyReferences(byte[][] arrays, int index) {
        if (single != null) {
            arrays[index] = single;
        } else {
            System.arraycopy(segments, 0, arrays, index, segments.length);
        }
    }

    /**
     * Retain a logical byte range independently of this payload. Share complete arrays and large
     * views. When a boundary would keep less than half of its backing array, copy just that range.
     * This bounds retained array bytes to twice the slice length, even for a slice of a slice.
     *
     * @param offset first byte in the payload
     * @param length number of bytes to retain
     */
    public IpcPayload slice(int offset, int length) {
        Objects.checkFromIndexSize(offset, length, this.length);
        if (length == 0) {
            return EMPTY;
        }
        if (length == this.length) {
            return this;
        }
        int end = offset + length;
        if (single != null && shouldCopy(length, single.length)) {
            return takeOwnership(Arrays.copyOfRange(single, offset, end));
        }
        return sliceSegments(offset, end);
    }

    /** Intersect each covered segment with the logical range [offset, end). */
    private IpcPayload sliceSegments(int offset, int end) {
        int first = locate(offset);
        int count = locate(end - 1) - first + 1;
        byte[][] arrays = new byte[count][];
        int[] offsets = new int[count];
        int[] ends = new int[count];
        long capacity = 0;
        for (int i = 0; i < count; i++) {
            int index = first + i;
            int start = segmentStart(index);
            int from = Math.max(offset, start);
            int to = Math.min(end, start + segmentLength(index));
            int size = to - from;
            int arrayStart = arrayOffset(index) + (from - start);
            byte[] bytes = array(index);
            if (shouldCopy(size, bytes.length)) {
                arrays[i] = Arrays.copyOfRange(bytes, arrayStart, arrayStart + size);
            } else {
                arrays[i] = bytes;
                offsets[i] = arrayStart;
            }
            // A copied edge retains only its new array. A shared view pins the original array.
            capacity += arrays[i].length;
            ends[i] = to - offset;
        }
        return new IpcPayload(arrays, offsets, ends, capacity);
    }

    /**
     * Compare with the original array even for nested slices. Subtraction avoids overflow and keeps
     * exactly half of the backing array on the zero-copy path.
     */
    private static boolean shouldCopy(int size, int capacity) {
        return size < capacity - size;
    }

    /** Find the first segment whose exclusive logical end exceeds the requested offset. */
    private int locate(int offset) {
        if (single != null) {
            return 0;
        }
        if (ends == null) {
            return offset / segments[0].length;
        }
        int index = Arrays.binarySearch(ends, offset + 1);
        if (index >= 0) {
            return index;
        }
        return -index - 1;
    }

    /** Logical offset of this segment within the complete payload. */
    private int segmentStart(int index) {
        if (index == 0) {
            return 0;
        }
        if (ends == null) {
            return index * segments[0].length;
        }
        return ends[index - 1];
    }

    private byte[] array(int index) {
        if (single != null) {
            return single;
        }
        return segments[index];
    }

    /** Physical offset of this segment within its backing array. */
    private int arrayOffset(int index) {
        if (offsets == null) {
            return 0;
        }
        return offsets[index];
    }

    private int segmentLength(int index) {
        if (ends == null) {
            return array(index).length;
        }
        return ends[index] - segmentStart(index);
    }

    /** Logical bytes sent on the wire, used for framing and message size limits. */
    public int length() {
        return length;
    }

    /**
     * Array capacity charged to the outbound queue per write. Each segment counts its entire
     * backing array, even if another segment or frame shares it. This can reach twice the logical
     * length and exceed the range of an int. Construction accounts for it once, so admission never
     * has to walk the segments.
     */
    public long retainedBytes() {
        return retainedBytes;
    }

    /** Number of local storage segments, independent of the channel's wire segment size. */
    public int segmentCount() {
        if (single != null) {
            return 1;
        }
        return segments.length;
    }

    /** A fresh read-only cursor. Changing its position cannot affect other readers or writes. */
    public ByteBuffer segment(int index) {
        Objects.checkIndex(index, segmentCount());
        ByteBuffer view = ByteBuffer.wrap(array(index));
        if (offsets != null) {
            int from = offsets[index];
            view.position(from).limit(from + segmentLength(index));
            view = view.slice();
        }
        return view.asReadOnlyBuffer();
    }

    private ByteArrayInputStream segmentStream(int index) {
        return new ByteArrayInputStream(array(index), arrayOffset(index), segmentLength(index));
    }

    /** Open an independent cursor and allocate segment streams only as the reader reaches them. */
    InputStream openStream() {
        if (segmentCount() == 1) {
            return segmentStream(0);
        }
        return new SequenceInputStream(
                new Enumeration<ByteArrayInputStream>() {
                    private int index;

                    @Override
                    public boolean hasMoreElements() {
                        return index < segments.length;
                    }

                    @Override
                    public ByteArrayInputStream nextElement() {
                        return segmentStream(index++);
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
        if (count == 0) {
            return;
        }
        if (single != null) {
            output.write(single, offset, count);
            return;
        }
        int index = locate(offset);
        int skip = offset - segmentStart(index);
        while (count > 0) {
            int chunk = Math.min(count, segmentLength(index) - skip);
            output.write(segments[index], arrayOffset(index) + skip, chunk);
            count -= chunk;
            index++;
            skip = 0;
        }
    }
}
