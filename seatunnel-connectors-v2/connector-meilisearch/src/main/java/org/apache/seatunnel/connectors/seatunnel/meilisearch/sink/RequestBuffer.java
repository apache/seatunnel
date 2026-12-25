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

package org.apache.seatunnel.connectors.seatunnel.meilisearch.sink;

import org.apache.http.entity.ByteArrayEntity;
import org.apache.http.entity.ContentType;

import java.io.IOException;
import java.io.OutputStream;
import java.util.Arrays;

/** Grows on demand and never allocates a backing array larger than the configured limit. */
final class RequestBuffer extends OutputStream {
    private final int limit;
    private byte[] bytes;
    private int size;
    private boolean exceededLimit;

    RequestBuffer(int limit) {
        this.limit = limit;
        bytes = new byte[Math.min(32, limit)];
    }

    int size() {
        return size;
    }

    boolean exceededLimit() {
        return exceededLimit;
    }

    void reset() {
        size = 0;
        exceededLimit = false;
    }

    private void reserve(int length) throws IOException {
        if (length > limit - size) {
            exceededLimit = true;
            throw new IOException("Meilisearch JSON buffer limit exceeded");
        }
        int needed = size + length;
        if (needed > bytes.length) {
            int growth = bytes.length + Math.min(bytes.length, limit - bytes.length);
            bytes = Arrays.copyOf(bytes, Math.max(needed, growth));
        }
    }

    @Override
    public void write(int value) throws IOException {
        reserve(1);
        bytes[size++] = (byte) value;
    }

    @Override
    public void write(byte[] source, int offset, int length) throws IOException {
        reserve(length);
        System.arraycopy(source, offset, bytes, size, length);
        size += length;
    }

    void append(RequestBuffer document) throws IOException {
        write(document.bytes, 0, document.size);
    }

    // The writer only reuses this buffer after submission and indexing have completed.
    ByteArrayEntity asEntity() {
        return new ByteArrayEntity(bytes, 0, size, ContentType.APPLICATION_JSON);
    }
}
