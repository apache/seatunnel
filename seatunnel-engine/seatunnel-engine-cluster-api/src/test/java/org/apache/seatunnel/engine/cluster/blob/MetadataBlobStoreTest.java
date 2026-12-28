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

package org.apache.seatunnel.engine.cluster.blob;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MetadataBlobStoreTest {

    @TempDir Path tempDir;

    private MetadataBlobStore store;

    @BeforeEach
    void setUp() {
        store = new MetadataBlobStore(tempDir.resolve("blobs"));
    }

    @Test
    void storesAndReadsContentByDigest() {
        byte[] content = "logical dag".getBytes(StandardCharsets.UTF_8);

        BlobHandle handle = store.put(content, 3);

        assertEquals(64, handle.getDigest().length());
        assertEquals(content.length, handle.getLength());
        assertEquals(3, handle.getFormatVersion());
        assertTrue(store.contains(handle));
        assertArrayEquals(content, store.get(handle));
        assertTrue(Files.exists(store.pathOf(handle)));
    }

    @Test
    void storesIdenticalContentOnce() {
        byte[] content = "same".getBytes(StandardCharsets.UTF_8);

        BlobHandle first = store.put(content);
        BlobHandle second = store.put(content);

        assertEquals(first, second);
        assertEquals(1, store.pathOf(first).getParent().toFile().list().length);
    }

    @Test
    void detectsCorruptedContent() throws Exception {
        BlobHandle handle = store.put("original".getBytes(StandardCharsets.UTF_8));
        Files.write(store.pathOf(handle), "tampered".getBytes(StandardCharsets.UTF_8));

        BlobIntegrityException failure =
                assertThrows(BlobIntegrityException.class, () -> store.get(handle));
        assertEquals(handle.getDigest(), failure.getDigest());
    }

    @Test
    void detectsATruncatedBlob() throws Exception {
        BlobHandle handle = store.put("original content".getBytes(StandardCharsets.UTF_8));
        Files.write(store.pathOf(handle), "short".getBytes(StandardCharsets.UTF_8));

        assertThrows(BlobIntegrityException.class, () -> store.get(handle));
    }

    @Test
    void reportsAMissingBlob() {
        BlobHandle handle = store.put("content".getBytes(StandardCharsets.UTF_8));
        assertTrue(store.delete(handle));
        assertFalse(store.delete(handle));
        assertFalse(store.contains(handle));
        assertThrows(BlobIntegrityException.class, () -> store.get(handle));
    }
}
