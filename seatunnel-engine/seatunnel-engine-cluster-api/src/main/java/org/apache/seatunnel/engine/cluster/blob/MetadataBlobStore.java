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

import org.apache.seatunnel.api.annotation.Experimental;

import java.io.IOException;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Objects;
import java.util.UUID;

/**
 * Content-addressed, immutable store for metadata blobs on a controller's local disk.
 *
 * <p>Used when no shared distributed storage is configured. A blob is named by the SHA-256 of its
 * content, so identical payloads are stored once, a snapshot can reference the same file without
 * copying it, and a corrupted or truncated file is detected when the handle is resolved. Writes go
 * to a temporary file and are moved into place atomically, so a reader never observes a partial
 * blob.
 *
 * <p>The store does not decide retention. The coordinator commits a deletion record and only then
 * calls {@link #delete}, so replicas agree on when a blob is unreachable.
 */
@Experimental
public final class MetadataBlobStore {

    public static final int DEFAULT_FORMAT_VERSION = 1;

    private static final int DIGEST_PREFIX_LENGTH = 2;

    private final Path root;

    /** @param root directory that holds the blobs; created on first write */
    public MetadataBlobStore(Path root) {
        this.root = Objects.requireNonNull(root, "root");
    }

    public Path getRoot() {
        return root;
    }

    /**
     * Stores content and returns its handle.
     *
     * @param content payload
     * @param formatVersion caller-owned payload format version
     * @return handle that references the stored content
     */
    public BlobHandle put(byte[] content, int formatVersion) {
        Objects.requireNonNull(content, "content");
        String digest = digest(content);
        BlobHandle handle = new BlobHandle(digest, content.length, formatVersion);
        Path target = pathOf(handle);
        if (Files.exists(target)) {
            return handle;
        }
        try {
            Files.createDirectories(target.getParent());
            Path tmp = target.resolveSibling(target.getFileName() + ".tmp-" + UUID.randomUUID());
            try {
                Files.write(tmp, content);
                move(tmp, target);
            } finally {
                Files.deleteIfExists(tmp);
            }
            return handle;
        } catch (IOException e) {
            throw new BlobIntegrityException(digest, "failed to store content under " + target, e);
        }
    }

    /** @return handle for content in the default format version */
    public BlobHandle put(byte[] content) {
        return put(content, DEFAULT_FORMAT_VERSION);
    }

    /**
     * Reads a blob and verifies it against its handle.
     *
     * @param handle handle returned by {@link #put}
     * @return verified content
     * @throws BlobIntegrityException when the file is missing, has a different length, or its
     *     digest does not match
     */
    public byte[] get(BlobHandle handle) {
        Objects.requireNonNull(handle, "handle");
        Path path = pathOf(handle);
        byte[] content;
        try {
            content = Files.readAllBytes(path);
        } catch (IOException e) {
            throw new BlobIntegrityException(handle.getDigest(), "cannot read blob at " + path, e);
        }
        if (content.length != handle.getLength()) {
            throw new BlobIntegrityException(
                    handle.getDigest(),
                    "length mismatch: handle says "
                            + handle.getLength()
                            + ", file has "
                            + content.length);
        }
        String actual = digest(content);
        if (!actual.equals(handle.getDigest())) {
            throw new BlobIntegrityException(
                    handle.getDigest(), "digest mismatch, file contains " + actual);
        }
        return content;
    }

    public boolean contains(BlobHandle handle) {
        return handle != null && Files.isRegularFile(pathOf(handle));
    }

    /**
     * Deletes a blob.
     *
     * @param handle handle to delete
     * @return true when a file was removed
     */
    public boolean delete(BlobHandle handle) {
        Objects.requireNonNull(handle, "handle");
        try {
            return Files.deleteIfExists(pathOf(handle));
        } catch (IOException e) {
            throw new BlobIntegrityException(handle.getDigest(), "failed to delete blob", e);
        }
    }

    /**
     * Resolves the file that would hold the handle's content. Callers use this for hard links in
     * snapshots; they must not modify the file.
     *
     * @param handle blob handle
     * @return absolute path, whether or not the file exists
     */
    public Path pathOf(BlobHandle handle) {
        String digest = handle.getDigest();
        return root.resolve(digest.substring(0, DIGEST_PREFIX_LENGTH)).resolve(digest);
    }

    private static void move(Path source, Path target) throws IOException {
        try {
            Files.move(
                    source,
                    target,
                    StandardCopyOption.ATOMIC_MOVE,
                    StandardCopyOption.REPLACE_EXISTING);
        } catch (AtomicMoveNotSupportedException e) {
            Files.move(source, target, StandardCopyOption.REPLACE_EXISTING);
        }
    }

    private static String digest(byte[] content) {
        try {
            MessageDigest sha256 = MessageDigest.getInstance("SHA-256");
            return toHex(sha256.digest(content));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is unavailable", e);
        }
    }

    private static String toHex(byte[] bytes) {
        char[] hex = new char[bytes.length * 2];
        final char[] alphabet = "0123456789abcdef".toCharArray();
        for (int i = 0; i < bytes.length; i++) {
            int value = bytes[i] & 0xFF;
            hex[i * 2] = alphabet[value >>> 4];
            hex[i * 2 + 1] = alphabet[value & 0x0F];
        }
        return new String(hex);
    }
}
