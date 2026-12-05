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

import java.util.Objects;

/**
 * Reference to an immutable metadata blob stored outside the log.
 *
 * <p>Large payloads such as the logical DAG stay out of Raft entries: the metadata record carries
 * this handle, which names the content by digest and records its length and format version. A
 * handle is self-verifying, so a truncated or modified blob is rejected on read.
 */
@Experimental
public final class BlobHandle {

    private final String digest;
    private final long length;
    private final int formatVersion;

    /**
     * @param digest lowercase hex SHA-256 of the content
     * @param length content length in bytes
     * @param formatVersion caller-owned payload format version
     */
    public BlobHandle(String digest, long length, int formatVersion) {
        Objects.requireNonNull(digest, "digest");
        if (!digest.matches("[0-9a-f]{64}")) {
            throw new IllegalArgumentException("digest must be 64 lowercase hex characters");
        }
        if (length < 0) {
            throw new IllegalArgumentException("length must be non-negative, got " + length);
        }
        if (formatVersion <= 0) {
            throw new IllegalArgumentException(
                    "formatVersion must be positive, got " + formatVersion);
        }
        this.digest = digest;
        this.length = length;
        this.formatVersion = formatVersion;
    }

    /** @return lowercase hex SHA-256 of the content */
    public String getDigest() {
        return digest;
    }

    /** @return content length in bytes */
    public long getLength() {
        return length;
    }

    /** @return caller-owned payload format version */
    public int getFormatVersion() {
        return formatVersion;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof BlobHandle)) {
            return false;
        }
        BlobHandle that = (BlobHandle) o;
        return length == that.length
                && formatVersion == that.formatVersion
                && digest.equals(that.digest);
    }

    @Override
    public int hashCode() {
        return Objects.hash(digest, length, formatVersion);
    }

    @Override
    public String toString() {
        return "BlobHandle{digest="
                + digest.substring(0, 12)
                + "..., length="
                + length
                + ", formatVersion="
                + formatVersion
                + '}';
    }
}
