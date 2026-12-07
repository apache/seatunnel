/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 *
 */
package org.apache.seatunnel.engine.imap.storage.file.wal.writer;

import org.apache.seatunnel.engine.serializer.api.Serializer;

import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;

import java.io.IOException;

/**
 * Appends serialized map mutations for a storage namespace. The owner closes the writer when the
 * map storage is destroyed.
 */
public interface IFileWriter<T> extends AutoCloseable {
    String FILE_NAME = "wal.txt";
    Long DEFAULT_BLOCK_SIZE = 1024 * 1024L;

    /** Returns the configured file writer identifier. */
    String identifier();

    /** Opens the writer for the supplied filesystem and namespace using the given serializer. */
    void initialize(FileSystem fs, Path parentPath, Serializer serializer) throws IOException;

    /** Supplies a block size in bytes to writers that support it. */
    default void setBlockSize(Long blockSize) {}

    /**
     * Writes one mutation in the format consumed by the matching reader.
     *
     * @throws IOException if the record cannot be written
     */
    void write(T data) throws IOException;
}
