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
package org.apache.seatunnel.engine.imap.storage.file.wal.reader;

import org.apache.seatunnel.engine.serializer.api.Serializer;

import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;

import java.io.IOException;
import java.util.List;

/**
 * Decodes map mutations from WAL files. Records from different files can arrive in filesystem
 * traversal order. Recovery compares the mutations for each key to select its latest value.
 */
public interface IFileReader<R> {
    /** Returns the file reader identifier used when selecting a storage implementation. */
    String identifier();

    /** Supplies the filesystem and record serializer before reading begins. */
    void initialize(FileSystem fs, Serializer serializer) throws IOException;

    /**
     * Materializes the records found beneath the given path. Use {@link #forEachData} for streaming
     * consumption.
     */
    List<R> readAllData(Path parentPath) throws IOException;

    /**
     * Passes records to the consumer.
     *
     * <p>Implementations should override this method to stream records without retaining the
     * complete history in memory. The default implementation preserves compatibility with readers
     * that only implement {@link #readAllData(Path)}.
     */
    default void forEachData(Path parentPath, RecordConsumer<R> consumer) throws IOException {
        for (R record : readAllData(parentPath)) {
            consumer.accept(record);
        }
    }

    /**
     * Receives one mutation at a time during replay. A failure stops the read and is propagated to
     * the caller.
     */
    @FunctionalInterface
    interface RecordConsumer<R> {
        /** Consumes the next decoded mutation. */
        void accept(R record) throws IOException;
    }
}
