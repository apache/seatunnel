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

public interface IFileReader<R> {
    String identifier();

    void initialize(FileSystem fs, Serializer serializer) throws IOException;

    List<R> readAllData(Path parentPath) throws IOException;

    /**
     * Passes records to the consumer.
     *
     * <p>Implementations should override this method to stream records without retaining the
     * complete history in memory, and announce every writer with {@link
     * RecordConsumer#startWriter(Path)}. The default implementation preserves compatibility with
     * readers that only implement {@link #readAllData(Path)}; it cannot tell the writers apart and
     * announces none.
     */
    default void forEachData(Path parentPath, RecordConsumer<R> consumer) throws IOException {
        for (R record : readAllData(parentPath)) {
            consumer.accept(record);
        }
    }

    @FunctionalInterface
    interface RecordConsumer<R> {
        void accept(R record) throws IOException;

        /**
         * Called before the records of a writer are passed. The records up to the next call were
         * written by the writer that owns this directory, and are passed in the order in which it
         * wrote them, across all of its files.
         */
        default void startWriter(Path directory) throws IOException {}
    }
}
