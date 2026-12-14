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
     * complete history in memory, and announce every file with {@link
     * RecordConsumer#startFile(Path, long)}. The default implementation preserves compatibility
     * with readers that only implement {@link #readAllData(Path)}; it cannot tell the files apart
     * and announces none.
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
         * Called before the records of a file are passed. The records up to the next call are those
         * of this file, in the order in which they were written to it. Files are passed in no
         * particular order.
         *
         * @param writer identifies the writer of the file. Two files have the same writer only if
         *     it is known in which order that writer wrote them.
         * @param sequence place of the file among the files of its writer, which wrote a file with
         *     a higher sequence later
         */
        default void startFile(Path writer, long sequence) throws IOException {}
    }
}
