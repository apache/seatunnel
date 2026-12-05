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

package org.apache.seatunnel.engine.store.rocksdb;

import org.rocksdb.Options;
import org.rocksdb.RocksDB;
import org.rocksdb.RocksDBException;
import org.rocksdb.WriteBatch;
import org.rocksdb.WriteOptions;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.UUID;

/** Owns the on-disk namespace shared by the two independently opened monitoring databases. */
final class CoordinatorTermDatabase {
    static final byte ROW = 1;
    private static final byte[] TERM = {0};

    private CoordinatorTermDatabase() {}

    static RocksDB open(Path directory, UUID term) {
        RocksDB.loadLibrary();
        byte[] owner =
                ByteBuffer.allocate(2 * Long.BYTES)
                        .putLong(term.getMostSignificantBits())
                        .putLong(term.getLeastSignificantBits())
                        .array();
        try (Options options = new Options().setCreateIfMissing(true)) {
            Files.createDirectories(directory);
            RocksDB db = RocksDB.open(options, directory.toString());
            try {
                if (!Arrays.equals(db.get(TERM), owner)) {
                    try (WriteBatch batch = new WriteBatch();
                            WriteOptions writes = new WriteOptions()) {
                        batch.deleteRange(new byte[] {ROW}, new byte[] {ROW + 1});
                        batch.put(TERM, owner);
                        db.write(writes, batch);
                    }
                }
                return db;
            } catch (RocksDBException | RuntimeException e) {
                db.close();
                throw e;
            }
        } catch (IOException | RocksDBException e) {
            throw new IllegalStateException("Cannot open coordinator store at " + directory, e);
        }
    }
}
